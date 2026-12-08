"""双分机试拨编排：SIP/UDP 两路对话状态机与决胜规则。

业务规则（与需求逐条对应）：
1. 先拨 A（ext1/1001）；到达 second_dial_delay 时若 A 仍未接听，则拨 B（ext2/1002）。
   A 若在补拨时点前已拒接，立即提前补拨 B（“最迟在设定补拨时点”的更早日）。
2. 任一路拒接不影响另一路；两路均终态拒接则立刻判未接通。
3. total_timeout 内第一个 200 OK 决定赢家：每份 200 都先回 ACK；
   仍在振铃/未决的落败路发 CANCEL；已接听的落败路回 ACK 后只发一次 BYE。
4. 总时限到仍无接听 -> 未接通并撤销在途路；之后到达的 200 一律按落选处理
   （ACK + 仅一次 BYE）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from sipkit.sipmsg import (
    SipMessage,
    new_branch,
    new_call_id,
    new_tag,
    parse_name_addr,
    uri_host_port,
)

from .config import EXTENSIONS, SIP_VIA_HOST, SIP_VIA_PORT, CALLER_USER, ExtTarget
from .ctrl_http import http_json
from .models import DialRequest, ExtBehavior
from .sip_endpoint import SIPEndpoint

log = logging.getLogger("dutydial.orchestrator")

# ---- 路状态 ----
PENDING = "pending"            # 尚未拨出（B 在补拨前）
INVITING = "inviting"          # INVITE 已发，尚无任何响应
TRYING = "trying"              # 收到 100
RINGING = "ringing"            # 收到 180/183
ANSWERED = "answered"          # 收到 200 OK 且已回 ACK
REJECTED = "rejected"          # 收到 3xx-6xx 终态
CANCELING = "canceling"        # 已发 CANCEL，等待 INVITE 终态
CANCELED = "canceled"          # CANCEL 完成（收到 487）
BYE_SENT = "bye_sent"          # 落败已接听对话：BYE 已发
CLOSED = "closed"              # BYE 收到 200
SKIPPED = "skipped"            # 未拨出即被跳过（首部先接/总时限到）

STATE_LABELS = {
    PENDING: "待补拨",
    INVITING: "已呼叫",
    TRYING: "已收到100",
    RINGING: "振铃中",
    ANSWERED: "已接听",
    REJECTED: "已拒接",
    CANCELING: "撤销中",
    CANCELED: "已撤销",
    BYE_SENT: "落选·已BYE",
    CLOSED: "对话结束",
    SKIPPED: "未拨出",
}

MODE_LABELS = {
    "auto": "立即接听",
    "delay_answer": "延迟接听",
    "reject": "拒接",
    "ring": "只振铃不接",
    "answer_after_cancel": "撤销后迟到接听",
    "race_answer": "同步竞速接听",
}


@dataclass
class Leg:
    slot: str                 # A / B
    key: str                  # ext1 / ext2
    target: ExtTarget
    call_id: str
    from_tag: str
    via_branch: str
    state: str = PENDING
    cseq: int = 1
    to_tag: str | None = None
    contact_addr: tuple[str, int] | None = None
    status: int | None = None
    reason: str | None = None
    cancel_sent: bool = False
    bye_sent: bool = False
    ack_sent: bool = False
    invite: SipMessage | None = None
    retransmit_task: asyncio.Task | None = None
    dialed_mono: float | None = None
    answered_mono: float | None = None


@dataclass
class Session:
    id: str
    req: DialRequest
    start_mono: float = field(default_factory=time.monotonic)
    legs: dict[str, Leg] = field(default_factory=dict)
    timeline: list[dict[str, Any]] = field(default_factory=list)
    sip_log: list[dict[str, Any]] = field(default_factory=list)
    seq: int = 0
    status: str = "running"          # running / connected / failed / ended
    outcome: str | None = None       # connected_ext1 / connected_ext2 / no_answer_both_rejected / no_answer_timeout / hung_up
    winner_slot: str | None = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    second_task: asyncio.Task | None = None
    deadline_task: asyncio.Task | None = None
    finished_mono: float | None = None


class DialManager:
    def __init__(self, endpoint: SIPEndpoint):
        self.endpoint = endpoint
        self.sessions: dict[str, Session] = {}
        # call-id -> (session_id, slot)；每个路的 Call-ID 唯一
        self.call_index: dict[str, tuple[str, str]] = {}
        self.inbox: asyncio.Queue[tuple[SipMessage, tuple[str, int], bytes]] = asyncio.Queue()
        self._worker: asyncio.Task | None = None

    # ---------- 生命周期 ----------
    def start_worker(self) -> None:
        self._worker = asyncio.create_task(self._consume_inbox(), name="sip-inbox")

    async def aclose(self) -> None:
        if self._worker:
            self._worker.cancel()
        for s in self.sessions.values():
            self._cancel_tasks(s)

    async def _consume_inbox(self) -> None:
        while True:
            msg, addr, raw = await self.inbox.get()
            try:
                await self.handle_message(msg, addr, raw)
            except Exception:  # noqa: BLE001
                log.exception("处理 SIP 报文失败")

    # ---------- 事件与日志 ----------
    def add_event(self, s: Session, kind: str, text: str, slot: str | None = None,
                  level: str = "info") -> dict[str, Any]:
        s.seq += 1
        ev = {
            "seq": s.seq,
            "t": round(time.monotonic() - s.start_mono, 3),
            "clock": time.strftime("%H:%M:%S"),
            "level": level,
            "kind": kind,
            "slot": slot,
            "text": text,
        }
        s.timeline.append(ev)
        if len(s.timeline) > 600:
            s.timeline = s.timeline[-600:]
        log.info("session=%s %s", s.id, text)
        return ev

    def _log_sip(self, s: Session, direction: str, slot: str | None,
                 peer: tuple[str, int], data: bytes, note: str = "") -> None:
        entry = {
            "t": round(time.monotonic() - s.start_mono, 3),
            "dir": direction,          # send / recv
            "slot": slot,
            "peer": f"{peer[0]}:{peer[1]}",
            "note": note,
            "text": data.decode("utf-8", errors="replace"),
        }
        s.sip_log.append(entry)
        if len(s.sip_log) > 500:
            s.sip_log = s.sip_log[-500:]

    # ---------- 发起试拨 ----------
    async def start_dial(self, req: DialRequest) -> Session:
        sid = uuid.uuid4().hex[:8]
        s = Session(id=sid, req=req)
        for slot, key in (("A", "ext1"), ("B", "ext2")):
            target = EXTENSIONS[key]
            leg = Leg(
                slot=slot, key=key, target=target,
                call_id=new_call_id(), from_tag=new_tag(), via_branch=new_branch(),
            )
            s.legs[slot] = leg
            self.call_index[leg.call_id] = (sid, slot)
        self.sessions[sid] = s

        self.add_event(
            s, "dial_start",
            f"试拨开始：首拨 {s.legs['A'].target.name}（{s.legs['A'].target.number}）；"
            f"首路未接通时在 {req.second_dial_delay:g}s 补拨 {s.legs['B'].target.name}（{s.legs['B'].target.number}）；"
            f"总时限 {req.total_timeout:g}s",
        )

        await self._configure_extensions(s, req)

        async with s.lock:
            self._dial_leg(s, "A", reason="首拨")
            # 定时器从首拨时刻附近起算
            s.second_task = asyncio.create_task(self._second_dial_timer(sid), name=f"second-{sid}")
            s.deadline_task = asyncio.create_task(self._deadline_timer(sid), name=f"deadline-{sid}")
        return s

    async def _configure_extensions(self, s: Session, req: DialRequest) -> None:
        for key, beh in (("ext1", req.ext1), ("ext2", req.ext2)):
            target = EXTENSIONS[key]
            base = target.http_url.rstrip("/")
            try:
                await asyncio.to_thread(self._configure_one, base, beh)
                detail = MODE_LABELS.get(beh.mode, beh.mode)
                extra = ""
                if beh.mode in ("auto", "delay_answer", "reject", "race_answer"):
                    extra = f"，延迟 {beh.delay:g}s"
                if beh.mode == "reject":
                    extra += f"，码 {beh.reject_code}"
                if beh.mode == "answer_after_cancel":
                    extra = f"，撤销后 {beh.late_delay:g}s 发接听"
                self.add_event(
                    s, "config",
                    f"已设置 {target.name}（{target.number}）行为：{detail}{extra}（并清空旧信令日志）",
                    target.slot,
                )
            except Exception as e:  # noqa: BLE001
                self.add_event(
                    s, "config_warn",
                    f"设置 {target.name} 行为失败：{e}；该分机将沿用自身默认行为",
                    target.slot, level="warn",
                )

    @staticmethod
    def _configure_one(base: str, beh: ExtBehavior) -> None:
        # 等待分机控制接口就绪（容器启动顺序）
        deadline = time.monotonic() + 20.0
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            try:
                http_json(f"{base}/healthz", timeout=2.0)
                break
            except Exception as e:  # noqa: BLE001
                last_err = e
                time.sleep(0.5)
        else:
            raise RuntimeError(f"分机控制接口 {base} 不可用: {last_err}")
        http_json(f"{base}/reset", method="POST", obj={}, timeout=5.0)
        http_json(
            f"{base}/mode", method="POST",
            obj={
                "mode": beh.mode,
                "delay": beh.delay,
                "reject_code": beh.reject_code,
                "late_delay": beh.late_delay,
            },
            timeout=5.0,
        )

    # ---------- 构造与发送 ----------
    def _via_value(self, branch: str) -> str:
        return f"SIP/2.0/UDP {SIP_VIA_HOST}:{SIP_VIA_PORT};branch={branch};rport"

    def _from_value(self, leg: Leg) -> str:
        return f'"DutyDesk" <sip:{CALLER_USER}@{SIP_VIA_HOST}:{SIP_VIA_PORT}>;tag={leg.from_tag}'

    def _to_value(self, leg: Leg, received_to: str | None = None) -> str:
        if received_to and "tag=" in received_to.lower():
            return received_to
        tag = f";tag={leg.to_tag}" if leg.to_tag else ""
        return f'<sip:{leg.target.number}@{leg.target.sip_host}:{leg.target.sip_port}>{tag}'

    def _our_contact(self) -> str:
        return f'<sip:{CALLER_USER}@{SIP_VIA_HOST}:{SIP_VIA_PORT}>'

    def _build_invite(self, leg: Leg) -> SipMessage:
        req_uri = f"sip:{leg.target.number}@{leg.target.sip_host}:{leg.target.sip_port}"
        return SipMessage(
            method="INVITE",
            request_uri=req_uri,
            headers=[
                ("Via", self._via_value(leg.via_branch)),
                ("From", self._from_value(leg)),
                ("To", f'<sip:{leg.target.number}@{leg.target.sip_host}:{leg.target.sip_port}>'),
                ("Call-ID", leg.call_id),
                ("CSeq", f"{leg.cseq} INVITE"),
                ("Contact", self._our_contact()),
                ("Max-Forwards", "70"),
                ("User-Agent", "DutyDial-FastAPI/1.0 signaling-demo"),
            ],
        )

    def _dial_leg(self, s: Session, slot: str, reason: str) -> None:
        leg = s.legs[slot]
        if leg.state != PENDING:
            return
        msg = self._build_invite(leg)
        leg.invite = msg
        data = self.endpoint.send(msg, leg.target.sip_addr)
        self._log_sip(s, "send", slot, leg.target.sip_addr, data, note="INVITE")
        leg.state = INVITING
        leg.dialed_mono = time.monotonic()
        self.add_event(
            s, "invite_sent",
            f"{slot} 路呼叫 {leg.target.name} {leg.target.number}（{leg.target.sip_host}:{leg.target.sip_port}）"
            f"：发送 INVITE —— {reason}",
            slot,
        )
        leg.retransmit_task = asyncio.create_task(
            self._retransmit_invite(s.id, slot), name=f"rtx-{s.id}-{slot}"
        )

    async def _retransmit_invite(self, sid: str, slot: str) -> None:
        """UDP 无保障：未收到任何响应时按 T1 倍增重发 INVITE（演示网络通常用不到）。"""
        interval = 0.5
        attempts = 0
        try:
            while attempts < 7:
                await asyncio.sleep(interval)
                s = self.sessions.get(sid)
                if s is None:
                    return
                leg = s.legs[slot]
                async with s.lock:
                    if leg.state != INVITING or leg.invite is None:
                        return
                    data = self.endpoint.send(leg.invite, leg.target.sip_addr)
                    self._log_sip(s, "send", slot, leg.target.sip_addr, data,
                                  note=f"INVITE 重传#{attempts + 1}")
                    self.add_event(s, "invite_retransmit",
                                   f"{slot} 路未收到响应，重传 INVITE（第 {attempts + 1} 次）",
                                   slot, level="warn")
                interval = min(interval * 2, 4.0)
                attempts += 1
        except asyncio.CancelledError:
            return

    def _send_cancel(self, s: Session, leg: Leg, reason: str) -> None:
        if leg.cancel_sent or leg.invite is None:
            return
        inv = leg.invite
        cancel = SipMessage(
            method="CANCEL",
            request_uri=inv.request_uri,
            headers=[
                # CANCEL 必须复用 INVITE 的顶层 Via branch 与 Call-ID
                ("Via", inv.header("Via", "")),
                ("From", inv.header("From", "")),
                ("To", inv.header("To", "")),
                ("Call-ID", leg.call_id),
                ("CSeq", f"{leg.cseq} CANCEL"),
                ("Max-Forwards", "70"),
            ],
        )
        data = self.endpoint.send(cancel, leg.target.sip_addr)
        self._log_sip(s, "send", leg.slot, leg.target.sip_addr, data, note="CANCEL")
        leg.cancel_sent = True
        leg.state = CANCELING
        self.add_event(
            s, "cancel_sent",
            f"撤销 {leg.slot} 路（{leg.target.name}）：发送 CANCEL —— {reason}",
            leg.slot, level="warn",
        )

    def _send_ack_2xx(self, s: Session, leg: Leg, answer: SipMessage,
                      peer: tuple[str, int]) -> None:
        contact = answer.header("Contact")
        target = peer
        if contact:
            pa = parse_name_addr(contact)
            if pa["uri"].startswith("sip:"):
                target = uri_host_port(pa["uri"], leg.target.sip_port)
        leg.contact_addr = target
        ack = SipMessage(
            method="ACK",
            request_uri=f"sip:{leg.target.number}@{target[0]}:{target[1]}",
            headers=[
                ("Via", self._via_value(new_branch())),
                ("From", self._from_value(leg)),
                ("To", self._to_value(leg, answer.header("To"))),
                ("Call-ID", leg.call_id),
                ("CSeq", f"{leg.cseq} ACK"),
                ("Max-Forwards", "70"),
            ],
        )
        data = self.endpoint.send(ack, target)
        self._log_sip(s, "send", leg.slot, target, data, note="ACK(2xx)")
        leg.ack_sent = True
        self.add_event(s, "ack", f"{leg.slot} 路接听应答已回 ACK（→ {target[0]}:{target[1]}）", leg.slot)

    def _send_tx_ack(self, s: Session, leg: Leg, resp: SipMessage,
                     peer: tuple[str, int]) -> None:
        """对非 2xx 终态的事务层 ACK（复用 INVITE 的 Via branch）。"""
        ack = SipMessage(
            method="ACK",
            request_uri=f"sip:{leg.target.number}@{leg.target.sip_host}:{leg.target.sip_port}",
            headers=[
                ("Via", leg.invite.header("Via", "") if leg.invite else self._via_value(leg.via_branch)),
                ("From", self._from_value(leg)),
                ("To", self._to_value(leg, resp.header("To"))),
                ("Call-ID", leg.call_id),
                ("CSeq", f"{leg.cseq} ACK"),
                ("Max-Forwards", "70"),
            ],
        )
        data = self.endpoint.send(ack, peer)
        self._log_sip(s, "send", leg.slot, peer, data, note="ACK(终态)")
        leg.ack_sent = True

    def _send_bye(self, s: Session, leg: Leg, reason: str) -> bool:
        """对已建立的对话发 BYE；每个对话最多一次（由 bye_sent 保证）。"""
        if leg.bye_sent:
            self.add_event(s, "bye_skip", f"{leg.slot} 路 BYE 已发送过，不重复发起", leg.slot)
            return False
        target = leg.contact_addr or leg.target.sip_addr
        bye = SipMessage(
            method="BYE",
            request_uri=f"sip:{leg.target.number}@{target[0]}:{target[1]}",
            headers=[
                ("Via", self._via_value(new_branch())),
                ("From", self._from_value(leg)),
                ("To", self._to_value(leg)),
                ("Call-ID", leg.call_id),
                ("CSeq", f"{leg.cseq + 1} BYE"),
                ("Contact", self._our_contact()),
                ("Max-Forwards", "70"),
            ],
        )
        data = self.endpoint.send(bye, target)
        self._log_sip(s, "send", leg.slot, target, data, note="BYE")
        leg.bye_sent = True
        leg.state = BYE_SENT
        self.add_event(
            s, "bye_sent",
            f"对 {leg.slot} 路（{leg.target.name}）发起唯一一次 BYE —— {reason}",
            leg.slot, level="warn",
        )
        return True

    # ---------- 定时器 ----------
    async def _second_dial_timer(self, sid: str) -> None:
        s = self.sessions.get(sid)
        if s is None:
            return
        try:
            await asyncio.sleep(s.req.second_dial_delay)
            async with s.lock:
                if s.status != "running":
                    return
                b = s.legs["B"]
                a = s.legs["A"]
                if b.state == PENDING and a.state != ANSWERED:
                    self._dial_leg(s, "B", reason=f"到达设定补拨时点 {s.req.second_dial_delay:g}s")
                elif b.state == PENDING and a.state == ANSWERED:
                    b.state = SKIPPED
                    self.add_event(s, "leg_skipped",
                                   "首路已在补拨时点前接通，无需补拨第二路", "B")
        except asyncio.CancelledError:
            return

    async def _deadline_timer(self, sid: str) -> None:
        s = self.sessions.get(sid)
        if s is None:
            return
        try:
            await asyncio.sleep(s.req.total_timeout)
            async with s.lock:
                if s.status != "running":
                    return
                self._apply_deadline(s)
        except asyncio.CancelledError:
            return

    def _apply_deadline(self, s: Session) -> None:
        s.status = "failed"
        s.outcome = "no_answer_timeout"
        s.finished_mono = time.monotonic()
        self._cancel_tasks(s, keep_deadline=False)
        self.add_event(
            s, "deadline",
            f"总时限 {s.req.total_timeout:g}s 到达，仍无接听应答，判定【未接通】；撤销所有在途路",
            level="error",
        )
        for slot, leg in s.legs.items():
            if leg.state == PENDING:
                leg.state = SKIPPED
                self.add_event(s, "leg_skipped", f"{slot} 路尚未拨出，随总时限结束", slot)
            elif leg.state in (INVITING, TRYING, RINGING):
                self._send_cancel(s, leg, reason="总时限到期仍未接听")
            elif leg.state == ANSWERED:
                # 理论上不会发生（200 处理会立即把会话置为 connected），保守处理
                self._send_bye(s, leg, reason="总时限到达但应答未决，按落选处理")

    def _cancel_tasks(self, s: Session, keep_deadline: bool = True) -> None:
        if s.second_task is not None:
            s.second_task.cancel()
            s.second_task = None
        if keep_deadline and s.deadline_task is not None:
            s.deadline_task.cancel()
            s.deadline_task = None

    # ---------- 收信 ----------
    async def handle_message(self, msg: SipMessage, addr: tuple[str, int],
                             raw: bytes) -> None:
        cid = msg.header("Call-ID")
        loc = self.call_index.get(cid or "") if cid else None
        if loc is None:
            log.warning("未匹配的 SIP 报文 call-id=%s from=%s", cid, addr)
            return
        sid, slot = loc
        s = self.sessions.get(sid)
        if s is None:
            return
        leg = s.legs[slot]
        self._log_sip(s, "recv", slot, addr, raw)

        if msg.is_request():
            self._handle_request(s, leg, msg, addr)
            return

        async with s.lock:
            self._handle_response_locked(s, leg, msg, addr)

    def _handle_request(self, s: Session, leg: Leg, msg: SipMessage,
                        addr: tuple[str, int]) -> None:
        # 本演示中模拟分机只做 UAS；收到的请求仅记录（ACK 无需响应）。
        if msg.method == "ACK":
            self.add_event(s, "ack_recv", f"{leg.slot} 路方向收到 ACK（异常方向？）", leg.slot)
            return
        self.add_event(s, "request_recv",
                       f"收到 {msg.method} 请求（{msg.request_uri}），演示 UAC 不处理",
                       leg.slot, level="warn")

    def _handle_response_locked(self, s: Session, leg: Leg, msg: SipMessage,
                                addr: tuple[str, int]) -> None:
        cseq = msg.header("CSeq", "") or ""
        if " " in cseq:
            _num, cseq_method = cseq.split(" ", 1)
        else:
            cseq_method = cseq

        to_val = msg.header("To")
        if to_val:
            tag = parse_name_addr(to_val)["params"].get("tag")
            if isinstance(tag, str) and tag:
                leg.to_tag = tag

        code = msg.status_code or 0

        if cseq_method == "CANCEL":
            self.add_event(s, "cancel_resp",
                           f"{leg.slot} 路 CANCEL 收到 {code} {msg.reason} 应答", leg.slot)
            return
        if cseq_method == "BYE":
            leg.state = CLOSED
            self.add_event(s, "bye_resp",
                           f"{leg.slot} 路 BYE 收到 {code} {msg.reason}，对话关闭",
                           leg.slot, level="success")
            return
        if cseq_method == "ACK":
            return

        # ---- INVITE 响应 ----
        if 100 <= code < 200:
            if code == 100:
                if leg.state == INVITING:
                    leg.state = TRYING
                self.add_event(s, "trying", f"{leg.slot} 路收到 100 Trying", leg.slot)
            else:
                if leg.state in (INVITING, TRYING, CANCELING):
                    leg.state = RINGING
                self.add_event(s, "ringing",
                               f"{leg.slot} 路收到 {code} {msg.reason}，分机振铃中",
                               leg.slot, level="info")
            return

        if 200 <= code < 300:
            self._on_answer(s, leg, msg, addr)
            return

        self._on_final_failure(s, leg, msg, addr, code)

    def _on_answer(self, s: Session, leg: Leg, answer: SipMessage,
                   addr: tuple[str, int]) -> None:
        # 重复 200：仍补 ACK（每份接听应答都回 ACK），但不重复决胜/BYE
        if leg.state == ANSWERED:
            self._send_ack_2xx(s, leg, answer, addr)
            self.add_event(s, "answer_dup",
                           f"{leg.slot} 路重复收到 200 OK，已再次回 ACK（BYE 不重复）",
                           leg.slot, level="warn")
            return

        leg.state = ANSWERED
        leg.status = 200
        leg.reason = answer.reason
        leg.answered_mono = time.monotonic()
        self.add_event(s, "answered",
                       f"{leg.slot} 路 {leg.target.name}（{leg.target.number}）返回 200 OK 接听",
                       leg.slot, level="success")

        # 规则：每份接听应答都回 ACK（在任何决胜/撤销/BYE 动作之前发出）
        self._send_ack_2xx(s, leg, answer, addr)

        if s.status == "running" and s.winner_slot is None:
            # ---- 首个接听：决胜 ----
            s.winner_slot = leg.slot
            s.status = "connected"
            s.outcome = f"connected_{leg.key}"
            s.finished_mono = time.monotonic()
            self._cancel_tasks(s)
            self.add_event(
                s, "winner",
                f"★ 总时限内首个接听来自 {leg.slot} 路 {leg.target.name}，确定接通该路",
                leg.slot, level="success",
            )
            other = s.legs["B" if leg.slot == "A" else "A"]
            self._teardown_loser(s, other, reason=f"已由 {leg.slot} 路率先接听")
        else:
            # ---- 落选/迟到接听 ----
            why = "另一路已率先接听" if s.status == "connected" else "总时限已到/两路已终态"
            self.add_event(
                s, "late_answer",
                f"{leg.slot} 路的接听应答晚于决胜（{why}），按落选处理：ACK 已发，现发起唯一一次 BYE",
                leg.slot, level="warn",
            )
            self._send_bye(s, leg, reason=f"落选接听（{why}）")

    def _teardown_loser(self, s: Session, leg: Leg, reason: str) -> None:
        if leg.state == PENDING:
            leg.state = SKIPPED
            self.add_event(s, "leg_skipped",
                           f"{leg.slot} 路尚未拨出，不再补拨（{reason}）", leg.slot)
        elif leg.state == ANSWERED:
            self._send_bye(s, leg, reason=reason)
        elif leg.state in (INVITING, TRYING, RINGING):
            self._send_cancel(s, leg, reason=reason)
        elif leg.state == CANCELING:
            self.add_event(s, "cancel_pending",
                           f"{leg.slot} 路 CANCEL 已在途，等待其终态", leg.slot)
        # REJECTED / CANCELED / BYE_SENT / CLOSED / SKIPPED：无需动作

    def _on_final_failure(self, s: Session, leg: Leg, resp: SipMessage,
                          addr: tuple[str, int], code: int) -> None:
        # 终态也要回事务层 ACK（规范行为，便于分机日志核对）
        self._send_tx_ack(s, leg, resp, addr)

        if leg.state == CANCELING:
            leg.state = CANCELED
            self.add_event(s, "canceled",
                           f"{leg.slot} 路撤销完成：INVITE 收到 {code} {resp.reason}",
                           leg.slot, level="info")
        else:
            leg.state = REJECTED
            leg.status = code
            leg.reason = resp.reason
            level = "error" if code >= 500 else "warn"
            self.add_event(s, "rejected",
                           f"{leg.slot} 路 {leg.target.name}（{leg.target.number}）拒接/失败："
                           f"{code} {resp.reason}", leg.slot, level=level)

        self._check_settlement(s)

    def _check_settlement(self, s: Session) -> None:
        if s.status != "running":
            return
        a, b = s.legs["A"], s.legs["B"]

        # 首路拒接且第二路还没拨 -> 立即提前补拨（不必干等到补拨时点）
        if a.state == REJECTED and b.state == PENDING:
            if s.second_task is not None:
                s.second_task.cancel()
                s.second_task = None
            self._dial_leg(s, "B", reason="首路已拒接，提前补拨第二部")
            return

        # 两路都已明确拒接/失败 -> 立刻报未接通
        if a.state == REJECTED and b.state == REJECTED:
            s.status = "failed"
            s.outcome = "no_answer_both_rejected"
            s.finished_mono = time.monotonic()
            self._cancel_tasks(s)
            self.add_event(
                s, "both_rejected",
                "两路分机均拒接，判定【未接通】", level="error",
            )

    # ---------- 手动挂断 ----------
    async def hangup(self, sid: str) -> dict[str, Any]:
        s = self.sessions.get(sid)
        if s is None:
            raise KeyError(sid)
        async with s.lock:
            if s.status == "connected":
                for leg in s.legs.values():
                    if leg.state == ANSWERED and not leg.bye_sent:
                        self._send_bye(s, leg, reason="值班台手动挂断")
                s.status = "ended"
                s.outcome = "hung_up"
                s.finished_mono = time.monotonic()
                self._cancel_tasks(s)
                self.add_event(s, "hangup", "值班台挂断：已向接通分机发送 BYE", level="info")
            elif s.status == "running":
                for leg in s.legs.values():
                    if leg.state in (INVITING, TRYING, RINGING):
                        self._send_cancel(s, leg, reason="值班台手动结束试拨")
                    elif leg.state == PENDING:
                        leg.state = SKIPPED
                s.status = "ended"
                s.outcome = "hung_up"
                s.finished_mono = time.monotonic()
                self._cancel_tasks(s)
                self.add_event(s, "hangup", "值班台手动结束试拨：在途路已撤销", level="warn")
            # failed / ended：幂等无操作
            return self.snapshot(s)

    # ---------- 快照 ----------
    def snapshot(self, s: Session) -> dict[str, Any]:
        legs: dict[str, Any] = {}
        for slot, leg in s.legs.items():
            legs[slot] = {
                "slot": slot,
                "key": leg.key,
                "number": leg.target.number,
                "name": leg.target.name,
                "sip_target": f"{leg.target.sip_host}:{leg.target.sip_port}",
                "state": leg.state,
                "state_label": STATE_LABELS.get(leg.state, leg.state),
                "status": leg.status,
                "reason": leg.reason,
                "cancel_sent": leg.cancel_sent,
                "bye_sent": leg.bye_sent,
                "ack_sent": leg.ack_sent,
                "dialed_t": round(leg.dialed_mono - s.start_mono, 3) if leg.dialed_mono else None,
                "answered_t": round(leg.answered_mono - s.start_mono, 3) if leg.answered_mono else None,
            }
        return {
            "id": s.id,
            "status": s.status,
            "outcome": s.outcome,
            "winner": s.winner_slot,
            "elapsed": round(time.monotonic() - s.start_mono, 2),
            "finished": s.finished_mono is not None,
            "params": {
                "second_dial_delay": s.req.second_dial_delay,
                "total_timeout": s.req.total_timeout,
            },
            "legs": legs,
            "timeline": s.timeline[-250:],
            "sip_log": s.sip_log[-250:],
        }

    def public_state(self) -> dict[str, Any]:
        return {
            "extensions": [
                {
                    "key": t.key, "slot": t.slot, "number": t.number, "name": t.name,
                    "sip_target": f"{t.sip_host}:{t.sip_port}", "http_url": t.http_url,
                }
                for t in EXTENSIONS.values()
            ],
            "sip_listen": f"{SIP_VIA_HOST}:{SIP_VIA_PORT}",
            "modes": [{"value": k, "label": v} for k, v in MODE_LABELS.items()],
        }
