"""并发试拨：同时向一号分机发起 2~20 路真实 SIP/UDP 呼叫。

用途：验证模拟分机的共享调度——多路同时振铃时，分机“等待线程数”不随
在途来电数增长（恒为 1 个调度线程），各路仍按自己的时点应答。

流程：
1. 复位并配置 ext1 行为（/reset + /mode）；
2. 一次性发出 count 路 INVITE（各自独立 Call-ID / Via branch）；
3. 前 cancel_count 路在 cancel_delay 秒后收到 CANCEL（提前撤销）；
4. 每路收到终态（200/487/拒接码）即记录；200 一律回 ACK，并补一次 BYE 清理对话；
5. 周期抓取分机 /state（调度指标）与 /calls（各路终态实际发出时刻）合并进快照；
6. 全部路终态（或兜底时限撤销后）会话结束。
"""
from __future__ import annotations

import asyncio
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

from . import sipbuild
from .config import EXTENSIONS
from .ctrl_http import configure_extension, http_json
from .models import BurstRequest
from .sip_endpoint import SIPEndpoint

log = logging.getLogger("dutydial.burst")

# ---- 路状态 ----
INVITING = "inviting"
RINGING = "ringing"
ANSWERED = "answered"        # 收到 200，已回 ACK
REJECTED = "rejected"        # 收到 3xx-6xx（非撤销）
CANCELING = "canceling"
CANCELED = "canceled"        # 487
BYE_SENT = "bye_sent"
CLOSED = "closed"
TIMEOUT = "timeout"          # 兜底时限后仍无终态

STATE_LABELS = {
    INVITING: "已呼叫",
    RINGING: "振铃中",
    ANSWERED: "已接听",
    REJECTED: "已拒接",
    CANCELING: "撤销中",
    CANCELED: "已撤销(487)",
    BYE_SENT: "已BYE",
    CLOSED: "对话结束",
    TIMEOUT: "超时未终结",
}

MODE_LABELS = {
    "auto": "立即接听",
    "delay_answer": "延迟接听",
    "reject": "拒接",
    "ring": "只振铃不接",
    "answer_after_cancel": "撤销后迟到接听",
    "race_answer": "同步竞速接听",
}


def _clock(epoch: float | None) -> str | None:
    if epoch is None:
        return None
    return time.strftime("%H:%M:%S", time.localtime(epoch)) + f".{int((epoch % 1) * 1000):03d}"


@dataclass
class BurstLeg:
    index: int                 # 0 基
    call_id: str
    from_tag: str
    via_branch: str
    will_cancel: bool
    state: str = INVITING
    to_tag: str | None = None
    contact_addr: tuple[str, int] | None = None
    invite: SipMessage | None = None
    cancel_sent: bool = False
    bye_sent: bool = False
    final_code: int | None = None      # 本端实收的 INVITE 终态码
    dialed_t: float | None = None      # 相对会话开始（秒）
    cancel_t: float | None = None
    final_t: float | None = None


@dataclass
class BurstSession:
    id: str
    req: BurstRequest
    start_mono: float
    start_epoch: float
    legs: list[BurstLeg]
    timeline: list[dict[str, Any]] = field(default_factory=list)
    sip_log: list[dict[str, Any]] = field(default_factory=list)
    seq: int = 0
    status: str = "running"            # running / done
    finished_mono: float | None = None
    cancel_task: asyncio.Task | None = None
    deadline_task: asyncio.Task | None = None
    finish_task: asyncio.Task | None = None
    refresh_task: asyncio.Task | None = None
    ext_state: dict[str, Any] = field(default_factory=dict)   # 分机 /state 最近快照
    ext_calls: dict[str, dict] = field(default_factory=dict)  # call_id -> 分机 /calls 记录
    ext_error: str | None = None


class BurstManager:
    def __init__(self, endpoint: SIPEndpoint):
        self.endpoint = endpoint
        self.sessions: dict[str, BurstSession] = {}
        # call-id -> (session_id, leg_index)
        self.call_index: dict[str, tuple[str, int]] = {}

    # ---------- 事件与日志 ----------
    def add_event(self, s: BurstSession, kind: str, text: str,
                  level: str = "info") -> dict[str, Any]:
        s.seq += 1
        ev = {
            "seq": s.seq,
            "t": round(time.monotonic() - s.start_mono, 3),
            "clock": time.strftime("%H:%M:%S"),
            "level": level,
            "kind": kind,
            "text": text,
        }
        s.timeline.append(ev)
        if len(s.timeline) > 600:
            s.timeline = s.timeline[-600:]
        log.info("burst=%s %s", s.id, text)
        return ev

    def _log_sip(self, s: BurstSession, direction: str, leg: BurstLeg | None,
                 peer: tuple[str, int], data: bytes, note: str = "") -> None:
        entry = {
            "t": round(time.monotonic() - s.start_mono, 3),
            "dir": direction,
            "slot": f"#{leg.index + 1}" if leg else None,
            "peer": f"{peer[0]}:{peer[1]}",
            "note": note,
            "text": data.decode("utf-8", errors="replace"),
        }
        s.sip_log.append(entry)
        if len(s.sip_log) > 800:
            s.sip_log = s.sip_log[-800:]

    # ---------- 发起 ----------
    def has_running(self) -> bool:
        """是否有进行中的并发会话（与双路试拨共用一号分机，用于互斥提示）。"""
        return any(s.status == "running" for s in self.sessions.values())

    async def start_burst(self, req: BurstRequest) -> BurstSession:
        sid = uuid.uuid4().hex[:8]
        legs = [
            BurstLeg(
                index=i,
                call_id=new_call_id(),
                from_tag=new_tag(),
                via_branch=new_branch(),
                will_cancel=i < req.cancel_count,
            )
            for i in range(req.count)
        ]
        s = BurstSession(
            id=sid, req=req,
            start_mono=time.monotonic(), start_epoch=time.time(),
            legs=legs,
        )
        self.sessions[sid] = s
        for leg in legs:
            self.call_index[leg.call_id] = (sid, leg.index)

        beh = req.behavior
        self.add_event(
            s, "burst_start",
            f"并发试拨开始：同时向一号分机发起 {req.count} 路呼叫；"
            f"分机行为={MODE_LABELS.get(beh.mode, beh.mode)}（延迟 {beh.delay:g}s）；"
            f"其中 {req.cancel_count} 路将在 {req.cancel_delay:g}s 时提前撤销",
        )

        await self._configure_ext(s, req)
        self._send_all(s)

        if req.cancel_count > 0:
            s.cancel_task = asyncio.create_task(
                self._cancel_timer(sid), name=f"burst-cancel-{sid}")
        s.deadline_task = asyncio.create_task(
            self._deadline_timer(sid), name=f"burst-deadline-{sid}")
        s.refresh_task = asyncio.create_task(
            self._refresh_ext_loop(sid), name=f"burst-refresh-{sid}")
        return s

    async def _configure_ext(self, s: BurstSession, req: BurstRequest) -> None:
        target = EXTENSIONS["ext1"]
        base = target.http_url.rstrip("/")
        beh = req.behavior
        try:
            await asyncio.to_thread(
                configure_extension, base,
                {"mode": beh.mode, "delay": beh.delay,
                 "reject_code": beh.reject_code, "late_delay": beh.late_delay},
            )
            self.add_event(
                s, "config",
                f"已设置 {target.name}（{target.number}）行为："
                f"{MODE_LABELS.get(beh.mode, beh.mode)}，延迟 {beh.delay:g}s"
                f"（并清空旧信令日志与调度指标）",
            )
        except Exception as e:  # noqa: BLE001
            self.add_event(s, "config_warn",
                           f"设置 {target.name} 行为失败：{e}；分机将沿用自身当前行为",
                           level="warn")

    def _send_all(self, s: BurstSession) -> None:
        target = EXTENSIONS["ext1"]
        for leg in s.legs:
            msg = sipbuild.build_invite(
                target.number, target.sip_host, target.sip_port,
                leg.call_id, leg.from_tag, leg.via_branch, 1,
            )
            leg.invite = msg
            data = self.endpoint.send(msg, target.sip_addr)
            leg.dialed_t = round(time.monotonic() - s.start_mono, 3)
            leg.state = INVITING
            self._log_sip(s, "send", leg, target.sip_addr, data, note="INVITE")
        self.add_event(
            s, "invite_sent",
            f"{len(s.legs)} 路 INVITE 已全部发出（→ {target.sip_host}:{target.sip_port}，"
            f"各自独立 Call-ID/Via branch）",
        )

    # ---------- 定时器 ----------
    async def _cancel_timer(self, sid: str) -> None:
        s = self.sessions.get(sid)
        if s is None:
            return
        try:
            await asyncio.sleep(s.req.cancel_delay)
            if s.status != "running":
                return
            n = 0
            for leg in s.legs:
                if leg.will_cancel and leg.state in (INVITING, RINGING):
                    self._send_cancel(s, leg, reason=f"到达预设撤销时点 {s.req.cancel_delay:g}s")
                    n += 1
            if n:
                self.add_event(s, "cancel_batch",
                               f"按计划提前撤销 {n} 路（CANCEL 已发出）", level="warn")
        except asyncio.CancelledError:
            return

    def _deadline_seconds(self, req: BurstRequest) -> float:
        beh = req.behavior
        expected = 0.0
        if beh.mode in ("auto", "delay_answer", "reject", "race_answer"):
            expected = max(expected, beh.delay)
        if req.cancel_count > 0:
            expected = max(expected, req.cancel_delay)
            if beh.mode == "answer_after_cancel":
                expected = max(expected, req.cancel_delay + beh.late_delay)
        return min(90.0, max(6.0, expected + 5.0))

    async def _deadline_timer(self, sid: str) -> None:
        s = self.sessions.get(sid)
        if s is None:
            return
        try:
            await asyncio.sleep(self._deadline_seconds(s.req))
            if s.status != "running":
                return
            n = 0
            for leg in s.legs:
                if leg.state in (INVITING, RINGING):
                    self._send_cancel(s, leg, reason="兜底时限到期，撤销未终结路")
                    n += 1
            self.add_event(s, "deadline",
                           f"兜底时限到达，撤销 {n} 路未终结呼叫", level="warn")
            # 给 487/迟到 200 留出到达时间后再强制收尾
            s.finish_task = asyncio.create_task(
                self._finish_timer(sid), name=f"burst-finish-{sid}")
        except asyncio.CancelledError:
            return

    async def _finish_timer(self, sid: str) -> None:
        s = self.sessions.get(sid)
        if s is None:
            return
        try:
            grace = max(2.5, s.req.behavior.late_delay + 1.5)
            await asyncio.sleep(grace)
            self._finish(s, reason="兜底收尾：仍有路未终态，标记超时")
        except asyncio.CancelledError:
            return

    async def _refresh_ext_loop(self, sid: str) -> None:
        """周期抓取分机调度指标与每路终态发出时刻；会话结束后再补抓两次。"""
        s = self.sessions.get(sid)
        if s is None:
            return
        base = EXTENSIONS["ext1"].http_url.rstrip("/")
        after_done = 0
        try:
            while True:
                try:
                    st = await asyncio.to_thread(http_json, f"{base}/state", timeout=3.0)
                    calls = await asyncio.to_thread(http_json, f"{base}/calls", timeout=3.0)
                    s.ext_state = st
                    s.ext_calls = {c["call_id"]: c for c in calls.get("calls", [])}
                    s.ext_error = None
                except Exception as e:  # noqa: BLE001
                    s.ext_error = str(e)
                if s.status == "done":
                    after_done += 1
                    if after_done >= 3:
                        return
                await asyncio.sleep(0.7)
        except asyncio.CancelledError:
            return

    # ---------- 发送动作 ----------
    def _send_cancel(self, s: BurstSession, leg: BurstLeg, reason: str) -> None:
        if leg.cancel_sent or leg.invite is None:
            return
        target = EXTENSIONS["ext1"]
        cancel = sipbuild.build_cancel(leg.invite, leg.call_id, 1)
        data = self.endpoint.send(cancel, target.sip_addr)
        self._log_sip(s, "send", leg, target.sip_addr, data, note="CANCEL")
        leg.cancel_sent = True
        leg.state = CANCELING
        leg.cancel_t = round(time.monotonic() - s.start_mono, 3)
        self.add_event(s, "cancel_sent",
                       f"#{leg.index + 1} 路撤销：发送 CANCEL —— {reason}",
                       level="warn")

    def _send_ack_2xx(self, s: BurstSession, leg: BurstLeg, answer: SipMessage,
                      peer: tuple[str, int]) -> None:
        target = EXTENSIONS["ext1"]
        dest = peer
        contact = answer.header("Contact")
        if contact:
            pa = parse_name_addr(contact)
            if pa["uri"].startswith("sip:"):
                dest = uri_host_port(pa["uri"], target.sip_port)
        leg.contact_addr = dest
        ack = sipbuild.build_ack_2xx(target.number, dest, leg.call_id,
                                     leg.from_tag, answer.header("To"), 1)
        data = self.endpoint.send(ack, dest)
        self._log_sip(s, "send", leg, dest, data, note="ACK(2xx)")

    def _send_tx_ack(self, s: BurstSession, leg: BurstLeg, resp: SipMessage,
                     peer: tuple[str, int]) -> None:
        target = EXTENSIONS["ext1"]
        invite_via = leg.invite.header("Via", "") if leg.invite else sipbuild.via_value(leg.via_branch)
        ack = sipbuild.build_tx_ack(target.number, target.sip_host, target.sip_port,
                                    invite_via, leg.call_id, leg.from_tag,
                                    resp.header("To"), 1)
        data = self.endpoint.send(ack, peer)
        self._log_sip(s, "send", leg, peer, data, note="ACK(终态)")

    def _send_bye(self, s: BurstSession, leg: BurstLeg, reason: str) -> None:
        if leg.bye_sent:
            return
        target = EXTENSIONS["ext1"]
        dest = leg.contact_addr or target.sip_addr
        bye = sipbuild.build_bye(target.number, dest, leg.call_id,
                                 leg.from_tag, leg.to_tag, 2)
        data = self.endpoint.send(bye, dest)
        self._log_sip(s, "send", leg, dest, data, note="BYE")
        leg.bye_sent = True
        leg.state = BYE_SENT
        self.add_event(s, "bye_sent",
                       f"#{leg.index + 1} 路已接听对话发 BYE 清理 —— {reason}")

    # ---------- 收信（事件循环内同步调用） ----------
    def handle_message(self, msg: SipMessage, addr: tuple[str, int], raw: bytes) -> None:
        cid = msg.header("Call-ID") or ""
        loc = self.call_index.get(cid)
        if loc is None:
            log.warning("未匹配的 SIP 报文 call-id=%s from=%s", cid, addr)
            return
        sid, idx = loc
        s = self.sessions.get(sid)
        if s is None or idx >= len(s.legs):
            return
        leg = s.legs[idx]
        self._log_sip(s, "recv", leg, addr, raw)
        if msg.is_request():
            return  # 演示中分机不会向本端发请求

        cseq = msg.header("CSeq", "") or ""
        cseq_method = cseq.split(" ", 1)[1] if " " in cseq else cseq

        to_val = msg.header("To")
        if to_val:
            tag = parse_name_addr(to_val)["params"].get("tag")
            if isinstance(tag, str) and tag:
                leg.to_tag = tag

        code = msg.status_code or 0
        if cseq_method == "CANCEL":
            self.add_event(s, "cancel_resp", f"#{leg.index + 1} 路 CANCEL 收到 {code} 应答")
            return
        if cseq_method == "BYE":
            leg.state = CLOSED
            self.add_event(s, "bye_resp", f"#{leg.index + 1} 路 BYE 收到 {code}，对话关闭")
            return
        if cseq_method == "ACK":
            return

        # ---- INVITE 响应 ----
        if 100 <= code < 200:
            if code != 100 and leg.state in (INVITING, CANCELING):
                leg.state = RINGING if leg.state == INVITING else leg.state
            return
        if 200 <= code < 300:
            self._on_answer(s, leg, msg, addr, code)
        else:
            self._on_final_failure(s, leg, msg, addr, code)
        self._check_done(s)

    def _on_answer(self, s: BurstSession, leg: BurstLeg, answer: SipMessage,
                   addr: tuple[str, int], code: int) -> None:
        if leg.final_code is not None:
            # 重复 200：仍补 ACK
            self._send_ack_2xx(s, leg, answer, addr)
            return
        leg.final_code = code
        leg.final_t = round(time.monotonic() - s.start_mono, 3)
        was_canceling = leg.state == CANCELING
        leg.state = ANSWERED
        self._send_ack_2xx(s, leg, answer, addr)
        if was_canceling:
            self.add_event(
                s, "answered",
                f"#{leg.index + 1} 路在撤销后仍收到 200（迟到接听），已回 ACK",
                level="warn",
            )
        else:
            self.add_event(s, "answered",
                           f"#{leg.index + 1} 路收到 200 OK 接听，已回 ACK",
                           level="success")
        self._send_bye(s, leg, reason="并发试拨接听后清理对话")

    def _on_final_failure(self, s: BurstSession, leg: BurstLeg, resp: SipMessage,
                          addr: tuple[str, int], code: int) -> None:
        self._send_tx_ack(s, leg, resp, addr)
        if leg.final_code is None:
            leg.final_code = code
            leg.final_t = round(time.monotonic() - s.start_mono, 3)
        if leg.state == CANCELING:
            leg.state = CANCELED
            self.add_event(s, "canceled",
                           f"#{leg.index + 1} 路撤销完成：INVITE 收到 {code} {resp.reason}")
        else:
            leg.state = REJECTED
            self.add_event(s, "rejected",
                           f"#{leg.index + 1} 路被拒接/失败：{code} {resp.reason}",
                           level="warn")

    def _check_done(self, s: BurstSession) -> None:
        if s.status != "running":
            return
        if all(leg.final_code is not None for leg in s.legs):
            self._finish(s, reason="全部路均已收到终态")

    def _finish(self, s: BurstSession, reason: str) -> None:
        if s.status == "done":
            return
        for leg in s.legs:
            if leg.final_code is None:
                leg.state = TIMEOUT
        s.status = "done"
        s.finished_mono = time.monotonic()
        for task in (s.cancel_task, s.deadline_task, s.finish_task):
            if task is not None:
                task.cancel()
        answered = sum(1 for leg in s.legs if leg.final_code == 200)
        canceled = sum(1 for leg in s.legs if leg.final_code == 487)
        self.add_event(
            s, "burst_done",
            f"并发试拨结束（{reason}）：{answered} 路接听、{canceled} 路撤销(487)、"
            f"{len(s.legs) - answered - canceled} 路其他终态",
            level="success",
        )

    # ---------- 快照 ----------
    def snapshot(self, s: BurstSession) -> dict[str, Any]:
        legs: list[dict[str, Any]] = []
        for leg in s.legs:
            ext = s.ext_calls.get(leg.call_id) or {}
            ext_sent = ext.get("final_sent_epoch")
            ext_cancel = ext.get("first_cancel_epoch")
            legs.append({
                "i": leg.index + 1,
                "call_id": leg.call_id,
                "call_id_short": leg.call_id.split("@")[0][:8],
                "will_cancel": leg.will_cancel,
                "state": leg.state,
                "state_label": STATE_LABELS.get(leg.state, leg.state),
                "final_code": leg.final_code,
                "dialed_t": leg.dialed_t,
                "cancel_t": leg.cancel_t,
                "final_t": leg.final_t,
                "ext_final_code": ext.get("final_code"),
                "ext_final_sent_t": (
                    round(ext_sent - s.start_epoch, 3) if ext_sent is not None else None
                ),
                "ext_final_sent_clock": _clock(ext_sent),
                "ext_first_cancel_t": (
                    round(ext_cancel - s.start_epoch, 3) if ext_cancel is not None else None
                ),
            })
        sched = (s.ext_state or {}).get("scheduler") or {}
        n_final = sum(1 for leg in s.legs if leg.final_code is not None)
        return {
            "id": s.id,
            "status": s.status,
            "elapsed": round(time.monotonic() - s.start_mono, 2),
            "finished": s.finished_mono is not None,
            "params": {
                "count": s.req.count,
                "cancel_count": s.req.cancel_count,
                "cancel_delay": s.req.cancel_delay,
                "mode": s.req.behavior.mode,
                "mode_label": MODE_LABELS.get(s.req.behavior.mode, s.req.behavior.mode),
                "delay": s.req.behavior.delay,
                "reject_code": s.req.behavior.reject_code,
                "late_delay": s.req.behavior.late_delay,
            },
            "summary": {
                "total": len(s.legs),
                "final": n_final,
                "answered": sum(1 for leg in s.legs if leg.final_code == 200),
                "canceled": sum(1 for leg in s.legs if leg.final_code == 487),
                "rejected": sum(
                    1 for leg in s.legs
                    if leg.final_code is not None
                    and leg.final_code not in (200, 487)
                ),
            },
            "scheduler": {
                "waiting_threads_now": sched.get("waiting_threads_now"),
                "waiting_threads_peak": sched.get("waiting_threads_peak"),
                "timers_pending": sched.get("timers_pending"),
                "timers_peak": sched.get("timers_peak"),
                "tasks_executed": sched.get("tasks_executed"),
                "scheduler_thread": sched.get("scheduler_thread"),
            },
            "ext_error": s.ext_error,
            "legs": legs,
            "timeline": s.timeline[-250:],
            "sip_log": s.sip_log[-250:],
        }
