#!/usr/bin/env python3
"""关键场景端到端自测：驱动 FastAPI 试拨 API，核对会话状态与各分机实收信令。

仅用标准库 + 仓库内 sipkit。默认连接 scripts/run_local.sh 启动的本机三进程：
  Web   http://127.0.0.1:8000
  ext1  http://127.0.0.1:8081   (SIP 5061)
  ext2  http://127.0.0.1:8082   (SIP 5062)

也可用环境变量覆盖：WEB_BASE、EXT1_HTTP、EXT2_HTTP。

退出码 0 表示全部断言通过。
"""
from __future__ import annotations

import json
import os
import socket
import sys
import time
import traceback
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from sipkit.sipmsg import (  # noqa: E402
    SipMessage,
    new_branch,
    new_call_id,
    new_tag,
    parse_message,
    serialize_message,
)

WEB_BASE = os.environ.get("WEB_BASE", "http://127.0.0.1:8000").rstrip("/")
EXT_HTTP = {
    "ext1": os.environ.get("EXT1_HTTP", "http://127.0.0.1:8081").rstrip("/"),
    "ext2": os.environ.get("EXT2_HTTP", "http://127.0.0.1:8082").rstrip("/"),
}
# 分机 SIP/UDP 直连地址（原始报文场景用）
EXT1_SIP = os.environ.get("EXT1_SIP", "127.0.0.1:5061")

PASS = 0
FAIL = 0
FAILURES: list[str] = []


def check(cond: bool, label: str, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"    ✅ {label}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        FAILURES.append(label)
        print(f"    ❌ {label}" + (f" — {detail}" if detail else ""))


def http(method: str, url: str, obj=None, timeout: float = 10.0):
    data = None
    headers = {"Accept": "application/json"}
    if obj is not None:
        data = json.dumps(obj).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8")
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"detail": body}


def fetch_status(url: str, timeout: float = 5.0) -> int:
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status


def wait_http(url: str, timeout: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            status, _ = http("GET", url + "/api/healthz" if ":8000" in url else url + "/healthz",
                             timeout=2)
            if status == 200:
                return True
        except Exception:
            pass
        time.sleep(0.4)
    return False


def dial(payload: dict) -> str:
    status, data = http("POST", f"{WEB_BASE}/api/dial", payload)
    if status != 200:
        raise RuntimeError(f"dial 失败 status={status} data={data}")
    return data["session_id"]


def get_session(sid: str) -> dict:
    status, data = http("GET", f"{WEB_BASE}/api/sessions/{sid}")
    if status != 200:
        raise RuntimeError(f"get session 失败 {status} {data}")
    return data


def hangup(sid: str) -> dict:
    status, data = http("POST", f"{WEB_BASE}/api/sessions/{sid}/hangup")
    if status != 200:
        raise RuntimeError(f"hangup 失败 {status} {data}")
    return data


def ext_signaling(key: str) -> list[dict]:
    # 走 Web 代理，顺带验证代理接口
    status, data = http("GET", f"{WEB_BASE}/api/extensions/{key}/signaling?limit=1000")
    if status != 200:
        raise RuntimeError(f"读取 {key} 信令失败 {status} {data}")
    return data.get("events", [])


def wait_decision(sid: str, timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    s = {}
    while time.monotonic() < deadline:
        s = get_session(sid)
        if s["status"] in ("connected", "failed"):
            return s
        time.sleep(0.25)
    return s


# ---------- 信令统计辅助 ----------
def parsed_ext(events: list[dict]):
    out = []
    for ev in events:
        try:
            msg = parse_message(ev.get("text", ""))
        except Exception:
            continue
        out.append((ev, msg))
    return out


def recv_requests(msgs, method: str) -> int:
    return sum(1 for ev, m in msgs
               if ev.get("dir") == "recv" and m.is_request() and m.method == method)


def sent_responses(msgs, code: int | None = None, cseq_method: str | None = None) -> int:
    n = 0
    for ev, m in msgs:
        if ev.get("dir") != "send" or not m.is_response():
            continue
        if code is not None and m.status_code != code:
            continue
        if cseq_method is not None:
            cseq = m.header("CSeq") or ""
            if not cseq.endswith(f" {cseq_method}"):
                continue
        n += 1
    return n


def web_sent(web_log: list[dict], prefix: str, slot: str | None = None) -> int:
    return sum(1 for e in web_log
               if e.get("dir") == "send" and e.get("text", "").startswith(prefix)
               and (slot is None or e.get("slot") == slot))


def event_kinds(s: dict) -> list[str]:
    return [e["kind"] for e in s.get("timeline", [])]


def find_event(s: dict, kind: str, slot: str | None = None):
    for e in s["timeline"]:
        if e["kind"] == kind and (slot is None or e.get("slot") == slot):
            return e
    return None


def wait_ext_settle(seconds: float) -> None:
    time.sleep(seconds)


# ---------- 并发试拨辅助 ----------
def burst(payload: dict) -> str:
    status, data = http("POST", f"{WEB_BASE}/api/bursts", payload)
    if status != 200:
        raise RuntimeError(f"burst 失败 status={status} data={data}")
    return data["session_id"]


def get_burst(sid: str) -> dict:
    status, data = http("GET", f"{WEB_BASE}/api/bursts/{sid}")
    if status != 200:
        raise RuntimeError(f"get burst 失败 {status} {data}")
    return data


def wait_burst_done(sid: str, timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    s = {}
    while time.monotonic() < deadline:
        s = get_burst(sid)
        if s["status"] == "done":
            break
        time.sleep(0.3)
    # 等 Web 端补抓分机最终指标（结束后还会抓 3 次，间隔 0.7s）
    time.sleep(2.5)
    return get_burst(sid)


# ---------- 原始 UDP 直连分机辅助 ----------
def parse_sip_target(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    return host, int(port)


def raw_uac() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))
    sock.settimeout(0.25)
    return sock


def raw_send(sock: socket.socket, msg: SipMessage, target: tuple[str, int]) -> None:
    sock.sendto(serialize_message(msg), target)


def raw_wait_resp(sock: socket.socket, call_id: str, code: int,
                  cseq_method: str | None, timeout: float):
    """在 timeout 内等待指定 Call-ID/状态码/CSeq 方法的响应；返回 (msg, 到达 monotonic)。"""
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None, None
        sock.settimeout(remaining)
        try:
            data, _addr = sock.recvfrom(65535)
        except socket.timeout:
            return None, None
        try:
            msg = parse_message(data)
        except Exception:  # noqa: BLE001
            continue
        if not msg.is_response():
            continue
        if (msg.header("Call-ID") or "") != call_id:
            continue
        if msg.status_code != code:
            continue
        if cseq_method and not (msg.header("CSeq") or "").endswith(f" {cseq_method}"):
            continue
        return msg, time.monotonic()


def raw_invite(call_id: str, branch: str, from_tag: str, sport: int,
               target: tuple[str, int]) -> SipMessage:
    return SipMessage(method="INVITE",
                      request_uri=f"sip:1001@{target[0]}:{target[1]}",
                      headers=[
                          ("Via", f"SIP/2.0/UDP 127.0.0.1:{sport};branch={branch};rport"),
                          ("From", f'"SelfTest" <sip:selftest@127.0.0.1:{sport}>;tag={from_tag}'),
                          ("To", f"<sip:1001@{target[0]}:{target[1]}>"),
                          ("Call-ID", call_id),
                          ("CSeq", "1 INVITE"),
                          ("Contact", f"<sip:selftest@127.0.0.1:{sport}>"),
                          ("Max-Forwards", "70"),
                      ])


def raw_cancel(invite: SipMessage) -> SipMessage:
    return SipMessage(method="CANCEL", request_uri=invite.request_uri, headers=[
        ("Via", invite.header("Via", "")),
        ("From", invite.header("From", "")),
        ("To", invite.header("To", "")),
        ("Call-ID", invite.header("Call-ID", "")),
        ("CSeq", "1 CANCEL"),
        ("Max-Forwards", "70"),
    ])


def raw_ack_bye_cleanup(sock: socket.socket, invite: SipMessage, resp200: SipMessage,
                        target: tuple[str, int], sport: int) -> None:
    """对 200 回 ACK 再 BYE，保持分机对话干净。"""
    to_header = resp200.header("To") or invite.header("To") or ""
    ack = SipMessage(method="ACK", request_uri=invite.request_uri, headers=[
        ("Via", f"SIP/2.0/UDP 127.0.0.1:{sport};branch={new_branch()};rport"),
        ("From", invite.header("From", "")),
        ("To", to_header),
        ("Call-ID", invite.header("Call-ID", "")),
        ("CSeq", "1 ACK"),
        ("Max-Forwards", "70"),
    ])
    raw_send(sock, ack, target)
    bye = SipMessage(method="BYE", request_uri=invite.request_uri, headers=[
        ("Via", f"SIP/2.0/UDP 127.0.0.1:{sport};branch={new_branch()};rport"),
        ("From", invite.header("From", "")),
        ("To", to_header),
        ("Call-ID", invite.header("Call-ID", "")),
        ("CSeq", "2 BYE"),
        ("Max-Forwards", "70"),
    ])
    raw_send(sock, bye, target)
    raw_wait_resp(sock, invite.header("Call-ID", ""), 200, "BYE", 2.0)


# ---------- 场景 ----------
def scenario_1_standard_backup_and_hangup() -> None:
    """① 标准补拨：1001 只振铃；2.0s 补拨 1002 立即接听；随后值班台挂断。"""
    title = "标准补拨（A 振铃 → B 补拨接听 → A 撤销）+ 挂断"
    print(f"\n=== 场景 1：{title} ===")
    payload = {
        "second_dial_delay": 2.0, "total_timeout": 10.0,
        "ext1": {"mode": "ring", "delay": 0.0, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "auto", "delay": 0.4, "reject_code": 486, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 15)
    wait_ext_settle(2.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["outcome"] == "connected_ext2", "决胜结果为接通 ext2", s["outcome"])
    check(s["winner"] == "B", "winner=B", s["winner"])
    check(s["legs"]["A"]["state"] == "canceled", "A 路最终 canceled", s["legs"]["A"]["state"])
    check(s["legs"]["B"]["state"] == "answered", "B 路保持 answered", s["legs"]["B"]["state"])

    ev_a = find_event(s, "invite_sent", "A")
    ev_b = find_event(s, "invite_sent", "B")
    check(ev_a is not None and ev_a["t"] < 0.8, "A 首拨在 ~0s", str(ev_a and ev_a["t"]))
    check(ev_b is not None and abs(ev_b["t"] - 2.0) < 1.2, "B 在补拨时点 2.0s 拨出",
          str(ev_b and ev_b["t"]))
    check(ev_b is not None and "补拨时点" in ev_b["text"], "B 拨号原因标注为补拨时点",
          ev_b and ev_b["text"])

    check(recv_requests(m1, "INVITE") == 1, "ext1 实收 1 个 INVITE",
          str(recv_requests(m1, "INVITE")))
    check(sent_responses(m1, 180, "INVITE") >= 1, "ext1 发出 180 Ringing")
    check(recv_requests(m1, "CANCEL") == 1, "ext1 实收恰好 1 个 CANCEL",
          str(recv_requests(m1, "CANCEL")))
    check(sent_responses(m1, 487, "INVITE") == 1, "ext1 对 INVITE 回 487",
          str(sent_responses(m1, 487, "INVITE")))
    check(recv_requests(m1, "ACK") >= 1, "ext1 收到事务层 ACK", str(recv_requests(m1, "ACK")))

    check(recv_requests(m2, "INVITE") == 1, "ext2 实收 1 个 INVITE")
    check(sent_responses(m2, 200, "INVITE") == 1, "ext2 发出 1 个 200 OK",
          str(sent_responses(m2, 200, "INVITE")))
    check(recv_requests(m2, "ACK") >= 1, "ext2 收到 2xx ACK")
    check(recv_requests(m2, "CANCEL") == 0, "ext2 未收到 CANCEL")
    check(recv_requests(m2, "BYE") == 0, "挂断前 ext2 未收到 BYE")

    check(web_sent(s["sip_log"], "CANCEL ", "A") == 1, "本端对 A 仅发 1 次 CANCEL",
          str(web_sent(s["sip_log"], "CANCEL ", "A")))
    check(web_sent(s["sip_log"], "BYE ") == 0, "挂断前本端未发 BYE")

    # 值班台挂断赢家
    hangup(sid)
    wait_ext_settle(1.2)
    s2 = get_session(sid)
    m2b = parsed_ext(ext_signaling("ext2"))
    check(s2["status"] == "ended" and s2["outcome"] == "hung_up", "挂断后会话 ended/hung_up",
          f"{s2['status']}/{s2['outcome']}")
    check(s2["legs"]["B"]["state"] == "closed", "B 收到 BYE 200 后 closed",
          s2["legs"]["B"]["state"])
    check(recv_requests(m2b, "BYE") == 1, "ext2 实收恰好 1 个 BYE",
          str(recv_requests(m2b, "BYE")))
    check(sent_responses(m2b, 200, "BYE") == 1, "ext2 对 BYE 回 200",
          str(sent_responses(m2b, 200, "BYE")))
    check(web_sent(s2["sip_log"], "BYE ", "B") == 1, "本端对赢家 B 仅发 1 次 BYE",
          str(web_sent(s2["sip_log"], "BYE ", "B")))


def scenario_2_reject_a_early_backup() -> None:
    """② 一号立即拒接 → 提前补拨二号，二号延迟接听成功。"""
    title = "一号拒接 → 提前补拨二号并接听"
    print(f"\n=== 场景 2：{title} ===")
    payload = {
        "second_dial_delay": 3.0, "total_timeout": 10.0,
        "ext1": {"mode": "reject", "delay": 0.3, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "delay_answer", "delay": 1.0, "reject_code": 486, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 15)
    wait_ext_settle(2.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["outcome"] == "connected_ext2", "接通 ext2", s["outcome"])
    check(s["legs"]["A"]["state"] == "rejected", "A=rejected", s["legs"]["A"]["state"])
    check(s["legs"]["B"]["state"] == "answered", "B=answered", s["legs"]["B"]["state"])
    ev_rej = find_event(s, "rejected", "A")
    check(ev_rej is not None and "486" in ev_rej["text"], "时间线记录 A 486 拒接",
          ev_rej and ev_rej["text"])
    ev_b = find_event(s, "invite_sent", "B")
    check(ev_b is not None and ev_b["t"] < 1.5, "A 拒接后 B 提前拨出（<1.5s）",
          str(ev_b and ev_b["t"]))
    check(ev_b is not None and "提前补拨" in ev_b["text"], "B 事件标注提前补拨",
          ev_b and ev_b["text"])

    check(sent_responses(m1, 486, "INVITE") == 1, "ext1 发出 486",
          str(sent_responses(m1, 486, "INVITE")))
    check(recv_requests(m1, "ACK") >= 1, "ext1 收到拒接事务 ACK")
    check(recv_requests(m1, "CANCEL") == 0, "ext1 未被 CANCEL（拒接路不撤销）")
    check(sent_responses(m2, 200, "INVITE") == 1, "ext2 延迟后 200")
    check(recv_requests(m2, "ACK") >= 1, "ext2 收到 ACK")
    check(recv_requests(m2, "CANCEL") == 0, "ext2 未被 CANCEL")
    check(web_sent(s["sip_log"], "CANCEL ") == 0, "全程未发 CANCEL")


def scenario_3_reject_b_a_answers() -> None:
    """③ 二号在补拨后拒接，一号延迟到 3s 接听 → 一号胜。"""
    title = "二号拒接、一号延迟接听（一路拒接另一路仍可接）"
    print(f"\n=== 场景 3：{title} ===")
    payload = {
        "second_dial_delay": 1.5, "total_timeout": 10.0,
        "ext1": {"mode": "delay_answer", "delay": 3.0, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "reject", "delay": 0.3, "reject_code": 603, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 15)
    wait_ext_settle(2.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["outcome"] == "connected_ext1", "接通 ext1", s["outcome"])
    check(s["winner"] == "A", "winner=A", s["winner"])
    check(s["legs"]["B"]["state"] == "rejected", "B=rejected", s["legs"]["B"]["state"])
    check(s["legs"]["A"]["state"] == "answered", "A=answered", s["legs"]["A"]["state"])
    ev_b = find_event(s, "invite_sent", "B")
    check(ev_b is not None and abs(ev_b["t"] - 1.5) < 1.2, "B 在 ~1.5s 补拨",
          str(ev_b and ev_b["t"]))
    at = s["legs"]["A"]["answered_t"]
    check(at is not None and 2.2 <= at <= 4.6, "A 约在首拨后 3s 接听", str(at))

    check(sent_responses(m2, 603, "INVITE") == 1, "ext2 发出 603",
          str(sent_responses(m2, 603, "INVITE")))
    check(recv_requests(m2, "ACK") >= 1, "ext2 收到 ACK")
    check(recv_requests(m2, "CANCEL") == 0, "ext2 未被 CANCEL")
    check(sent_responses(m1, 180, "INVITE") >= 1, "ext1 振铃过")
    check(sent_responses(m1, 200, "INVITE") == 1, "ext1 发出 200",
          str(sent_responses(m1, 200, "INVITE")))
    check(recv_requests(m1, "ACK") >= 1, "ext1 收到 ACK")
    check(recv_requests(m1, "CANCEL") == 0, "赢家 A 未被 CANCEL")
    check(web_sent(s["sip_log"], "CANCEL ") == 0, "全程无需 CANCEL")


def scenario_4_both_rejected() -> None:
    """④ 两路均拒接 → 立即报未接通。"""
    title = "两路拒接 → 未接通（both_rejected）"
    print(f"\n=== 场景 4：{title} ===")
    payload = {
        "second_dial_delay": 2.0, "total_timeout": 8.0,
        "ext1": {"mode": "reject", "delay": 0.2, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "reject", "delay": 0.2, "reject_code": 603, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 12)
    wait_ext_settle(1.5)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["status"] == "failed" and s["outcome"] == "no_answer_both_rejected",
          "结果 failed/no_answer_both_rejected", f"{s['status']}/{s['outcome']}")
    check(s["legs"]["A"]["state"] == "rejected" and s["legs"]["B"]["state"] == "rejected",
          "两路均 rejected")
    ev = find_event(s, "both_rejected")
    check(ev is not None and ev["t"] < 3.0, "在总时限前快速判定双拒", str(ev and ev["t"]))
    check(sent_responses(m1, 486, "INVITE") == 1, "ext1 486")
    check(sent_responses(m2, 603, "INVITE") == 1, "ext2 603")
    check(recv_requests(m1, "ACK") >= 1 and recv_requests(m2, "ACK") >= 1, "两路拒接都收到 ACK")
    check(web_sent(s["sip_log"], "CANCEL ") == 0, "双拒场景不发 CANCEL")


def scenario_5_timeout() -> None:
    """⑤ 两路只振铃，总时限到 → 未接通，两路各收一个 CANCEL 并回 487。"""
    title = "总时限无人接听 → 未接通并撤销两路"
    print(f"\n=== 场景 5：{title} ===")
    payload = {
        "second_dial_delay": 1.5, "total_timeout": 4.0,
        "ext1": {"mode": "ring", "delay": 0.0, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "ring", "delay": 0.0, "reject_code": 486, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 12)
    wait_ext_settle(2.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["status"] == "failed" and s["outcome"] == "no_answer_timeout",
          "结果 failed/no_answer_timeout", f"{s['status']}/{s['outcome']}")
    ev = find_event(s, "deadline")
    check(ev is not None and 3.6 <= ev["t"] <= 5.0, "deadline 事件在 ~4s", str(ev and ev["t"]))
    check(s["legs"]["A"]["state"] == "canceled" and s["legs"]["B"]["state"] == "canceled",
          "两路均 canceled", f"{s['legs']['A']['state']}/{s['legs']['B']['state']}")
    for key, msgs in (("ext1", m1), ("ext2", m2)):
        check(recv_requests(msgs, "CANCEL") == 1, f"{key} 实收 1 个 CANCEL",
              str(recv_requests(msgs, "CANCEL")))
        check(sent_responses(msgs, 200, "CANCEL") == 1, f"{key} 对 CANCEL 回 200")
        check(sent_responses(msgs, 487, "INVITE") == 1, f"{key} 对 INVITE 回 487")
    check(web_sent(s["sip_log"], "CANCEL ") == 2, "本端共发 2 个 CANCEL",
          str(web_sent(s["sip_log"], "CANCEL ")))


def scenario_6_late_answer_after_cancel_winner() -> None:
    """⑥ A 3s 接听胜出；B 在 CANCEL 后迟到发 200 → ACK + 唯一 BYE。"""
    title = "撤销后迟到接听（有赢家）→ 迟到应答 ACK 且落选路只 BYE 一次"
    print(f"\n=== 场景 6：{title} ===")
    payload = {
        "second_dial_delay": 1.5, "total_timeout": 10.0,
        "ext1": {"mode": "delay_answer", "delay": 3.0, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "answer_after_cancel", "delay": 0.6, "reject_code": 486,
                 "late_delay": 0.6},
    }
    sid = dial(payload)
    s = wait_decision(sid, 15)
    wait_ext_settle(3.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["outcome"] == "connected_ext1", "A 率先接听胜出", s["outcome"])
    check(s["winner"] == "A", "winner=A", s["winner"])
    kinds = event_kinds(s)
    i_cancel = max((i for i, e in enumerate(s["timeline"]) if e["kind"] == "cancel_sent"
                    and e.get("slot") == "B"), default=-1)
    i_late = max((i for i, e in enumerate(s["timeline"]) if e["kind"] == "late_answer"
                  and e.get("slot") == "B"), default=-1)
    check(i_cancel >= 0 and i_late > i_cancel, "时间线：B 的 CANCEL 早于迟到应答处理",
          f"cancel_idx={i_cancel} late_idx={i_late}")
    ev_late = find_event(s, "late_answer", "B")
    check(ev_late is not None and "BYE" in ev_late["text"], "迟到事件说明 ACK+BYE 处理",
          ev_late and ev_late["text"])

    check(recv_requests(m2, "INVITE") == 1, "ext2 收到 INVITE")
    check(sent_responses(m2, 180, "INVITE") >= 1, "ext2 先振铃")
    check(recv_requests(m2, "CANCEL") == 1, "ext2 收到 CANCEL",
          str(recv_requests(m2, "CANCEL")))
    check(sent_responses(m2, 200, "CANCEL") == 1, "ext2 对 CANCEL 回 200")
    check(sent_responses(m2, 200, "INVITE") == 1, "ext2 撤销后迟到发出 1 个 200(INVITE)",
          str(sent_responses(m2, 200, "INVITE")))
    check(recv_requests(m2, "ACK") == 1, "ext2 对迟到 200 收到 1 个 ACK",
          str(recv_requests(m2, "ACK")))
    check(recv_requests(m2, "BYE") == 1, "ext2 落选对话实收恰好 1 个 BYE",
          str(recv_requests(m2, "BYE")))
    check(sent_responses(m2, 200, "BYE") == 1, "ext2 对 BYE 回 200")
    check(s["legs"]["B"]["bye_sent"] is True, "会话记录 B bye_sent=True")
    check(s["legs"]["B"]["state"] == "closed", "B 最终 closed", s["legs"]["B"]["state"])
    check(web_sent(s["sip_log"], "BYE ", "B") == 1, "本端对 B 只发 1 次 BYE",
          str(web_sent(s["sip_log"], "BYE ", "B")))
    check(web_sent(s["sip_log"], "ACK ", "B") >= 1, "本端对 B 的迟到 200 发过 ACK")

    check(sent_responses(m1, 200, "INVITE") == 1, "赢家 A 发出 200")
    check(recv_requests(m1, "ACK") >= 1, "赢家 A 收到 ACK")
    check(recv_requests(m1, "BYE") == 0, "赢家 A 未收到 BYE（未挂断）")


def scenario_7_late_after_deadline() -> None:
    """⑦ 总时限到后，撤销中的 ext1 迟到应答 → 仍按落选 ACK+BYE；结果仍未接通。"""
    title = "总时限后迟到应答 → 报未接通，迟到路 ACK+唯一 BYE"
    print(f"\n=== 场景 7：{title} ===")
    payload = {
        "second_dial_delay": 1.0, "total_timeout": 3.0,
        "ext1": {"mode": "answer_after_cancel", "delay": 0.5, "reject_code": 486,
                 "late_delay": 0.5},
        "ext2": {"mode": "ring", "delay": 0.0, "reject_code": 486, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 12)
    wait_ext_settle(3.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["status"] == "failed" and s["outcome"] == "no_answer_timeout",
          "仍判定未接通（超时）", f"{s['status']}/{s['outcome']}")
    check(find_event(s, "late_answer", "A") is not None, "时间线记录 A 迟到应答按落选处理")
    check(recv_requests(m1, "CANCEL") == 1, "ext1 收到 CANCEL")
    check(sent_responses(m1, 200, "INVITE") == 1, "ext1 迟到 200(INVITE) 1 个")
    check(recv_requests(m1, "ACK") == 1, "ext1 收到迟到应答的 ACK",
          str(recv_requests(m1, "ACK")))
    check(recv_requests(m1, "BYE") == 1, "ext1 收到唯一 BYE",
          str(recv_requests(m1, "BYE")))
    check(sent_responses(m1, 200, "BYE") == 1, "ext1 回 BYE 200")
    check(web_sent(s["sip_log"], "BYE ") == 1, "本端仅发 1 个 BYE（迟到 A 路）",
          str(web_sent(s["sip_log"], "BYE ")))

    check(recv_requests(m2, "CANCEL") == 1, "ext2 收到 CANCEL")
    check(sent_responses(m2, 487, "INVITE") == 1, "ext2 回 487")
    check(sent_responses(m2, 200, "INVITE") == 0, "ext2 没有迟到 200")


def scenario_8_race_both_answer() -> None:
    """⑧ 两路几乎同时 200：首个处理者胜，另一路 ACK+BYE；随后挂断赢家。"""
    title = "两路近乎同时接听（race_answer 确定性竞速）→ 首个应答决胜，落选路唯一 BYE"
    print(f"\n=== 场景 8：{title} ===")
    payload = {
        "second_dial_delay": 1.0, "total_timeout": 8.0,
        # A 在 t≈0 起等 2.0s 发 200；B 在 t≈1.0 拨入后等 1.0s 发 200 —— 两者几乎同时
        "ext1": {"mode": "race_answer", "delay": 2.0, "reject_code": 486, "late_delay": 0.8},
        "ext2": {"mode": "race_answer", "delay": 1.0, "reject_code": 486, "late_delay": 0.8},
    }
    sid = dial(payload)
    s = wait_decision(sid, 15)
    wait_ext_settle(3.0)
    s = get_session(sid)
    m1 = parsed_ext(ext_signaling("ext1"))
    m2 = parsed_ext(ext_signaling("ext2"))

    check(s["status"] == "connected" and s["winner"] in ("A", "B"),
          "有唯一赢家", f"status={s['status']} winner={s['winner']}")
    check(sent_responses(m1, 200, "INVITE") == 1, "ext1 发出 200",
          str(sent_responses(m1, 200, "INVITE")))
    check(sent_responses(m2, 200, "INVITE") == 1, "ext2 发出 200",
          str(sent_responses(m2, 200, "INVITE")))
    check(recv_requests(m1, "ACK") == 1 and recv_requests(m2, "ACK") == 1,
          "两份接听应答都各收到 1 个 ACK",
          f"ACK A={recv_requests(m1, 'ACK')} B={recv_requests(m2, 'ACK')}")

    bye1 = recv_requests(m1, "BYE")
    bye2 = recv_requests(m2, "BYE")
    check(bye1 + bye2 == 1, "竞争后恰好一路收到 1 个 BYE（落选）", f"BYE A={bye1} B={bye2}")
    winner = s["winner"]
    loser = "B" if winner == "A" else "A"
    check(s["legs"][winner]["bye_sent"] is False, "赢家未发 BYE")
    check(s["legs"][loser]["bye_sent"] is True, "落选路 BYE 标志为真")
    check(web_sent(s["sip_log"], "BYE ") == 1, "本端仅 1 个 BYE",
          str(web_sent(s["sip_log"], "BYE ")))

    # 挂断赢家后，赢家也收到一个 BYE
    hangup(sid)
    wait_ext_settle(1.2)
    m1b = parsed_ext(ext_signaling("ext1"))
    m2b = parsed_ext(ext_signaling("ext2"))
    total_bye = recv_requests(m1b, "BYE") + recv_requests(m2b, "BYE")
    check(total_bye == 2, "挂断赢家后两路各 1 个 BYE（合计 2）", f"total={total_bye}")
    s2 = get_session(sid)
    check(s2["status"] == "ended", "会话结束")


def scenario_9_burst_delay_partial_cancel() -> None:
    """⑨ 并发 8 路延迟接听，3 路提前撤销 → 撤销路 487 且无迟到 200；等待线程峰值=1。"""
    title = "并发 8 路 · 延迟接听 · 3 路提前撤销（共享调度）"
    print(f"\n=== 场景 9：{title} ===")
    payload = {
        "count": 8, "cancel_count": 3, "cancel_delay": 1.0,
        "behavior": {"mode": "delay_answer", "delay": 2.5,
                     "reject_code": 486, "late_delay": 0.8},
    }
    sid = burst(payload)
    s = wait_burst_done(sid, 30)
    m1 = parsed_ext(ext_signaling("ext1"))

    check(s["status"] == "done", "并发会话已结束", s["status"])
    check(s["summary"]["answered"] == 5, "5 路接听(200)", str(s["summary"]))
    check(s["summary"]["canceled"] == 3, "3 路撤销(487)", str(s["summary"]))

    sched = s["scheduler"]
    check(sched.get("waiting_threads_peak") == 1,
          "分机等待线程峰值 == 1（共享调度，不随来电数增长）",
          str(sched))
    check((sched.get("timers_peak") or 0) >= 8,
          "在途定时器峰值 >= 8（8 路等待共用 1 个调度线程）",
          str(sched.get("timers_peak")))

    for leg in s["legs"]:
        if leg["will_cancel"]:
            check(leg["final_code"] == 487, f"#{leg['i']} 撤销路终态 487",
                  str(leg["final_code"]))
        else:
            check(leg["final_code"] == 200, f"#{leg['i']} 未撤销路终态 200",
                  str(leg["final_code"]))
        check(leg["ext_final_sent_t"] is not None,
              f"#{leg['i']} 分机侧终态实际发出时刻已记录", str(leg["ext_final_sent_t"]))
    cancel_times = [leg["ext_final_sent_t"] for leg in s["legs"] if leg["will_cancel"]]
    answer_times = [leg["ext_final_sent_t"] for leg in s["legs"] if not leg["will_cancel"]]
    check(all(t is not None and 0.5 <= t <= 2.0 for t in cancel_times),
          "3 路 487 在撤销时点(~1.0s)附近发出", str(cancel_times))
    check(all(t is not None and 2.0 <= t <= 3.6 for t in answer_times),
          "5 路 200 在各自接听时点(~2.5s)发出", str(answer_times))

    check(recv_requests(m1, "INVITE") == 8, "ext1 实收 8 个 INVITE",
          str(recv_requests(m1, "INVITE")))
    check(recv_requests(m1, "CANCEL") == 3, "ext1 实收 3 个 CANCEL",
          str(recv_requests(m1, "CANCEL")))
    check(sent_responses(m1, 200, "INVITE") == 5, "ext1 发出 5 个 200(INVITE)",
          str(sent_responses(m1, 200, "INVITE")))
    check(sent_responses(m1, 487, "INVITE") == 3, "ext1 发出 3 个 487",
          str(sent_responses(m1, 487, "INVITE")))
    check(web_sent(s["sip_log"], "INVITE ") == 8, "本端发出 8 个 INVITE",
          str(web_sent(s["sip_log"], "INVITE ")))


def scenario_10_burst_answer_after_cancel() -> None:
    """⑩ 并发 6 路全部提前撤销，撤销后接听模式：按首次 CANCEL 时刻起算延时回 200。"""
    title = "并发 6 路全撤销 · 撤销后迟到接听（按首次 CANCEL 起算）"
    print(f"\n=== 场景 10：{title} ===")
    payload = {
        "count": 6, "cancel_count": 6, "cancel_delay": 0.8,
        "behavior": {"mode": "answer_after_cancel", "delay": 0.5,
                     "reject_code": 486, "late_delay": 1.2},
    }
    sid = burst(payload)
    s = wait_burst_done(sid, 30)
    m1 = parsed_ext(ext_signaling("ext1"))

    check(s["status"] == "done", "并发会话已结束", s["status"])
    check(s["summary"]["answered"] == 6, "6 路全部（迟到）接听", str(s["summary"]))
    check(s["scheduler"].get("waiting_threads_peak") == 1,
          "分机等待线程峰值 == 1", str(s["scheduler"]))

    deltas = []
    for leg in s["legs"]:
        check(leg["final_code"] == 200, f"#{leg['i']} 终态 200（撤销后迟到接听）",
              str(leg["final_code"]))
        sent_t, cancel_t = leg["ext_final_sent_t"], leg["ext_first_cancel_t"]
        check(sent_t is not None and cancel_t is not None,
              f"#{leg['i']} 分机记录首次撤销与终态发出时刻")
        if sent_t is not None and cancel_t is not None:
            deltas.append(round(sent_t - cancel_t, 3))
    check(all(0.8 <= d <= 1.7 for d in deltas) and len(deltas) == 6,
          "6 路 200 均在首次 CANCEL 后 ~1.2s 发出", str(deltas))

    check(sent_responses(m1, 200, "CANCEL") == 6, "ext1 对 6 个 CANCEL 回 200",
          str(sent_responses(m1, 200, "CANCEL")))
    check(sent_responses(m1, 200, "INVITE") == 6, "ext1 迟到发出 6 个 200(INVITE)",
          str(sent_responses(m1, 200, "INVITE")))
    check(sent_responses(m1, 487, "INVITE") == 0, "撤销后接听模式不发 487",
          str(sent_responses(m1, 487, "INVITE")))
    check(recv_requests(m1, "BYE") == 6, "6 路接听对话各收 1 个 BYE 清理",
          str(recv_requests(m1, "BYE")))


def scenario_11_raw_retransmit_and_cancel() -> None:
    """⑪ 原始 UDP 直连分机：INVITE 重传重发最近应答且计时照常；
    延迟接听在接听前 CANCEL → 487 且原定时点不再发 200；
    撤销后接听按首次 CANCEL 起算。"""
    title = "分机直测：INVITE 重传 / 接听前撤销 / 首次 CANCEL 起算"
    print(f"\n=== 场景 11：{title} ===")
    target = parse_sip_target(EXT1_SIP)
    base = EXT_HTTP["ext1"]

    # ---- A. INVITE 重传：重发最近一次应答，原计时照常 ----
    http("POST", f"{base}/reset", {})
    status, _ = http("POST", f"{base}/mode",
                     {"mode": "delay_answer", "delay": 2.0, "late_delay": 0.8})
    check(status == 200, "设置 ext1 为延迟接听(2.0s)")
    sock = raw_uac()
    sport = sock.getsockname()[1]
    cid_a = f"rtx-{new_call_id()}"
    invite = raw_invite(cid_a, new_branch(), new_tag(), sport, target)
    invite_bytes = serialize_message(invite)

    t0 = time.monotonic()
    sock.sendto(invite_bytes, target)
    r100, _ = raw_wait_resp(sock, cid_a, 100, "INVITE", 2.0)
    check(r100 is not None, "A: 收到 100 Trying")
    r180, _ = raw_wait_resp(sock, cid_a, 180, "INVITE", 2.0)
    check(r180 is not None, "A: 收到 180 Ringing")

    sock.sendto(invite_bytes, target)  # 重传同一 INVITE
    r180b, _ = raw_wait_resp(sock, cid_a, 180, "INVITE", 1.5)
    check(r180b is not None, "A: 重传后分机重发最近一次应答(180)")
    if r180 is not None and r180b is not None:
        check((r180b.header("To") or "") == (r180.header("To") or "")
              and (r180b.header("CSeq") or "") == "1 INVITE",
              "A: 重发的 180 与原 180 一致（同 To tag/CSeq）")

    r200, t200 = raw_wait_resp(sock, cid_a, 200, "INVITE", 4.0)
    check(r200 is not None, "A: 收到 200 OK")
    if t200 is not None:
        dt = t200 - t0
        check(1.7 <= dt <= 2.8, "A: 200 仍按首个 INVITE 的原定时点(~2.0s)发出", f"{dt:.3f}s")
    if r200 is not None:
        raw_ack_bye_cleanup(sock, invite, r200, target, sport)
    sock.close()

    # ---- B. 延迟接听在接听前收到 CANCEL → 487，原定时点不再发 200 ----
    http("POST", f"{base}/mode",
         {"mode": "delay_answer", "delay": 2.5, "late_delay": 0.8})
    sock = raw_uac()
    sport = sock.getsockname()[1]
    cid_b = f"cancel-{new_call_id()}"
    invite_b = raw_invite(cid_b, new_branch(), new_tag(), sport, target)
    t0 = time.monotonic()
    raw_send(sock, invite_b, target)
    r100, _ = raw_wait_resp(sock, cid_b, 100, "INVITE", 2.0)
    r180, _ = raw_wait_resp(sock, cid_b, 180, "INVITE", 2.0)
    check(r100 is not None and r180 is not None, "B: 100/180 已收")

    while time.monotonic() - t0 < 1.0:
        time.sleep(0.02)
    raw_send(sock, raw_cancel(invite_b), target)
    rc200, _ = raw_wait_resp(sock, cid_b, 200, "CANCEL", 2.0)
    check(rc200 is not None, "B: CANCEL 收到 200")
    r487, t487 = raw_wait_resp(sock, cid_b, 487, "INVITE", 2.0)
    check(r487 is not None, "B: INVITE 以 487 结束")
    # 原定时点(2.5s)之后仍不应有 200(INVITE)
    late200, _ = raw_wait_resp(sock, cid_b, 200, "INVITE", max(0.1, 3.4 - (time.monotonic() - t0)))
    check(late200 is None, "B: 原定时点过后未再发出 200（接听已被撤销）")
    sock.close()

    # ---- C. 撤销后接听：按首次 CANCEL 时刻起算，重复 CANCEL 不重排 ----
    http("POST", f"{base}/mode",
         {"mode": "answer_after_cancel", "delay": 0.5, "late_delay": 1.0})
    sock = raw_uac()
    sport = sock.getsockname()[1]
    cid_c = f"firstcancel-{new_call_id()}"
    invite_c = raw_invite(cid_c, new_branch(), new_tag(), sport, target)
    t0 = time.monotonic()
    raw_send(sock, invite_c, target)
    raw_wait_resp(sock, cid_c, 180, "INVITE", 2.0)

    while time.monotonic() - t0 < 0.4:
        time.sleep(0.02)
    raw_send(sock, raw_cancel(invite_c), target)   # 首次 CANCEL @0.4s
    t_first = time.monotonic()
    rc1, _ = raw_wait_resp(sock, cid_c, 200, "CANCEL", 2.0)
    check(rc1 is not None, "C: 首次 CANCEL 收到 200")
    while time.monotonic() - t0 < 1.0:
        time.sleep(0.02)
    raw_send(sock, raw_cancel(invite_c), target)   # 重复 CANCEL @1.0s
    rc2, _ = raw_wait_resp(sock, cid_c, 200, "CANCEL", 2.0)
    check(rc2 is not None, "C: 重复 CANCEL 仍回 200")

    r200c, t200c = raw_wait_resp(sock, cid_c, 200, "INVITE", 4.0)
    check(r200c is not None, "C: 撤销后仍收到 200(INVITE)")
    if t200c is not None:
        dt = t200c - t_first
        check(0.75 <= dt <= 1.45,
              "C: 200 在首次 CANCEL 后 ~1.0s 发出（未按重复 CANCEL 重排）",
              f"{dt:.3f}s")
    if r200c is not None:
        raw_ack_bye_cleanup(sock, invite_c, r200c, target, sport)
    sock.close()


def scenario_12_burst_full_20_shared_scheduler() -> None:
    """⑫ 满载 20 路并发：全部接听；等待线程峰值=1、在途定时器峰值≥20。"""
    title = "满载 20 路并发 · 共享调度指标"
    print(f"\n=== 场景 12：{title} ===")
    payload = {
        "count": 20, "cancel_count": 0, "cancel_delay": 1.0,
        "behavior": {"mode": "auto", "delay": 1.5,
                     "reject_code": 486, "late_delay": 0.8},
    }
    sid = burst(payload)
    s = wait_burst_done(sid, 40)

    check(s["status"] == "done", "并发会话已结束", s["status"])
    check(s["summary"]["answered"] == 20, "20 路全部接听", str(s["summary"]))
    sched = s["scheduler"]
    check(sched.get("waiting_threads_peak") == 1,
          "20 路在途时等待线程峰值仍为 1", str(sched))
    check((sched.get("timers_peak") or 0) >= 20,
          "在途定时器峰值 >= 20（20 路等待复用同一调度线程）",
          str(sched.get("timers_peak")))
    times = [leg["ext_final_sent_t"] for leg in s["legs"]]
    check(all(t is not None for t in times), "20 路均有分机侧终态发出时刻")
    check(all(1.0 <= t <= 2.6 for t in times if t is not None),
          "20 路 200 均在各自时点(~1.5s)发出",
          str([round(t, 2) for t in times if t is not None]))

    # API 校验：撤销路数不能大于并发路数
    status, _ = http("POST", f"{WEB_BASE}/api/bursts",
                     {"count": 2, "cancel_count": 5, "cancel_delay": 0.5,
                      "behavior": {"mode": "auto", "delay": 0.5,
                                   "reject_code": 486, "late_delay": 0.5}})
    check(status == 422, "cancel_count > count 被 422 拒绝", f"status={status}")


def unit_checks() -> None:
    print("\n=== 单元检查：sipkit 报文往返 ===")
    from sipkit.sipmsg import serialize_message, SipMessage, parse_name_addr, uri_host_port
    req = SipMessage(method="INVITE", request_uri="sip:1001@ext1:5060", headers=[
        ("Via", "SIP/2.0/UDP web:5060;branch=z9hG4bKabc;rport"),
        ("From", '"Duty" <sip:d@web>;tag=t1'),
        ("To", "<sip:1001@ext1:5060>"),
        ("Call-ID", "cid@x"),
        ("CSeq", "1 INVITE"),
    ])
    raw = serialize_message(req)
    parsed = parse_message(raw)
    check(parsed.method == "INVITE" and parsed.request_uri.startswith("sip:1001@"),
          "INVITE 序列化/解析往返")
    check(parsed.header("Call-ID") == "cid@x", "头字段保留")
    check(raw.endswith(b"\r\n\r\n"), "报文以 CRLFCRLF 结束")
    resp = parse_message(
        "SIP/2.0 200 OK\r\nVia: SIP/2.0/UDP web:5060;branch=z9hG4bKabc\r\n"
        "To: <sip:1001@ext1:5060>;tag=u1\r\nCSeq: 1 INVITE\r\nContent-Length: 0\r\n\r\n"
    )
    check(resp.status_code == 200 and resp.reason == "OK", "响应解析")
    pa = parse_name_addr('<sip:1001@ext1:5060>;tag=u1')
    check(pa["params"].get("tag") == "u1", "To tag 解析")
    check(uri_host_port(pa["uri"]) == ("ext1", 5060), "URI host/port 解析")


def page_checks() -> None:
    print("\n=== 页面与静态资源 ===")
    for path in ("/", "/static/app.js", "/static/styles.css"):
        try:
            status = fetch_status(WEB_BASE + path)
            check(status == 200, f"GET {path} -> 200", f"status={status}")
        except Exception as e:  # noqa: BLE001
            check(False, f"GET {path}", str(e))
    status, st = http("GET", f"{WEB_BASE}/api/state")
    check(status == 200 and len(st.get("extensions", [])) == 2, "/api/state 返回两个分机",
          str(st.get("extensions")))


def main() -> int:
    print(f"WEB_BASE={WEB_BASE}")
    print(f"EXT_HTTP={EXT_HTTP}")
    if not wait_http(WEB_BASE, 30):
        print(f"❌ Web 未就绪：{WEB_BASE}（请先运行 scripts/run_local.sh 或 docker compose up）")
        return 2
    for key, url in EXT_HTTP.items():
        if not wait_http(url, 10):
            print(f"⚠️  分机 {key} 控制接口 {url} 未就绪（信令代理可能失败）")

    unit_checks()
    page_checks()

    scenarios = [
        scenario_1_standard_backup_and_hangup,
        scenario_2_reject_a_early_backup,
        scenario_3_reject_b_a_answers,
        scenario_4_both_rejected,
        scenario_5_timeout,
        scenario_6_late_answer_after_cancel_winner,
        scenario_7_late_after_deadline,
        scenario_8_race_both_answer,
        scenario_9_burst_delay_partial_cancel,
        scenario_10_burst_answer_after_cancel,
        scenario_11_raw_retransmit_and_cancel,
        scenario_12_burst_full_20_shared_scheduler,
    ]
    for fn in scenarios:
        try:
            fn()
        except Exception:  # noqa: BLE001
            global FAIL
            FAIL += 1
            FAILURES.append(fn.__name__)
            print(f"    💥 场景 {fn.__name__} 抛出异常：")
            traceback.print_exc()

    print("\n" + "=" * 64)
    print(f"断言通过 {PASS} 项，失败 {FAIL} 项")
    if FAIL:
        print("失败项/场景：")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print("🎉 全部关键场景通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
