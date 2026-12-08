#!/usr/bin/env python3
"""模拟 SIP 分机（信令演示用）。

一个进程同时提供：
  * SIP/UDP UAS（默认 5060）：接收 INVITE/CANCEL/ACK/BYE，按配置行为应答；
  * HTTP 控制接口（默认 8080）：/mode 设置行为、/reset 清空日志、/signaling 查看实收信令。

行为模式：
  auto                 收到 INVITE 后发 100/180，delay 秒后 200 OK
  delay_answer         同上，delay 可较长（用于延迟接听场景）
  reject               发 100 后等待 delay，返回 reject_code 终态
  ring                 发 100/180 后一直振铃，直到 CANCEL -> 200(CANCEL)+487(INVITE)
  answer_after_cancel  振铃；收到 CANCEL 先回 200(CANCEL)，再等 late_delay 向 INVITE 发 200（迟到接听）
  race_answer          到 delay 后无条件发 200（即使 CANCEL 同时到达），用于双应答竞速测试

仅信令，不协商/传输任何媒体。
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# 允许在仓库内直接以 `python ext/sim_extension.py` 运行（sipkit 在仓库根）
_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from sipkit.sipmsg import SipMessage, new_tag, parse_message, serialize_message  # noqa: E402

EXT_NUMBER = os.environ.get("EXT_NUMBER", "1001")
EXT_NAME = os.environ.get("EXT_NAME", "一号分机")
SIP_PORT = int(os.environ.get("SIP_PORT", "5060"))
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8080"))
CONTACT_HOST = os.environ.get("CONTACT_HOST", "127.0.0.1")
CONTACT_PORT = int(os.environ.get("CONTACT_PORT", str(SIP_PORT)))

REASON_PHRASES = {
    100: "Trying",
    180: "Ringing",
    183: "Session Progress",
    200: "OK",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    408: "Request Timeout",
    480: "Temporarily Unavailable",
    486: "Busy Here",
    487: "Request Terminated",
    488: "Not Acceptable Here",
    500: "Server Internal Error",
    503: "Service Unavailable",
    603: "Decline",
    604: "Does Not Exist Anywhere",
    606: "Busy Everywhere",
}

DEFAULT_CFG = {
    "mode": "auto",
    "delay": 0.4,
    "reject_code": 486,
    "late_delay": 0.8,
}


class SignalingLog:
    def __init__(self, capacity: int = 1000):
        self._lock = threading.Lock()
        self._events: list[dict] = []
        self._next_id = 1
        self.capacity = capacity

    def add(self, direction: str, peer: str, text: str) -> dict:
        now = time.time()
        entry = {
            "id": 0,
            "epoch": round(now, 3),
            "time": time.strftime("%H:%M:%S", time.localtime(now))
                    + f".{int((now % 1) * 1000):03d}",
            "dir": direction,
            "peer": peer,
            "text": text,
        }
        with self._lock:
            entry["id"] = self._next_id
            self._next_id += 1
            self._events.append(entry)
            if len(self._events) > self.capacity:
                self._events = self._events[-self.capacity:]
        return entry

    def list(self, limit: int = 300) -> list[dict]:
        with self._lock:
            return [dict(e) for e in self._events[-limit:]]

    def reset(self) -> None:
        with self._lock:
            self._events.clear()
            self._next_id = 1


class CallState:
    def __init__(self, call_id: str, addr: tuple[str, int], request: SipMessage):
        self.call_id = call_id
        self.addr = addr
        self.request = request
        self.to_tag = new_tag()
        self.cancel_event = threading.Event()
        self.last_response: bytes | None = None
        self.flow_thread: threading.Thread | None = None


class SimState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.cfg: dict = dict(DEFAULT_CFG)
        self.calls: dict[str, CallState] = {}
        self.log = SignalingLog()

    def get_cfg(self) -> dict:
        with self.lock:
            return dict(self.cfg)

    def update_cfg(self, payload: dict) -> dict:
        with self.lock:
            if "mode" in payload and payload["mode"] in {
                "auto", "delay_answer", "reject", "ring",
                "answer_after_cancel", "race_answer"
            }:
                self.cfg["mode"] = payload["mode"]
            for key, cast in (("delay", float), ("late_delay", float)):
                if key in payload:
                    try:
                        self.cfg[key] = max(0.0, min(60.0, cast(payload[key])))
                    except (TypeError, ValueError):
                        pass
            if "reject_code" in payload:
                try:
                    code = int(payload["reject_code"])
                    if 300 <= code <= 699:
                        self.cfg["reject_code"] = code
                except (TypeError, ValueError):
                    pass
            return dict(self.cfg)

    def reset(self) -> None:
        self.log.reset()
        with self.lock:
            self.calls.clear()


class SipSimulator:
    def __init__(self, state: SimState) -> None:
        self.state = state
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("0.0.0.0", SIP_PORT))
        self._running = True

    # ---- 发送与日志 ----
    def send_message(self, msg: SipMessage, addr: tuple[str, int]) -> bytes:
        data = serialize_message(msg)
        self.sock.sendto(data, addr)
        self.state.log.add("send", f"{addr[0]}:{addr[1]}", data.decode("utf-8", "replace"))
        return data

    def build_response(self, req: SipMessage, code: int, *,
                       to_tag: str | None = None, contact: bool = False) -> SipMessage:
        reason = REASON_PHRASES.get(code, "OK" if 200 <= code < 300 else "Unknown")
        to_value = req.header("To", "") or ""
        if to_tag and "tag=" not in to_value.lower():
            to_value = f"{to_value};tag={to_tag}"
        headers = [
            ("Via", req.header("Via", "") or ""),
            ("From", req.header("From", "") or ""),
            ("To", to_value),
            ("Call-ID", req.header("Call-ID", "") or ""),
            ("CSeq", req.header("CSeq", "") or ""),
            ("Server", f"SimExt-{EXT_NUMBER}/1.0 (signaling-demo)"),
        ]
        if contact:
            headers.append(("Contact", f'<sip:{EXT_NUMBER}@{CONTACT_HOST}:{CONTACT_PORT}>'))
        return SipMessage(status_code=code, reason=reason, headers=headers)

    # ---- 收包循环 ----
    def serve_forever(self) -> None:
        while self._running:
            try:
                data, addr = self.sock.recvfrom(65535)
            except OSError:
                break
            peer = f"{addr[0]}:{addr[1]}"
            self.state.log.add("recv", peer, data.decode("utf-8", "replace"))
            try:
                msg = parse_message(data)
            except Exception:  # noqa: BLE001
                continue
            try:
                if msg.is_request():
                    self.handle_request(msg, addr)
                # 分机是 UAS，不应收到响应；若收到（例如串包）已记录日志
            except Exception:  # noqa: BLE001
                import traceback
                traceback.print_exc()

    def stop(self) -> None:
        self._running = False
        try:
            self.sock.close()
        except OSError:
            pass

    # ---- 请求分发 ----
    def handle_request(self, msg: SipMessage, addr: tuple[str, int]) -> None:
        method = msg.method
        cid = msg.header("Call-ID", "") or ""
        if method == "INVITE":
            self.on_invite(msg, addr, cid)
        elif method == "CANCEL":
            self.on_cancel(msg, addr, cid)
        elif method == "BYE":
            self.on_bye(msg, addr)
        elif method == "ACK":
            # ACK 无需应答；日志已记录
            return
        else:
            self.send_message(self.build_response(msg, 501), addr)

    def on_invite(self, req: SipMessage, addr: tuple[str, int], cid: str) -> None:
        with self.state.lock:
            call = self.state.calls.get(cid)
        if call is not None:
            # 重传 INVITE：重发最近一次响应（标准 UAS 行为）
            if call.last_response is not None:
                self.sock.sendto(call.last_response, addr)
                self.state.log.add(
                    "send", f"{addr[0]}:{addr[1]}",
                    call.last_response.decode("utf-8", "replace"),
                )
            else:
                resp = self.build_response(req, 100)
                call.last_response = self.send_message(resp, addr)
            return

        call = CallState(cid, addr, req)
        with self.state.lock:
            self.state.calls[cid] = call

        # 立即 100 Trying
        trying = self.build_response(req, 100)
        call.last_response = self.send_message(trying, addr)

        cfg = self.state.get_cfg()
        thread = threading.Thread(
            target=self.invite_flow, args=(call, req, addr, cfg),
            name=f"ext{EXT_NUMBER}-call-{cid[:8]}", daemon=True,
        )
        call.flow_thread = thread
        thread.start()

    def on_cancel(self, req: SipMessage, addr: tuple[str, int], cid: str) -> None:
        # 无论是否找到对话，都对 CANCEL 回 200
        ok = self.build_response(req, 200)
        self.send_message(ok, addr)
        with self.state.lock:
            call = self.state.calls.get(cid)
        if call is not None:
            call.cancel_event.set()

    def on_bye(self, req: SipMessage, addr: tuple[str, int]) -> None:
        ok = self.build_response(req, 200)
        self.send_message(ok, addr)

    # ---- 各行为的呼叫流程 ----
    def _send_ringing(self, call: CallState, req: SipMessage, addr) -> None:
        ring = self.build_response(req, 180, to_tag=call.to_tag)
        call.last_response = self.send_message(ring, addr)

    def _send_invite_final(self, call: CallState, req: SipMessage, addr, code: int,
                            contact: bool = False) -> bytes:
        resp = self.build_response(req, code, to_tag=call.to_tag, contact=contact)
        data = self.send_message(resp, addr)
        call.last_response = data
        return data

    def invite_flow(self, call: CallState, req: SipMessage, addr: tuple[str, int],
                    cfg: dict) -> None:
        mode = cfg["mode"]
        delay = float(cfg["delay"])
        reject_code = int(cfg["reject_code"])
        late_delay = float(cfg["late_delay"])

        try:
            if mode == "reject":
                self._send_ringing(call, req, addr)
                if call.cancel_event.wait(delay):
                    # 等待拒接期间被撤销
                    self._send_invite_final(call, req, addr, 487)
                    return
                self._send_invite_final(call, req, addr, reject_code)
                return

            if mode == "ring":
                self._send_ringing(call, req, addr)
                # 演示总时限最长 180s；这里 200s 兜底，避免线程永久挂住
                if call.cancel_event.wait(200.0):
                    self._send_invite_final(call, req, addr, 487)
                else:
                    self._send_invite_final(call, req, addr, 487)
                return

            if mode == "auto":
                self._send_ringing(call, req, addr)
                if call.cancel_event.wait(max(0.05, delay)):
                    self._send_invite_final(call, req, addr, 487)
                    return
                self._send_invite_final(call, req, addr, 200, contact=True)
                return

            if mode == "delay_answer":
                self._send_ringing(call, req, addr)
                if call.cancel_event.wait(delay):
                    self._send_invite_final(call, req, addr, 487)
                    return
                self._send_invite_final(call, req, addr, 200, contact=True)
                return

            if mode == "answer_after_cancel":
                self._send_ringing(call, req, addr)
                cancelled = call.cancel_event.wait(30.0)
                if cancelled:
                    # 模拟“撤销与接听赛跑”：CANCEL 已应答，这里迟到地向 INVITE 发 200
                    if late_delay > 0:
                        time.sleep(late_delay)
                    self._send_invite_final(call, req, addr, 200, contact=True)
                else:
                    # 30s 内没收到 CANCEL（异常路径），按普通延迟接听兜底
                    self._send_invite_final(call, req, addr, 200, contact=True)
                return

            if mode == "race_answer":
                # 竞速测试模式：到点即向 INVITE 发 200，不因 CANCEL 提前中止。
                # 用于确定性地构造“两路几乎同时接听”，验证首个 200 决胜、
                # 另一路 ACK 后只发一次 BYE。
                self._send_ringing(call, req, addr)
                time.sleep(max(0.0, delay))
                self._send_invite_final(call, req, addr, 200, contact=True)
                return
        except Exception:  # noqa: BLE001
            import traceback
            traceback.print_exc()


# ---------------- HTTP 控制接口 ----------------
def make_handler(state: SimState) -> type[BaseHTTPRequestHandler]:
    class ControlHandler(BaseHTTPRequestHandler):
        server_version = f"SimExt-{EXT_NUMBER}/1.0"

        def log_message(self, *_args) -> None:  # 静默常规访问日志
            pass

        def _send_json(self, obj: dict, code: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                self._send_json({"ok": True, "ext": EXT_NUMBER, "name": EXT_NAME,
                                 "sip_port": SIP_PORT, "http_port": HTTP_PORT})
            elif parsed.path == "/state":
                with state.lock:
                    calls = len(state.calls)
                self._send_json({"ext": EXT_NUMBER, "name": EXT_NAME,
                                 "cfg": state.get_cfg(), "active_calls": calls})
            elif parsed.path == "/signaling":
                qs = parse_qs(parsed.query)
                try:
                    limit = int(qs.get("limit", ["300"])[0])
                except ValueError:
                    limit = 300
                self._send_json({"ext": EXT_NUMBER, "name": EXT_NAME,
                                 "events": state.log.list(max(1, min(2000, limit)))})
            else:
                self._send_json({"error": "not found", "path": parsed.path}, 404)

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                payload = json.loads(raw.decode("utf-8") or "{}")
                if not isinstance(payload, dict):
                    payload = {}
            except (json.JSONDecodeError, UnicodeDecodeError):
                payload = {}

            if parsed.path == "/mode":
                cfg = state.update_cfg(payload)
                self._send_json({"ok": True, "cfg": cfg})
            elif parsed.path == "/reset":
                state.reset()
                self._send_json({"ok": True, "reset": True})
            else:
                self._send_json({"error": "not found", "path": parsed.path}, 404)

    return ControlHandler


def main() -> None:
    state = SimState()
    sip = SipSimulator(state)
    sip_thread = threading.Thread(target=sip.serve_forever, name="sip-udp", daemon=True)
    sip_thread.start()

    httpd = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), make_handler(state))
    httpd.daemon_threads = True

    print(f"[sim-ext {EXT_NUMBER}] SIP/UDP on 0.0.0.0:{SIP_PORT} "
          f"(contact {CONTACT_HOST}:{CONTACT_PORT}); HTTP control on 0.0.0.0:{HTTP_PORT}",
          flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        sip.stop()
        httpd.server_close()


if __name__ == "__main__":
    main()
