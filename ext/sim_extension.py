#!/usr/bin/env python3
"""模拟 SIP 分机（信令演示用）。

一个进程同时提供：
  * SIP/UDP UAS（默认 5060）：接收 INVITE/CANCEL/ACK/BYE，按配置行为应答；
  * HTTP 控制接口（默认 8080）：/mode 设置行为、/reset 清空日志与指标、
    /signaling 查看实收信令、/state 查看配置与调度指标、/calls 查看每路呼叫终态。

并发调度（本次改造重点）：
  所有在途呼叫共用**一个**调度线程（SharedScheduler：堆 + Condition）。
  无论同时多少通电话在振铃/等待接听，阻塞在“等定时点”的线程恒为 1，
  不随在途来电数增长；每通电话仍按各自时点应答。指标见 /state.scheduler。

行为模式（保留原有试拨模式，语义不变）：
  auto                 收到 INVITE 后发 100/180，delay 秒后 200 OK
  delay_answer         同上，delay 可较长；接听前收到 CANCEL -> 487，原定时点不再发 200
  reject               发 100 后等待 delay，返回 reject_code 终态（期间 CANCEL -> 487）
  ring                 发 100/180 后一直振铃，直到 CANCEL -> 200(CANCEL)+487(INVITE)
  answer_after_cancel  振铃；收到 CANCEL 先回 200(CANCEL)，按**首次** CANCEL 时刻起算
                       late_delay 后向 INVITE 发 200（迟到接听）
  race_answer          到 delay 后无条件发 200（即使 CANCEL 同时到达），用于双应答竞速测试

同一 INVITE 重传：重发最近一次应答（100/180/终态），原定时点照常，不因重传重置。

仅信令，不协商/传输任何媒体。
"""
from __future__ import annotations

import heapq
import json
import os
import socket
import sys
import threading
import time
import traceback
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

MODES = {
    "auto", "delay_answer", "reject", "ring",
    "answer_after_cancel", "race_answer",
}


def clock_str(epoch: float | None) -> str | None:
    if epoch is None:
        return None
    return time.strftime("%H:%M:%S", time.localtime(epoch)) + f".{int((epoch % 1) * 1000):03d}"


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
            "time": clock_str(now),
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


class SchedulerMetrics:
    """共享调度器指标：证明“等待线程数不随在途来电数增长”。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.waiting_now = 0       # 当前阻塞在“等定时任务到期”的线程数（共享调度下为 0/1）
        self.waiting_peak = 0      # 等待线程峰值
        self.timers_pending = 0    # 在途定时任务数（= 正在等待各自时点的呼叫相关任务）
        self.timers_peak = 0       # 在途定时任务峰值
        self.tasks_executed = 0    # 已到期执行的定时任务数

    def thread_wait(self, on: bool) -> None:
        with self._lock:
            self.waiting_now += 1 if on else -1
            if self.waiting_now < 0:
                self.waiting_now = 0
            self.waiting_peak = max(self.waiting_peak, self.waiting_now)

    def timer_added(self) -> None:
        with self._lock:
            self.timers_pending += 1
            self.timers_peak = max(self.timers_peak, self.timers_pending)

    def timer_done(self, executed: bool) -> None:
        with self._lock:
            self.timers_pending = max(0, self.timers_pending - 1)
            if executed:
                self.tasks_executed += 1

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "waiting_threads_now": self.waiting_now,
                "waiting_threads_peak": self.waiting_peak,
                "timers_pending": self.timers_pending,
                "timers_peak": self.timers_peak,
                "tasks_executed": self.tasks_executed,
            }

    def reset(self) -> None:
        with self._lock:
            self.waiting_now = 0
            self.waiting_peak = 0
            self.timers_pending = 0
            self.timers_peak = 0
            self.tasks_executed = 0


class SharedScheduler:
    """全部呼叫共用的单线程定时调度器。

    用最小堆按到期时刻排序，唯一的工作线程总是只等到期最近的任务；
    新任务更早到期时通过 Condition 唤醒重排。取消采用惰性标记。
    """

    def __init__(self, metrics: SchedulerMetrics, name: str) -> None:
        self.metrics = metrics
        self._cv = threading.Condition()
        self._heap: list[tuple[float, int, dict]] = []
        self._seq = 0
        self.thread_name = name
        self._thread = threading.Thread(target=self._run, name=name, daemon=True)
        self._thread.start()

    def schedule(self, delay: float, fn) -> dict:
        """delay 秒后执行 fn；返回任务句柄（可 cancel）。"""
        task = {"due": time.monotonic() + max(0.0, delay), "fn": fn, "cancelled": False}
        with self._cv:
            self._seq += 1
            heapq.heappush(self._heap, (task["due"], self._seq, task))
            self.metrics.timer_added()
            self._cv.notify()
        return task

    @staticmethod
    def cancel(task: dict | None) -> None:
        """惰性标记取消；配合 purge_cancelled 立即从堆中清除。"""
        if task is not None:
            task["cancelled"] = True

    def purge_cancelled(self) -> None:
        """把已标记取消的任务立即从堆中移除（指标随即反映真实在途数）。"""
        with self._cv:
            kept = [entry for entry in self._heap if not entry[2]["cancelled"]]
            removed = len(self._heap) - len(kept)
            if removed:
                for _ in range(removed):
                    self.metrics.timer_done(executed=False)
                self._heap[:] = kept
                heapq.heapify(self._heap)
                self._cv.notify()

    def _pop_cancelled_locked(self) -> None:
        while self._heap and self._heap[0][2]["cancelled"]:
            heapq.heappop(self._heap)
            self.metrics.timer_done(executed=False)

    def _run(self) -> None:
        while True:
            with self._cv:
                while True:
                    self._pop_cancelled_locked()
                    if not self._heap:
                        self._cv.wait()  # 空闲等待，不计入“等待定时点”的线程
                        continue
                    due, _seq, task = self._heap[0]
                    remaining = due - time.monotonic()
                    if remaining > 0:
                        self.metrics.thread_wait(True)
                        self._cv.wait(remaining)
                        self.metrics.thread_wait(False)
                        continue
                    heapq.heappop(self._heap)
                    break
            if task["cancelled"]:
                self.metrics.timer_done(executed=False)
                continue
            self.metrics.timer_done(executed=True)
            try:
                task["fn"]()
            except Exception:  # noqa: BLE001
                traceback.print_exc()


class CallState:
    """一路呼叫（一个 INVITE 对话）的全部状态。"""

    def __init__(self, call_id: str, addr: tuple[str, int], request: SipMessage,
                 cfg: dict) -> None:
        self.call_id = call_id
        self.addr = addr
        self.request = request
        self.mode = cfg["mode"]
        self.late_delay = float(cfg["late_delay"])
        self.to_tag = new_tag()
        self.lock = threading.Lock()
        self.last_response: bytes | None = None
        self.created_epoch = time.time()
        # 终态（对 INVITE 的最终应答）——实际发出时刻在此记录
        self.final_sent = False
        self.final_code: int | None = None
        self.final_sent_epoch: float | None = None
        # CANCEL
        self.cancelled = False
        self.first_cancel_epoch: float | None = None
        # 挂在共享调度器上的任务句柄（仅 SIP 接收线程增删）
        self.tasks: list[dict] = []

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "call_id": self.call_id,
                "mode": self.mode,
                "created_epoch": round(self.created_epoch, 3),
                "created_clock": clock_str(self.created_epoch),
                "cancelled": self.cancelled,
                "first_cancel_epoch": (
                    round(self.first_cancel_epoch, 3)
                    if self.first_cancel_epoch is not None else None
                ),
                "first_cancel_clock": clock_str(self.first_cancel_epoch),
                "final_code": self.final_code,
                "final_sent_epoch": (
                    round(self.final_sent_epoch, 3)
                    if self.final_sent_epoch is not None else None
                ),
                "final_sent_clock": clock_str(self.final_sent_epoch),
            }


class SimState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.cfg: dict = dict(DEFAULT_CFG)
        self.calls: dict[str, CallState] = {}
        self.log = SignalingLog()
        self.metrics = SchedulerMetrics()

    def get_cfg(self) -> dict:
        with self.lock:
            return dict(self.cfg)

    def update_cfg(self, payload: dict) -> dict:
        with self.lock:
            if "mode" in payload and payload["mode"] in MODES:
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
        self.metrics.reset()
        with self.lock:
            self.calls.clear()


class SipSimulator:
    def __init__(self, state: SimState) -> None:
        self.state = state
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("0.0.0.0", SIP_PORT))
        self._running = True
        # 全部呼叫共用的调度线程：等待线程数恒为 1，不随在途来电增长
        self.scheduler = SharedScheduler(
            state.metrics, name=f"ext{EXT_NUMBER}-scheduler",
        )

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
            # 重传 INVITE：重发最近一次响应（标准 UAS 行为），原定时点照常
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

        cfg = self.state.get_cfg()
        call = CallState(cid, addr, req, cfg)
        with self.state.lock:
            self.state.calls[cid] = call

        # 立即 100 Trying
        trying = self.build_response(req, 100)
        call.last_response = self.send_message(trying, addr)

        # 不再为每路呼叫创建等待线程：把“到点动作”挂到共享调度器
        self._arm_call(call, cfg)

    def on_cancel(self, req: SipMessage, addr: tuple[str, int], cid: str) -> None:
        # 无论是否找到对话，都对 CANCEL 回 200
        ok = self.build_response(req, 200)
        self.send_message(ok, addr)
        with self.state.lock:
            call = self.state.calls.get(cid)
        if call is None:
            return

        with call.lock:
            first = not call.cancelled
            if first:
                call.cancelled = True
                call.first_cancel_epoch = time.time()

        if call.mode == "answer_after_cancel":
            # 撤销后接听：按**首次**收到 CANCEL 的时刻起算 late_delay，随后回 200；
            # 重复 CANCEL 只回 200(CANCEL)，不重排计时。
            if first:
                self._cancel_tasks(call)
                self._sched(call, call.late_delay, self._late_answer_task(call))
            return

        if call.mode == "race_answer":
            # 竞速模式：CANCEL 不影响既定 200（用于确定性构造双应答竞争）
            return

        # auto / delay_answer / reject / ring：撤销即终结 INVITE 为 487，
        # 并取消原定时任务 —— 原定时点不会再发 200/拒接。
        self._cancel_tasks(call)
        self._send_invite_final(call, call.request, call.addr, 487)

    def on_bye(self, req: SipMessage, addr: tuple[str, int]) -> None:
        ok = self.build_response(req, 200)
        self.send_message(ok, addr)

    # ---- 共享调度：到点动作注册 ----
    def _sched(self, call: CallState, delay: float, fn) -> None:
        call.tasks.append(self.scheduler.schedule(delay, fn))

    def _cancel_tasks(self, call: CallState) -> None:
        for task in call.tasks:
            self.scheduler.cancel(task)
        call.tasks.clear()
        self.scheduler.purge_cancelled()

    def _arm_call(self, call: CallState, cfg: dict) -> None:
        """按模式注册到点动作；每通电话仍按自己的时点应答。"""
        mode = call.mode
        req, addr = call.request, call.addr
        delay = float(cfg["delay"])
        reject_code = int(cfg["reject_code"])

        if mode == "reject":
            self._send_ringing(call, req, addr)
            self._sched(call, delay,
                        lambda: self._send_invite_final(call, req, addr, reject_code))
        elif mode == "ring":
            self._send_ringing(call, req, addr)
            # 演示总时限最长 180s；这里 200s 兜底，避免任务永久挂住
            self._sched(call, 200.0,
                        lambda: self._send_invite_final(call, req, addr, 487))
        elif mode == "auto":
            self._send_ringing(call, req, addr)
            self._sched(call, max(0.05, delay),
                        lambda: self._send_invite_final(call, req, addr, 200, contact=True))
        elif mode == "delay_answer":
            self._send_ringing(call, req, addr)
            self._sched(call, delay,
                        lambda: self._send_invite_final(call, req, addr, 200, contact=True))
        elif mode == "answer_after_cancel":
            self._send_ringing(call, req, addr)
            # 30s 内没收到 CANCEL（异常路径），按普通延迟接听兜底
            self._sched(call, 30.0,
                        lambda: self._send_invite_final(call, req, addr, 200, contact=True))
        elif mode == "race_answer":
            # 竞速测试模式：到点即向 INVITE 发 200，不因 CANCEL 提前中止
            self._send_ringing(call, req, addr)
            self._sched(call, max(0.0, delay),
                        lambda: self._send_invite_final(call, req, addr, 200, contact=True))

    def _late_answer_task(self, call: CallState):
        req, addr = call.request, call.addr

        def fire() -> None:
            # 模拟“撤销与接听赛跑”：CANCEL 已应答，这里迟到地向 INVITE 发 200
            self._send_invite_final(call, req, addr, 200, contact=True)

        return fire

    # ---- 响应发送 ----
    def _send_ringing(self, call: CallState, req: SipMessage, addr) -> None:
        ring = self.build_response(req, 180, to_tag=call.to_tag)
        call.last_response = self.send_message(ring, addr)

    def _send_invite_final(self, call: CallState, req: SipMessage, addr, code: int,
                           contact: bool = False) -> bool:
        """发送 INVITE 终态；每路仅一次（先到者胜），返回是否实际发出。"""
        with call.lock:
            if call.final_sent:
                return False
            resp = self.build_response(req, code, to_tag=call.to_tag, contact=contact)
            data = self.send_message(resp, addr)
            call.last_response = data
            call.final_sent = True
            call.final_code = code
            call.final_sent_epoch = time.time()
            return True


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
                sched = state.metrics.snapshot()
                sched["scheduler_thread"] = f"ext{EXT_NUMBER}-scheduler"
                self._send_json({"ext": EXT_NUMBER, "name": EXT_NAME,
                                 "cfg": state.get_cfg(), "active_calls": calls,
                                 "scheduler": sched})
            elif parsed.path == "/calls":
                with state.lock:
                    calls = [c.snapshot() for c in state.calls.values()]
                self._send_json({"ext": EXT_NUMBER, "name": EXT_NAME, "calls": calls})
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
          f"(contact {CONTACT_HOST}:{CONTACT_PORT}); HTTP control on 0.0.0.0:{HTTP_PORT}; "
          f"shared scheduler thread=ext{EXT_NUMBER}-scheduler", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        sip.stop()
        httpd.server_close()


if __name__ == "__main__":
    main()
