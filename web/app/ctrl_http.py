"""访问模拟分机控制接口的极小 HTTP 工具（仅用标准库）。"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any

from .config import EXT_READY_TIMEOUT, HTTP_TIMEOUT


def http_json(url: str, method: str = "GET", obj: Any = None,
              timeout: float = HTTP_TIMEOUT) -> Any:
    data = None
    headers = {"Accept": "application/json"}
    if obj is not None:
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")[:500]
        raise RuntimeError(f"HTTP {e.code} from {url}: {body}") from e


def configure_extension(base: str, mode_payload: dict,
                        ready_timeout: float = EXT_READY_TIMEOUT) -> None:
    """等待分机控制接口就绪，然后清空旧日志/指标并下发本次行为。

    供双路试拨与并发试拨共用；阻塞式，请在线程池（asyncio.to_thread）中调用。
    """
    base = base.rstrip("/")
    deadline = time.monotonic() + ready_timeout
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
    http_json(f"{base}/mode", method="POST", obj=mode_payload, timeout=5.0)
