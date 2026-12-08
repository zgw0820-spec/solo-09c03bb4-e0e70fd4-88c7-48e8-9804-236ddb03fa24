"""访问模拟分机控制接口的极小 HTTP 工具（仅用标准库）。"""
from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any

from .config import HTTP_TIMEOUT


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
