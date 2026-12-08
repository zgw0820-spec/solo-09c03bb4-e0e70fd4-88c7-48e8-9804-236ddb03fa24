"""极简 SIP/2.0 报文解析与序列化（仅信令演示用）。

只实现本项目需要的子集：请求行 / 状态行、大小写不敏感的头字段、
Content-Length 与原始 body。所有报文均以 CRLF 分隔。
"""
from __future__ import annotations

import re
import uuid
from dataclasses import dataclass, field

CRLF = "\r\n"


@dataclass
class SipMessage:
    # 请求
    method: str | None = None
    request_uri: str | None = None
    version: str = "SIP/2.0"
    # 响应
    status_code: int | None = None
    reason: str | None = None
    # 头字段按线上顺序保留 (name, value)，name 保留原始大小写
    headers: list[tuple[str, str]] = field(default_factory=list)
    body: bytes = b""

    def is_request(self) -> bool:
        return self.method is not None

    def is_response(self) -> bool:
        return self.status_code is not None

    def header(self, name: str, default: str | None = None) -> str | None:
        lname = name.lower()
        for n, v in self.headers:
            if n.lower() == lname:
                return v
        return default

    def headers_all(self, name: str) -> list[str]:
        lname = name.lower()
        return [v for n, v in self.headers if n.lower() == lname]


def parse_message(data: bytes | str) -> SipMessage:
    """解析 UDP 收到的 SIP 报文。容忍裸 LF 与折行。"""
    if isinstance(data, bytes):
        text = data.decode("utf-8", errors="replace")
    else:
        text = data

    # 展开折行（CRLF/LF 后紧跟空白）
    text = re.sub(r"(?:\r\n|\n)[ \t]+", " ", text)

    if "\r\n\r\n" in text:
        head, _, body_text = text.partition("\r\n\r\n")
    elif "\n\n" in text:
        head, _, body_text = text.partition("\n\n")
    else:
        head, body_text = text, ""

    lines = re.split(r"\r\n|\n", head)
    msg = SipMessage()
    start = lines[0].strip()
    parts = start.split(" ")
    if parts and parts[0].upper().startswith("SIP/"):
        msg.version = parts[0]
        msg.status_code = int(parts[1]) if len(parts) > 1 else 0
        msg.reason = " ".join(parts[2:])
    elif parts:
        msg.method = parts[0].upper()
        msg.request_uri = parts[1] if len(parts) > 1 else ""
        msg.version = parts[2] if len(parts) > 2 else "SIP/2.0"

    for line in lines[1:]:
        if not line.strip() or ":" not in line:
            continue
        name, value = line.split(":", 1)
        msg.headers.append((name.strip(), value.strip()))

    raw_body = body_text.encode("utf-8", errors="replace")
    cl = msg.header("Content-Length")
    if cl is not None:
        try:
            length = int(cl.strip())
        except ValueError:
            length = len(raw_body)
        msg.body = raw_body[:length] if length <= len(raw_body) else raw_body
    else:
        msg.body = raw_body
    return msg


def serialize_message(msg: SipMessage) -> bytes:
    """序列化为可直接 sendto 的字节；Content-Length 以 body 为准。"""
    lines: list[str] = []
    if msg.is_request():
        lines.append(f"{msg.method} {msg.request_uri} {msg.version}")
    else:
        lines.append(f"{msg.version} {msg.status_code} {msg.reason or ''}".rstrip())

    content_length_done = False
    for name, value in msg.headers:
        if name.lower() == "content-length":
            if content_length_done:
                continue
            content_length_done = True
            value = str(len(msg.body))
        lines.append(f"{name}: {value}")
    if not content_length_done:
        lines.append(f"Content-Length: {len(msg.body)}")

    head = CRLF.join(lines) + CRLF + CRLF
    return head.encode("utf-8") + msg.body


def new_branch() -> str:
    return "z9hG4bK" + uuid.uuid4().hex[:16]


def new_tag() -> str:
    return uuid.uuid4().hex[:12]


def new_call_id() -> str:
    return f"{uuid.uuid4().hex}@dutydial"


def parse_params(param_text: str) -> dict[str, str | bool]:
    """解析 `;k=v;k2` 形式的参数。"""
    out: dict[str, str | bool] = {}
    for item in (param_text or "").split(";"):
        item = item.strip()
        if not item:
            continue
        if "=" in item:
            k, v = item.split("=", 1)
            out[k.strip().lower()] = v.strip()
        else:
            out[item.strip().lower()] = True
    return out


_ADDR_RE = re.compile(
    r'^\s*(?:"(?P<disp>[^"]*)"\s*)?<?(?P<uri>sip:[^>;]+)>?\s*(?P<params>.*)$',
    re.IGNORECASE,
)


def parse_name_addr(value: str) -> dict:
    """解析 From/To/Contact 头，返回 display/uri/params。"""
    m = _ADDR_RE.match(value or "")
    if not m:
        return {"display": "", "uri": value or "", "params": {}}
    return {
        "display": (m.group("disp") or "").strip(),
        "uri": m.group("uri").strip(),
        "params": parse_params(m.group("params") or ""),
    }


def uri_host_port(uri: str, default_port: int = 5060) -> tuple[str, int]:
    """从 sip:user@host:port 中取 host/port。"""
    rest = uri.split(":", 1)[1] if ":" in uri else uri
    if "@" in rest:
        rest = rest.rsplit("@", 1)[1]
    if ";" in rest:
        rest = rest.split(";", 1)[0]
    if ":" in rest:
        host, port_s = rest.rsplit(":", 1)
        try:
            return host, int(port_s)
        except ValueError:
            return host, default_port
    return rest, default_port
