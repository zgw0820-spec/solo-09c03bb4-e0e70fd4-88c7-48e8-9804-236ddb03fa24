"""运行配置：全部可通过环境变量覆盖，便于 Docker Compose 与本机直跑。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def env_str(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class ExtTarget:
    key: str          # ext1 / ext2
    slot: str         # A / B（首拨 / 补拨）
    number: str       # 分机号
    name: str         # 展示名
    sip_host: str     # SIP/UDP 目标主机
    sip_port: int     # SIP/UDP 目标端口
    http_url: str     # 模拟分机控制接口

    @property
    def sip_addr(self) -> tuple[str, int]:
        return (self.sip_host, self.sip_port)


def _load_ext(key: str, slot: str, default_number: str, default_name: str) -> ExtTarget:
    prefix = key.upper()
    return ExtTarget(
        key=key,
        slot=slot,
        number=env_str(f"{prefix}_NUMBER", default_number),
        name=env_str(f"{prefix}_NAME", default_name),
        sip_host=env_str(f"{prefix}_SIP_HOST", key),
        sip_port=env_int(f"{prefix}_SIP_PORT", 5060),
        http_url=env_str(f"{prefix}_HTTP_URL", f"http://{key}:8080"),
    )


EXTENSIONS: dict[str, ExtTarget] = {
    "ext1": _load_ext("ext1", "A", "1001", "一号分机"),
    "ext2": _load_ext("ext2", "B", "1002", "二号分机"),
}

# 本端 SIP/UDP 监听与 Via/Contact 宣告地址
SIP_BIND_HOST = env_str("SIP_BIND_HOST", "0.0.0.0")
SIP_BIND_PORT = env_int("SIP_BIND_PORT", 5060)
SIP_VIA_HOST = env_str("SIP_VIA_HOST", "web")
SIP_VIA_PORT = env_int("SIP_VIA_PORT", SIP_BIND_PORT)
CALLER_USER = env_str("CALLER_USER", "dutydesk")

# 控制接口 HTTP 超时与等待
HTTP_TIMEOUT = float(env_str("CTRL_HTTP_TIMEOUT", "3.0"))
EXT_READY_TIMEOUT = float(env_str("EXT_READY_TIMEOUT", "20.0"))
