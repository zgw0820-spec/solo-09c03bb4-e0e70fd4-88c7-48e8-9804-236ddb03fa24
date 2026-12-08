"""试拨请求的 Pydantic 模型。"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

# 分机行为：
# auto                 收到 INVITE 后短暂振铃即接听
# delay_answer         振铃 delay 秒后接听
# reject               振铃/等待 delay 秒后返回拒接终态
# ring                 只振铃，直到被 CANCEL（或总时限撤销）
# answer_after_cancel  收到 CANCEL 后再发出 200 OK（撤销后迟到接听）
ExtMode = Literal[
    "auto", "delay_answer", "reject", "ring",
    "answer_after_cancel", "race_answer",
]


class ExtBehavior(BaseModel):
    mode: ExtMode = "auto"
    # 动作延迟：接听/拒接前等待秒数；answer_after_cancel 时作为撤销后迟到延迟
    delay: float = Field(0.4, ge=0.0, le=60.0)
    # 拒接状态码
    reject_code: int = Field(486, ge=300, le=699)
    # answer_after_cancel 模式下，CANCEL 之后多久发 200
    late_delay: float = Field(0.8, ge=0.0, le=60.0)


class DialRequest(BaseModel):
    # 相对首拨的补拨时点（秒）：首路未接通时，最迟在此刻拨第二路
    second_dial_delay: float = Field(3.0, ge=0.0, le=120.0)
    # 总时限（秒）
    total_timeout: float = Field(12.0, ge=1.0, le=180.0)
    ext1: ExtBehavior = Field(default_factory=lambda: ExtBehavior(mode="ring", delay=0.0))
    ext2: ExtBehavior = Field(default_factory=lambda: ExtBehavior(mode="auto", delay=0.4))
