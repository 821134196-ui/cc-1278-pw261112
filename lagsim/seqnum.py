"""有限宽度序号空间。

旧端数据 PDU 只携带 W bit 序号,序号会回绕。接收端判断"前/后"
必须使用模 2^W 的有符号距离;前提是真实距离 < 2^(W-1),
协议用发送窗口 WND <= 2^(W-1) 来保证这一不变式。
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SeqSpace:
    bits: int

    @property
    def mod(self) -> int:
        return 1 << self.bits

    @property
    def half(self) -> int:
        return 1 << (self.bits - 1)

    def seq_at(self, isn: int, k: int) -> int:
        """代内第 k 个 PDU(k 单调递增)对应的线上序号。"""
        return (isn + k) & (self.mod - 1)

    def dist(self, a: int, b: int) -> int:
        """有符号距离 a - b,值域 [-half, half)。"""
        d = (a - b) & (self.mod - 1)
        return d - self.mod if d >= self.half else d
