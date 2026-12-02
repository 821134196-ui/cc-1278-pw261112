"""指标统计与单次运行结果。"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class SenderMetrics:
    pdus_new: int = 0      # 首发 PDU 数
    pdus_retx: int = 0     # 重传 PDU 数
    wire_bytes: int = 0    # 前向线路总字节(含重传与 PDU 头)
    rto_fires: int = 0     # 超时重传触发次数
    restarts: int = 0      # 端点重启次数
    path_downs: int = 0    # 收到接收端 PATH_DOWN 次数


@dataclass
class ReceiverMetrics:
    in_order: int = 0     # 按序交付
    reorder: int = 0      # 合法乱序 → 进入重组缓存
    duplicate: int = 0    # 当前重发 / 检查点回退重发 → 丢弃
    ghost: int = 0        # 迟到超半帧的幽灵副本(经去重日志哈希甄别)→ 丢弃
    residue: int = 0      # 前次连接残留 → 丢弃
    salvaged: int = 0     # 分代重组:从积压残留中抢救的有用 PDU
    migrated: int = 0     # 代切换时迁移到新代缓存的旧代乱序块
    discarded: int = 0    # 代切换时丢弃的旧代缓存(DROP 策略)
    overflow: int = 0     # 接收缓存上限导致的丢弃
    violation: int = 0    # 协议不变式被破坏(正常应为 0)
    stale_init: int = 0   # 重复的 INIT(同一代在第二条链路上的副本等)
    path_downs: int = 0   # DROP 策略发起的路径摘除
    buf_peak: int = 0     # 重组缓存峰值(字节)
    buf_area: float = 0.0  # 缓存占用的字节·毫秒积分(算时间平均)


@dataclass
class RunResult:
    scenario: str = ""
    policy: str = ""
    seed: int = 0
    completed: bool = False        # 应用层是否读到了完整流
    completion_ms: float = float("inf")
    sha_ok: bool = False           # 应用层字节流与源流完全一致
    total_len: int = 0
    tx: SenderMetrics = field(default_factory=SenderMetrics)
    rx: ReceiverMetrics = field(default_factory=ReceiverMetrics)
    violations: list = field(default_factory=list)

    @property
    def wire_overhead(self) -> float:
        return self.tx.wire_bytes / self.total_len if self.total_len else 0.0
