"""场景编排:链路延迟模型、拥塞窗口、端点重启时刻。

默认参数围绕"近回绕"调定:序号 8 bit(256 槽),PDU 128 B,
发送窗口 100(< 2^7,保证同一代内序号距离无歧义),
即序号每 32 KB 回绕一次;256 KB 的流要回绕 8 次。
"""
from __future__ import annotations

from dataclasses import dataclass, replace

from .seqnum import SeqSpace
from .sim import Sim


@dataclass
class Config:
    total_len: int = 256 * 1024   # 应用层字节流长度
    ps: int = 128                 # 每 PDU 载荷字节
    bits: int = 8                 # 序号宽度(旧端只支持有限宽度)
    wnd: int = 100                # 发送窗口(PDU 数),必须 <= 2^(bits-1)
    buf_cap: int = 16 * 1024      # 接收缓存上限(字节)
    rto: float = 100.0            # 重传超时 ms
    chk_bytes: int = 4 * 1024     # 发送端持久检查点间隔(字节)
    stall_thresh: int = 60        # 单链路未确认 PDU 超过此值则暂停向其发新包
    dedup_log: int = 4096         # 去重日志容量(已交付块数);须覆盖积压期间
                                  # 的最大进度,此处取 2× 流长,任意积压时长安全
    quar_cooldown: float = 300.0  # DROP 策略路径摘除冷却 ms
    gap_timeout: float = 40.0     # DROP 判定"缺口长期不愈合"的阈值 ms
    t_max: float = 30000.0        # 仿真时间上限 ms
    delays: tuple = (2.0, 2.0)    # 两路基础时延 ms
    rates: tuple = (4.0, 4.0)     # 两路服务速率 PDU/ms(带宽瓶颈,使路径利用率成为真实资源)
    jitter: float = 0.0           # 每报文时延抖动上限 ms(0=确定性;>0 时按种子随机)
    congestion: tuple = ()        # (link, t0, t1, delay_ms) 拥塞窗口
    restart_at: tuple = ()        # 端点重启时刻 ms
    seed: int = 1

    @property
    def space(self) -> SeqSpace:
        return SeqSpace(self.bits)

    def delay_fn(self, lid):
        base = self.delays[lid]
        wins = [(t0, t1, d) for (l, t0, t1, d) in self.congestion if l == lid]

        def fn(now):
            for t0, t1, d in wins:
                if t0 <= now < t1:
                    return d
            return base

        return fn


# 拥塞起点 9ms:此时首窗 PDU 已发出,序号恰在首个回绕边界(256)附近。
# 短积压:70ms 恢复、延迟尖峰 90ms → 积压在重传完成前涌出,残留仍可抢救;
# 长积压:260ms 恢复、尖峰 300ms → 涌出时健康路径早已重传完毕,残留全是冗余。
SCENARIOS = {
    # 基线:无拥塞无重启,两路对称
    "smooth": Config(),
    # 轻度乱序:两路时延不对称,无拥塞无重启
    "reorder": Config(delays=(2.0, 8.0)),
    # 近回绕时链路 1 长时间积压,无重启
    "backlog-wrap": Config(congestion=((1, 9.0, 260.0, 300.0),)),
    # 端点重启重选 ISN,无拥塞(检查点回退重发 + 代切换)
    "restart": Config(restart_at=(20.0,)),
    # 近回绕 + 短积压 + 积压期间重启:三类报文齐现,分代重组可抢救残留
    "restart-backlog": Config(congestion=((1, 9.0, 70.0, 90.0),),
                              restart_at=(20.0,)),
    # 同上但接收缓存上限收紧到 4 KB,考验缓存上限下的表现
    "tight-buffer": Config(congestion=((1, 9.0, 70.0, 90.0),),
                           restart_at=(20.0,), buf_cap=4 * 1024),
    # 近回绕 + 长积压 + 积压期间重启:涌出即冗余,直接丢弃积压路径更省
    "restart-backlog-long": Config(congestion=((1, 9.0, 260.0, 300.0),),
                                   restart_at=(20.0,)),
}


def run_scenario(name: str, policy: str, seed=None, **overrides):
    cfg = SCENARIOS[name]
    if seed is not None:
        cfg = replace(cfg, seed=seed)
    if overrides:
        cfg = replace(cfg, **overrides)
    sim = Sim(cfg, policy)
    res = sim.run()
    res.scenario = name
    return res
