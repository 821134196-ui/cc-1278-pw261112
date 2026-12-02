"""仿真基础构件:报文、FIFO 链路、事件堆。"""
from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass

HDR_BYTES = 8       # 数据 PDU 头(序号/长度/校验和),计入线路开销
ACK_DELAY_MS = 1.0  # 反向控制通路时延(理想化:不丢、不乱序)


@dataclass
class DataPdu:
    """旧端数据 PDU。线上字段只有 seq/len/payload/crc(旧格式,无代次标记);
    gen/off 是仿真的"地面真值",接收端逻辑不得使用,仅供校验与指标统计。"""

    gen: int
    seq: int
    off: int
    payload: bytes
    link: int
    sent_at: float
    retx: int = 0


@dataclass
class InitMsg:
    """控制面 INIT(类比 SYN):新一代的 ISN 与起始绝对偏移。

    重启后在每条链路上各发一份;利用链路 FIFO,接收端据此界定
    "此报文之后到达的数据必然属于新一代",从而无需数据 PDU 携带代次。
    """

    gen: int
    isn: int
    base_off: int
    link: int


@dataclass
class AckMsg:
    gen: int
    cum_off: int   # 累计确认到的绝对偏移(控制面不受序号宽度限制)
    sacks: tuple   # 已缓存乱序块的绝对偏移


@dataclass
class PathMsg:
    """接收端 → 发送端的路径控制(DROP 策略摘除积压路径)。"""

    link: int
    up: bool


class Link:
    """单向 FIFO 链路:保序、有限速率;延迟函数随时间变化,拥塞 = 延迟
    尖峰 → 长时间积压。到达时刻 = max(发送时刻+当前延迟, 上一个报文离链
    时刻+1/速率),因此拥塞期间到达的 PDU 在队列中串行积压,拥塞结束后
    按链路速率依次涌出(flush)。"""

    def __init__(self, lid, delay_fn, rate):
        self.id = lid
        self.delay_fn = delay_fn  # now_ms -> delay_ms
        self.rate = rate          # PDU/ms(链路服务速率)
        self.last_arr = 0.0

    def arrival_time(self, now: float) -> float:
        arr = max(now + self.delay_fn(now), self.last_arr + 1.0 / self.rate)
        self.last_arr = arr
        return arr


class EventQueue:
    def __init__(self):
        self._h = []
        self._c = itertools.count()

    def push(self, t, fn, *args):
        heapq.heappush(self._h, (t, next(self._c), fn, args))

    def pop(self):
        t, _, fn, args = heapq.heappop(self._h)
        return t, fn, args

    def __bool__(self):
        return bool(self._h)
