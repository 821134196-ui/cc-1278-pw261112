"""仿真器:把发送端、接收端、两条 FIFO 链路连成离散事件系统。"""
from __future__ import annotations

import hashlib
import random

from .metrics import RunResult
from .model import ACK_DELAY_MS, EventQueue, Link
from .receiver import Receiver
from .sender import Sender


def make_stream(n: int, seed: int) -> bytes:
    """确定性伪随机字节流(应用层要传输的内容)。"""
    out = bytearray()
    ctr = 0
    while len(out) < n:
        out += hashlib.sha256(b"lagsim-stream-%d-%d" % (seed, ctr)).digest()
        ctr += 1
    return bytes(out[:n])


class Sim:
    def __init__(self, cfg, policy: str):
        self.cfg = cfg
        self.policy = policy
        self.rng = random.Random(cfg.seed)
        self.eq = EventQueue()
        if cfg.jitter > 0:
            self.links = [self._jittered_link(i) for i in (0, 1)]
        else:
            self.links = [Link(i, cfg.delay_fn(i), cfg.rates[i]) for i in (0, 1)]
        self.stream = make_stream(cfg.total_len, cfg.seed)
        self.now = 0.0
        self.completed_at = None
        self.sender = Sender(self, self.stream, cfg)
        self.receiver = Receiver(self, cfg, policy)
        self.strict = True          # 地面真值校验:交付位置必须等于绝对偏移
        self.violations = []

    # ------------------------------------------------------- 实体间传递
    def _jittered_link(self, lid):
        """带随机抖动的链路(用于多种子压力测试;抖动由仿真种子驱动,可复现)。"""
        base = self.cfg.delay_fn(lid)
        rng = self.rng

        def delay_fn(now):
            return base(now) + rng.uniform(0.0, self.cfg.jitter)

        return Link(lid, delay_fn, self.cfg.rates[lid])

    def send_data(self, pdu, link, now):
        self.eq.push(link.arrival_time(now), self._rx_pdu, pdu)

    def send_control(self, msg, link, now):
        self.eq.push(link.arrival_time(now), self._rx_init, msg)

    def send_ack(self, ack, now):
        self.eq.push(now + ACK_DELAY_MS, self._tx_ack, ack)

    def send_path(self, msg, now):
        self.eq.push(now + ACK_DELAY_MS, self._tx_path, msg)

    def at(self, t, fn, *args):
        self.eq.push(t, fn, *args)

    def _rx_pdu(self, now, pdu):
        self.receiver.on_pdu(pdu, now)

    def _rx_init(self, now, msg):
        self.receiver.on_init(msg, now)

    def _tx_ack(self, now, ack):
        self.sender.on_ack(ack, now)

    def _tx_path(self, now, msg):
        if msg.up:
            self.sender.on_path_up(msg, now)
        else:
            self.sender.on_path_down(msg, now)

    # ------------------------------------------------------- 校验钩子
    def observe_delivery(self, pdu, delivered_before):
        """地面真值校验:接收端交付的每个 PDU,其真实绝对偏移必须恰好
        等于应用层当前游标 —— 即分类器把 PDU 映射到的位置不能错。"""
        if self.strict and pdu.off != delivered_before:
            self.violations.append(
                ("misdeliver", pdu.gen, pdu.off, delivered_before))

    def complete(self, now):
        if self.completed_at is None:
            self.completed_at = now

    # --------------------------------------------------------- 主循环
    def run(self) -> RunResult:
        self.sender.start(0.0)
        for t in self.cfg.restart_at:
            self.at(t, self.sender.restart)
        while self.eq:
            t, fn, args = self.eq.pop()
            if t > self.cfg.t_max:
                break
            self.now = t
            fn(t, *args)
            if self.completed_at is not None and self.sender.done:
                break
        return self._result()

    def _result(self) -> RunResult:
        ok = bytes(self.receiver.app) == self.stream
        return RunResult(
            policy=self.policy,
            seed=self.cfg.seed,
            completed=self.completed_at is not None,
            completion_ms=self.completed_at if self.completed_at is not None else float("inf"),
            sha_ok=ok and not self.violations,
            total_len=self.cfg.total_len,
            tx=self.sender.m,
            rx=self.receiver.m,
            violations=list(self.violations),
        )
