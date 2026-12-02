"""发送端(旧端):有限宽度序号、两路条带化发送、超时重传、崩溃重启。

重启语义:易失状态(未确认表、RTT 估计、路径隔离状态)全部丢失;
持久检查点 durable_off(模拟定期落盘)保留,新一代从该处继续发送,
并重新随机选择起始序号 ISN —— 这正是下游必须区分"前次连接残留"
的根源:旧代在途 PDU 的序号可能与新代序号空间重叠。
"""
from __future__ import annotations

from .model import HDR_BYTES, DataPdu, InitMsg
from .metrics import SenderMetrics


class Sender:
    def __init__(self, sim, stream: bytes, cfg):
        self.sim = sim
        self.stream = stream
        self.cfg = cfg
        self.total = len(stream)
        self.m = SenderMetrics()
        self.durable_off = 0   # 持久检查点(重启后唯一幸存的协议状态)
        self.gen = 0
        self.done = False
        self._reset_volatile()

    def _reset_volatile(self):
        self.isn = 0
        self.base_off = 0
        self.next_k = 0                 # 本代已分配的 PDU 序号(代内单调)
        self.cum_acked_k = 0            # 本代累计确认到的 k(发送窗口锚点)
        self.unacked = {}               # k -> [sent_at, link, retx]
        self.srtt = {0: None, 1: None}  # 每路平滑 RTT
        self.quar_until = {0: 0.0, 1: 0.0}
        self._rto_armed = False
        self._rr = 0

    # ---------------------------------------------------------------- 代管理
    def start(self, now):
        self._new_generation(now)

    def restart(self, now):
        """模拟端点崩溃重启:仅 durable_off 幸存,ISN 重新随机选择。"""
        self.m.restarts += 1
        self._reset_volatile()
        self._new_generation(now)

    def _new_generation(self, now):
        self.gen += 1
        self.isn = self.sim.rng.randrange(self.cfg.space.mod)
        self.base_off = self.durable_off
        # INIT 在每条链路各发一份,排在数据之前(FIFO),供下游划代
        for link in self.sim.links:
            self.sim.send_control(InitMsg(self.gen, self.isn, self.base_off, link.id), link, now)
        self._pump(now)

    # ------------------------------------------------------------------ 发送
    def _k_limit(self):
        """本代可发送的最大 PDU 数(受流总长约束)。"""
        return (self.total - self.base_off + self.cfg.ps - 1) // self.cfg.ps

    def _pump(self, now):
        if self.done:
            return
        # 发送窗口锚定在"累计确认点"(类比 TCP 的 UNA+WND),而不是未确认
        # 计数:SACK 只能把 PDU 移出重传集合,绝不能让 next_k 超出
        # cum_acked + WND —— 否则发送端领先接收游标可能超过半个序号空间,
        # 下游的有符号距离判别就会失效(恰差 2^(W-1) 时正负不可分)。
        while (self.next_k < self._k_limit()
               and self.next_k - self.cum_acked_k < self.cfg.wnd):
            self._send(self.next_k, self._pick_link_rr(now), now, retx=0)
            self.next_k += 1
        self._arm_rto(now)
        if self.next_k >= self._k_limit() and not self.unacked:
            self.done = True

    def _send(self, k, link, now, retx):
        off = self.base_off + k * self.cfg.ps
        payload = self.stream[off:off + self.cfg.ps]
        pdu = DataPdu(self.gen, self.cfg.space.seq_at(self.isn, k),
                      off, payload, link.id, now, retx)
        self.unacked[k] = [now, link.id, retx]
        self.sim.send_data(pdu, link, now)
        self.m.wire_bytes += len(payload) + HDR_BYTES
        if retx:
            self.m.pdus_retx += 1
        else:
            self.m.pdus_new += 1

    def _usable(self, now, exclude=None):
        links = [l for l in self.sim.links
                 if self.quar_until[l.id] <= now and l.id != exclude]
        if not links:  # 隔离只是建议;两路都被隔离时仍可用,避免死锁
            links = [l for l in self.sim.links if l.id != exclude]
        return links or list(self.sim.links)

    def _pick_link_rr(self, now):
        """新 PDU:在可用路径上轮转条带化;某路未确认数超过阈值
        (疑似积压停滞)时暂停向其条带化新包 —— 把单路积压量约束在
        有界范围内,这也是接收端去重日志容量能有界的工程前提。
        另外每 8 个新 PDU 取一个探测被摘除的路径,以便及时发现其恢复。"""
        if self._rr % 8 == 7:
            quar = [l for l in self.sim.links if self.quar_until[l.id] > now]
            if quar:
                self._rr += 1
                return quar[0]
        usable = self._usable(now)
        unstalled = [l for l in usable
                     if self._unacked_on(l.id) < self.cfg.stall_thresh]
        if unstalled:
            usable = unstalled
        self._rr += 1
        return usable[self._rr % len(usable)]

    def _unacked_on(self, lid):
        return sum(1 for _, l, _ in self.unacked.values() if l == lid)

    def _pick_link_retx(self, now, exclude):
        """重传:选平滑 RTT 最小的可用路径(未知视为最差)。"""
        usable = self._usable(now, exclude=exclude)
        return min(usable, key=lambda l: self.srtt[l.id]
                   if self.srtt[l.id] is not None else float("inf"))

    # ------------------------------------------------------- ACK / 路径控制
    def on_ack(self, ack, now):
        if ack.gen != self.gen or self.done:
            return  # 上一代留下的 ACK,忽略
        ps = self.cfg.ps
        cum_k = max(0, (ack.cum_off - self.base_off) // ps)
        sack_ks = {(o - self.base_off) // ps for o in ack.sacks if o >= self.base_off}
        for k in list(self.unacked):
            if k < cum_k or k in sack_ks:
                sent_at, lid, _ = self.unacked.pop(k)
                self._rtt_sample(lid, now - sent_at)
        self.cum_acked_k = max(self.cum_acked_k, cum_k)
        # 定期持久化检查点(模拟 fsync);重启后从这里继续
        if self.base_off + self.cum_acked_k * ps - self.durable_off >= self.cfg.chk_bytes:
            self.durable_off = self.base_off + self.cum_acked_k * ps
        self._pump(now)

    def on_path_down(self, msg, now):
        self.m.path_downs += 1
        self.quar_until[msg.link] = now + self.cfg.quar_cooldown
        # 冷却结束后唤醒一次,防止两路都被隔离时发送端沉睡
        self.sim.at(now + self.cfg.quar_cooldown, self._pump)

    def on_path_up(self, msg, now):
        """接收端报告路径已恢复(探测包在窗口内到达)→ 提前解除隔离。"""
        self.quar_until[msg.link] = 0.0
        self._pump(now)

    # ------------------------------------------------------------------ 重传
    def _arm_rto(self, now):
        if self.unacked and not self._rto_armed:
            self._rto_armed = True
            self.sim.at(now + self.cfg.rto, self._on_rto)

    def _on_rto(self, now):
        self._rto_armed = False
        if not self.unacked or self.done:
            return
        self.m.rto_fires += 1
        expired = sorted(k for k, (t, _, _) in self.unacked.items()
                         if now - t >= self.cfg.rto - 1e-9)
        for k in expired:
            _, old_link, retx = self.unacked[k]
            self._send(k, self._pick_link_retx(now, old_link), now, retx + 1)
        self._arm_rto(now)

    def _rtt_sample(self, lid, rtt):
        s = self.srtt[lid]
        self.srtt[lid] = rtt if s is None else 0.875 * s + 0.125 * rtt
