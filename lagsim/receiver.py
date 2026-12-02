"""接收端(下游新端):在"有限宽度序号 + 序号回绕 + 重启重选 ISN"的条件下,
把每个到达 PDU 分类为三类之一并分别处理:

  1. 前次连接残留  —— 上一代(重启前)发出、积压在链路里迟到的 PDU;
  2. 合法乱序      —— 本代窗口内、因两路时延差异而提前到达的 PDU;
  3. 当前重发      —— 本代已交付/已缓存字节的重复副本(超时重传、
                      检查点回退重发等)。

分类不依赖数据 PDU 里的任何代次字段(旧端没有该字段),依据是两条协议不变式:

  a. 每条链路 FIFO,且重启后 INIT 在每条链路上各发一份、排在所有新代
     数据之前 → 链路 l 上 INIT_l 之前到达的数据必然属于上一代,之后必然
     属于新一代。代次归属因此无歧义。
  b. 发送窗口 WND <= 2^(W-1) → 同一代内,序号相对交付游标的有符号距离
     唯一确定代内序号 k,进而唯一确定绝对偏移 off = base_off + k*PS。

  此外还有一种更隐蔽的情形:本代 PDU 的原始副本在积压链路里滞留超过
  "半个序号空间"的进度(发送端早已超时重传、交付游标已越过它一圈以上),
  迟到时其序号会"别名"进未来窗口。序号本身无法区分它与合法乱序,
  因此接收端维护一份去重日志(最近 L 个已交付块的 绝对偏移→载荷哈希):
  若某个别名偏移已交付且载荷哈希一致,即为幽灵副本(归入"当前重发"类)。
  这等价于 TCP 用 MSL/PAWS 限界报文寿命的工程做法:L 即本模拟器对
  可容忍积压时长的显式预算,其内存开销计入策略对比。

两种处理策略:
  drop —— 直接丢弃积压路径:残留一律丢弃,并向发送端发 PATH_DOWN 摘除
          该路径一段时间,积压字节全部靠健康路径重传补齐。实现简单、
          缓存占用小,代价是重传流量与路径利用率损失。
  gen  —— 保留分代重组:冻结上一代上下文(映射关系),迟到的残留 PDU
          若仍是应用层尚未收到的字节,则按绝对偏移抢救进新代重组缓存;
          代切换时旧代缓存中有用的乱序块也一并迁移。节省重传流量,
          代价是多维护一份代上下文与更复杂的分类逻辑。
"""
from __future__ import annotations

import hashlib
from collections import deque

from .metrics import ReceiverMetrics
from .model import AckMsg, PathMsg


def _hash8(payload: bytes) -> bytes:
    return hashlib.sha256(payload).digest()[:8]


class GenContext:
    """一代连接的接收状态:序号映射 + 重组缓存。"""

    __slots__ = ("gen", "isn", "base_off", "k_delivered", "buf", "buf_bytes")

    def __init__(self, gen, isn, base_off, k_delivered=0):
        self.gen = gen
        self.isn = isn
        self.base_off = base_off
        self.k_delivered = k_delivered  # 已连续交付到第 k 个 PDU(代内)
        self.buf = {}                   # k -> DataPdu(乱序缓存)
        self.buf_bytes = 0


class Receiver:
    def __init__(self, sim, cfg, policy):
        assert policy in ("drop", "gen")
        self.sim = sim
        self.cfg = cfg
        self.policy = policy
        self.m = ReceiverMetrics()
        self.cur = None               # 当前代上下文
        self.prev = None              # 上一代上下文(仅 gen 策略保留)
        self.link_gen = {0: 0, 1: 0}  # 每条链路最近见到的 INIT 代次
        self.delivered = 0            # 应用层已交付的绝对偏移
        self.app = bytearray()        # 应用层读到的字节流
        self._log = {}                # 去重日志:绝对偏移 -> 载荷哈希(最近 L 块)
        self._log_q = deque()
        self._buf_t = 0.0
        self._buf_v = 0
        self._gap_since = None
        self._last_link = 0
        self._quar_sent = {0: False, 1: False}

    # -------------------------------------------------------------- 控制面
    def on_init(self, msg, now):
        self.link_gen[msg.link] = max(self.link_gen[msg.link], msg.gen)
        if self.cur is None:
            self.cur = GenContext(msg.gen, msg.isn, msg.base_off)
        elif msg.gen > self.cur.gen:
            old = self.cur
            self.cur = GenContext(msg.gen, msg.isn, msg.base_off)
            # 新代从持久检查点继续;应用层已交付的部分直接跳过
            self.cur.k_delivered = max(0, (self.delivered - msg.base_off) // self.cfg.ps)
            self._quar_sent = {0: False, 1: False}
            if self.policy == "gen":
                self.prev = old          # 冻结旧代,供分代重组
                self._migrate(old, now)
            else:
                self.m.discarded += len(old.buf)  # DROP:旧代缓存直接丢弃
                self.prev = None
        else:
            self.m.stale_init += 1       # 同一代在另一条链路上的 INIT 副本
        self._send_ack(now)

    def _migrate(self, old, now):
        """分代重组:旧代缓存中仍然需要的字节,按绝对偏移并入新代缓存。"""
        for k, pdu in sorted(old.buf.items()):
            off = old.base_off + k * self.cfg.ps
            if off < self.delivered:
                continue
            kc = (off - self.cur.base_off) // self.cfg.ps
            if (kc >= self.cur.k_delivered and kc not in self.cur.buf
                    and self.cur.buf_bytes + len(pdu.payload) <= self.cfg.buf_cap):
                self.cur.buf[kc] = pdu
                self.cur.buf_bytes += len(pdu.payload)
                self.m.migrated += 1
        self._buf_changed(now)

    # -------------------------------------------------------------- 数据面
    def on_pdu(self, pdu, now):
        if self.cur is None:
            self.m.violation += 1
            return
        self._last_link = pdu.link
        if self.link_gen[pdu.link] < self.cur.gen:
            self._on_old_pdu(pdu, now)   # INIT 尚未经过此链路 → 上一代残留
            return
        c = self.cur
        delta = self.cfg.space.dist(pdu.seq, self._expected_seq(c))
        if delta >= 0 and self._quar_sent[pdu.link]:
            # 被摘路径上收到了本代窗口内的新鲜 PDU(探测成功)→ 路径已恢复
            self._quar_sent[pdu.link] = False
            self.sim.send_path(PathMsg(pdu.link, True), now)
        if delta < 0:
            self.m.duplicate += 1        # 当前重发 / 检查点回退重发
        elif delta == 0:
            self._deliver(pdu, c, now)
        else:
            k = c.k_delivered + delta
            if k in c.buf:
                self.m.duplicate += 1
            elif self._is_ghost(c, k, pdu.payload):
                self.m.ghost += 1        # 迟到超半帧的幽灵副本(别名进未来窗口)
            elif c.buf_bytes + len(pdu.payload) > self.cfg.buf_cap:
                self.m.overflow += 1     # 接收缓存上限 → 丢弃,等重传
            else:
                c.buf[k] = pdu
                c.buf_bytes += len(pdu.payload)
                self.m.reorder += 1      # 合法乱序 → 缓存
                self._buf_changed(now)
        self._send_ack(now)
        self._watch_gap(now)

    def _on_old_pdu(self, pdu, now):
        """上一代(或更早)的残留 PDU。"""
        p = self.prev
        # 只能精确定位"紧邻的上一代":该链路上最近见过的 INIT 必须正好是
        # 上一代的;更早的代无法安全映射绝对偏移,一律按残留丢弃。
        if p is None or self.link_gen[pdu.link] != p.gen:
            self.m.residue += 1
            self._maybe_quarantine(pdu.link, now)
            return
        delta = self.cfg.space.dist(pdu.seq, self._expected_seq(p))
        k = p.k_delivered + delta
        off = p.base_off + k * self.cfg.ps
        if off < self.delivered:
            self.m.residue += 1            # 前次连接残留(字节已交付,冗余)
            self._maybe_quarantine(pdu.link, now)
            return
        if self._is_ghost(p, k, pdu.payload):
            self.m.ghost += 1              # 更旧内容的别名,并非真缺口
            return
        if self.policy == "gen":
            kc = (off - self.cur.base_off) // self.cfg.ps
            if kc in self.cur.buf:
                self.m.duplicate += 1
            elif self.cur.buf_bytes + len(pdu.payload) > self.cfg.buf_cap:
                self.m.overflow += 1
            elif kc == self.cur.k_delivered:
                self.m.salvaged += 1       # 抢救:正是应用层等待的字节
                self._deliver(pdu, self.cur, now)
            else:
                self.cur.buf[kc] = pdu     # 抢救:缓存起来等缺口补齐
                self.cur.buf_bytes += len(pdu.payload)
                self.m.salvaged += 1
                self._buf_changed(now)
        else:
            self.m.residue += 1            # DROP:积压路径的输出直接丢弃
            self._maybe_quarantine(pdu.link, now)
        self._send_ack(now)

    def _deliver(self, pdu, c, now):
        """交付队首 PDU 并排空连续缓存;应用层字节流严格按绝对偏移增长。"""
        self.sim.observe_delivery(pdu, self.delivered)  # 地面真值校验钩子
        self._log_append(pdu.off, pdu.payload)
        self.app += pdu.payload
        self.delivered += len(pdu.payload)
        c.k_delivered += 1
        self.m.in_order += 1
        while c.k_delivered in c.buf:
            p2 = c.buf.pop(c.k_delivered)
            c.buf_bytes -= len(p2.payload)
            self.sim.observe_delivery(p2, self.delivered)
            self._log_append(p2.off, p2.payload)
            self.app += p2.payload
            self.delivered += len(p2.payload)
            c.k_delivered += 1
        self._buf_changed(now)
        self._gap_since = None
        if self.delivered >= self.cfg.total_len:
            self.sim.complete(now)

    # ------------------------------------------------------- 幽灵副本甄别
    def _log_append(self, off, payload):
        self._log[off] = _hash8(payload)
        self._log_q.append(off)
        while len(self._log_q) > self.cfg.dedup_log:
            self._log.pop(self._log_q.popleft(), None)

    def _is_ghost(self, ctx, k, payload):
        """k_cand 可能只是回绕别名:真实 k 还可能是 k - 2^W·m(m>=1)。
        逐个检查别名绝对偏移:若某别名已交付且载荷哈希一致,
        说明这是滞留超过半个序号空间的迟到副本(幽灵)。"""
        step = self.cfg.space.mod * self.cfg.ps
        span = self.cfg.dedup_log * self.cfg.ps
        off = ctx.base_off + k * self.cfg.ps - step
        h = None
        while off >= 0 and self.delivered - off <= span:
            if off in self._log:
                if h is None:
                    h = _hash8(payload)
                if self._log[off] == h:
                    return True
            off -= step
        return False

    # ----------------------------------------------------------- DROP 策略
    def _maybe_quarantine(self, link, now):
        """DROP:发现积压路径(收到残留/缺口长期不愈合)时摘除该路径。"""
        if self.policy != "drop" or self._quar_sent[link]:
            return
        if self._quar_sent[1 - link]:
            return  # 不摘除最后一条健康路径
        self._quar_sent[link] = True
        self.m.path_downs += 1
        self.sim.send_path(PathMsg(link, False), now)
        self.sim.at(now + self.cfg.quar_cooldown, self._reset_quar, link)

    def _reset_quar(self, now, link):
        self._quar_sent[link] = False

    def _watch_gap(self, now):
        """DROP 在无重启场景下识别积压路径:缺口长期不愈合且缓存受压时,
        摘除"不在供货"的那条路径,迫使发送端从健康路径重传。"""
        if self.policy != "drop":
            return
        c = self.cur
        if not c.buf:
            self._gap_since = None
            return
        if self._gap_since is None:
            self._gap_since = now
        elif (now - self._gap_since > self.cfg.gap_timeout
              and c.buf_bytes > self.cfg.buf_cap // 4):
            self._maybe_quarantine(1 - self._last_link, now)
            self._gap_since = None

    # ---------------------------------------------------------------- 杂项
    def _expected_seq(self, ctx):
        return self.cfg.space.seq_at(ctx.isn, ctx.k_delivered)

    def _send_ack(self, now):
        c = self.cur
        sacks = tuple(sorted(c.base_off + k * self.cfg.ps for k in c.buf))
        self.sim.send_ack(AckMsg(c.gen, self.delivered, sacks), now)

    def _buf_changed(self, now):
        v = self.cur.buf_bytes if self.cur else 0
        self.m.buf_area += self._buf_v * (now - self._buf_t)
        self._buf_t, self._buf_v = now, v
        if v > self.m.buf_peak:
            self.m.buf_peak = v
