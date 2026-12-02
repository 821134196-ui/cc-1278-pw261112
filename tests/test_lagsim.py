"""lagsim 测试:序号运算、分类器单元行为、端到端字节流一致性。"""
import unittest

from lagsim.model import DataPdu, InitMsg
from lagsim.scenarios import SCENARIOS, Config, run_scenario
from lagsim.seqnum import SeqSpace
from lagsim.sim import Sim


class TestSeqSpace(unittest.TestCase):
    def test_dist_no_wrap(self):
        sp = SeqSpace(8)
        self.assertEqual(sp.dist(10, 5), 5)
        self.assertEqual(sp.dist(5, 10), -5)
        self.assertEqual(sp.dist(0, 0), 0)

    def test_dist_wrap(self):
        sp = SeqSpace(8)
        self.assertEqual(sp.dist(3, 250), 9)    # 回绕后 3 在 250 之后 9 步
        self.assertEqual(sp.dist(250, 3), -9)
        self.assertEqual(sp.dist(0, 255), 1)

    def test_seq_at_wraps(self):
        sp = SeqSpace(8)
        self.assertEqual(sp.seq_at(250, 10), 4)  # 250+10 mod 256


class TestClassifier(unittest.TestCase):
    """手工构造 PDU 序列,直接驱动接收端,核对三类报文的归类。"""

    def setUp(self):
        self.cfg = Config(total_len=128 * 20, congestion=(), restart_at=())
        self.sim = Sim(self.cfg, "gen")
        self.rx = self.sim.receiver

    def _init(self, gen, isn, base_off, link):
        self.rx.on_init(InitMsg(gen, isn, base_off, link), 0.0)

    def _pdu(self, gen, seq, off, link=0, payload=b"x" * 128):
        return DataPdu(gen, seq, off, payload, link, 0.0)

    def test_in_order_reorder_duplicate(self):
        self._init(1, 0, 0, link=0)
        self.rx.on_pdu(self._pdu(1, 0, 0), 1.0)          # 按序
        self.rx.on_pdu(self._pdu(1, 2, 256), 1.0)        # 乱序 → 缓存
        self.rx.on_pdu(self._pdu(1, 2, 256), 1.0)        # 重复 → 重发类
        self.rx.on_pdu(self._pdu(1, 1, 128), 1.0)        # 补缺口,连带排空
        self.assertEqual((self.rx.m.in_order, self.rx.m.reorder, self.rx.m.duplicate),
                         (2, 1, 1))
        self.assertEqual(self.rx.delivered, 384)

    def test_residue_vs_salvage_across_restart(self):
        # 第 1 代:isn=0,交付到 k=4
        self._init(1, 0, 0, link=0)
        self._init(1, 0, 0, link=1)
        for k in range(4):
            self.rx.on_pdu(self._pdu(1, k, k * 128), 1.0)
        self.assertEqual(self.rx.delivered, 512)
        # 发送端重启:第 2 代 isn=200,从检查点 512 继续
        self._init(2, 200, 512, link=0)
        # 链路 1 上 INIT-2 尚未到达 → 迟到的旧代 PDU 是"前次连接残留"
        self.rx.on_pdu(self._pdu(1, 2, 256, link=1), 2.0)   # 已交付 → 残留丢弃
        self.assertEqual(self.rx.m.residue, 1)
        # 旧代 k=4(off=512)正是应用层等待的字节 → 分代重组抢救
        self.rx.on_pdu(self._pdu(1, 4, 512, link=1), 2.0)
        self.assertEqual(self.rx.m.salvaged, 1)
        self.assertEqual(self.rx.delivered, 640)
        # 链路 1 的 INIT-2 到达后,该链路进入新代
        self._init(2, 200, 512, link=1)
        self.rx.on_pdu(self._pdu(2, 201, 640, link=1), 3.0)
        self.assertEqual(self.rx.delivered, 768)

    def test_drop_policy_does_not_salvage(self):
        sim = Sim(self.cfg, "drop")
        rx = sim.receiver
        rx.on_init(InitMsg(1, 0, 0, 0), 0.0)
        rx.on_init(InitMsg(1, 0, 0, 1), 0.0)
        for k in range(4):
            rx.on_pdu(DataPdu(1, k, k * 128, b"x" * 128, 0, 0.0), 1.0)
        rx.on_init(InitMsg(2, 200, 512, 0), 2.0)
        rx.on_pdu(DataPdu(1, 4, 512, b"x" * 128, 1, 0.0), 3.0)  # 有用也被丢弃
        self.assertEqual(rx.m.salvaged, 0)
        self.assertEqual(rx.m.residue, 1)
        self.assertEqual(rx.m.path_downs, 1)   # DROP 摘除积压路径
        self.assertEqual(rx.delivered, 512)

    def test_buffer_cap_overflow(self):
        cfg = Config(total_len=128 * 40, buf_cap=128 * 3)  # 只容 3 个乱序块
        sim = Sim(cfg, "gen")
        rx = sim.receiver
        rx.on_init(InitMsg(1, 0, 0, 0), 0.0)
        rx.on_pdu(DataPdu(1, 0, 0, b"x" * 128, 0, 0.0), 1.0)
        for k in (2, 3, 4):
            rx.on_pdu(DataPdu(1, k, k * 128, b"x" * 128, 0, 0.0), 1.0)
        self.assertEqual(rx.m.reorder, 3)
        rx.on_pdu(DataPdu(1, 5, 5 * 128, b"x" * 128, 0, 0.0), 1.0)  # 超上限
        self.assertEqual(rx.m.overflow, 1)


class TestEndToEnd(unittest.TestCase):
    def test_all_scenarios_stream_identical(self):
        for name in SCENARIOS:
            for policy in ("drop", "gen"):
                with self.subTest(scenario=name, policy=policy):
                    r = run_scenario(name, policy, seed=1)
                    self.assertTrue(r.completed, "未完成")
                    self.assertTrue(r.sha_ok, f"字节流不一致 {r.violations[:3]}")
                    self.assertEqual(r.rx.violation, 0)

    def test_gen_salvages_backlog_after_restart(self):
        r = run_scenario("restart-backlog", "gen", seed=1)
        self.assertGreater(r.rx.salvaged + r.rx.migrated, 0)

    def test_drop_quarantines_backlogged_path(self):
        r = run_scenario("restart-backlog", "drop", seed=1)
        self.assertGreater(r.rx.path_downs, 0)

    def test_gen_not_worse_wire_overhead(self):
        # 短积压:残留在重传完成前涌出,分代重组抢救成功 → 线路开销更低
        rg = run_scenario("restart-backlog", "gen", seed=1)
        rd = run_scenario("restart-backlog", "drop", seed=1)
        self.assertLessEqual(rg.tx.wire_bytes, rd.tx.wire_bytes)

    def test_drop_not_worse_wire_overhead_long_backlog(self):
        # 长积压:涌出即冗余,抢救无收益;直接摘除积压路径反而
        # 避免继续往死路径里灌新包 → 线路开销更低
        rg = run_scenario("restart-backlog-long", "gen", seed=1)
        rd = run_scenario("restart-backlog-long", "drop", seed=1)
        self.assertLessEqual(rd.tx.wire_bytes, rg.tx.wire_bytes)

    def test_multiple_seeds(self):
        for seed in (1, 2, 3):
            for policy in ("drop", "gen"):
                with self.subTest(seed=seed, policy=policy):
                    r = run_scenario("restart-backlog", policy, seed=seed)
                    self.assertTrue(r.completed and r.sha_ok)

    def test_torture_jittered_seeds(self):
        # 时延抖动 + 多种子 × 全场景 × 两策略:字节流必须始终一致
        for seed in range(1, 6):
            for name in SCENARIOS:
                for policy in ("drop", "gen"):
                    with self.subTest(seed=seed, scenario=name, policy=policy):
                        r = run_scenario(name, policy, seed=seed, jitter=0.8)
                        self.assertTrue(r.completed and r.sha_ok,
                                        f"violations={r.violations[:2]}")

    def test_odd_stream_length(self):
        # 流长不是 PDU 整数倍:最后一个 PDU 是短包
        r = run_scenario("restart-backlog", "gen", seed=1, total_len=100_003)
        self.assertTrue(r.completed and r.sha_ok)


if __name__ == "__main__":
    unittest.main()
