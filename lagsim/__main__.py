"""命令行入口:python -m lagsim [--scenario S] [--policy P] [--seed N] [--json PATH]

默认跑全部场景 × 两种策略的对比矩阵,打印开销对比表并校验
应用层字节流一致性。
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict

from .scenarios import SCENARIOS, run_scenario

COLS = [
    ("场景", "scenario", "{:<15}"),
    ("策略", "policy", "{:<5}"),
    ("完成ms", "completion_ms", "{:>9.1f}"),
    ("线路KB", "wire_kb", "{:>8.1f}"),
    ("开销比", "wire_overhead", "{:>7.3f}"),
    ("重传", "tx_ret", "{:>5d}"),
    ("按序", "rx_in", "{:>5d}"),
    ("乱序", "rx_reo", "{:>5d}"),
    ("重发", "rx_dup", "{:>5d}"),
    ("幽灵", "rx_gho", "{:>5d}"),
    ("残留", "rx_res", "{:>5d}"),
    ("抢救", "rx_sal", "{:>5d}"),
    ("迁移", "rx_mig", "{:>5d}"),
    ("溢出", "rx_ovf", "{:>5d}"),
    ("摘路", "rx_pdn", "{:>5d}"),
    ("缓存峰值KB", "buf_peak_kb", "{:>10.1f}"),
    ("校验", "ok", "{:>4}"),
]


def _row(r):
    return {
        "scenario": r.scenario, "policy": r.policy,
        "completion_ms": r.completion_ms,
        "wire_kb": r.tx.wire_bytes / 1024, "wire_overhead": r.wire_overhead,
        "tx_ret": r.tx.pdus_retx,
        "rx_in": r.rx.in_order, "rx_reo": r.rx.reorder, "rx_dup": r.rx.duplicate,
        "rx_gho": r.rx.ghost,
        "rx_res": r.rx.residue, "rx_sal": r.rx.salvaged, "rx_mig": r.rx.migrated,
        "rx_ovf": r.rx.overflow, "rx_pdn": r.rx.path_downs,
        "buf_peak_kb": r.rx.buf_peak / 1024,
        "ok": "✓" if r.sha_ok else "✗",
    }


def _str_fmt(fmt):
    """从数值格式(如 '{:>9.1f}')提取对齐与宽度,得到表头用的字符串格式。"""
    m = re.match(r"\{:([<>]?)(\d*)", fmt)
    align, width = m.group(1) or ">", m.group(2)
    return "{:" + align + width + "}"


def print_table(results):
    header = " ".join(_str_fmt(fmt).format(name) for name, _, fmt in COLS)
    print(header)
    print("-" * len(header))
    for r in results:
        row = _row(r)
        print(" ".join(fmt.format(row[key]) for _, key, fmt in COLS))


def main(argv=None):
    ap = argparse.ArgumentParser(prog="lagsim", description="虚拟链路聚合协议模拟器")
    ap.add_argument("--scenario", choices=sorted(SCENARIOS) + ["all"], default="all")
    ap.add_argument("--policy", choices=["drop", "gen", "both"], default="both")
    ap.add_argument("--seed", type=int, default=None, help="覆盖场景默认种子")
    ap.add_argument("--json", metavar="PATH", help="把原始结果写成 JSON")
    args = ap.parse_args(argv)

    scenarios = sorted(SCENARIOS) if args.scenario == "all" else [args.scenario]
    policies = ["drop", "gen"] if args.policy == "both" else [args.policy]

    results = []
    for name in scenarios:
        for policy in policies:
            results.append(run_scenario(name, policy, seed=args.seed))

    print_table(results)

    bad = [r for r in results if not (r.completed and r.sha_ok)]
    print()
    if bad:
        for r in bad:
            print(f"✗ {r.scenario}/{r.policy}: 字节流不一致或未完成 "
                  f"(completed={r.completed}, violations={r.violations[:3]})")
        return 1
    print(f"✓ 全部 {len(results)} 组运行:应用层字节流与源流完全一致")

    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump([asdict(r) for r in results], f, ensure_ascii=False, indent=1)
        print(f"原始结果已写入 {args.json}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
