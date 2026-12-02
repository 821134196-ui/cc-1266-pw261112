#!/usr/bin/env python3
"""RPC 并发协调器 —— 命令行入口。

用法
----
    python3 run.py list                      # 列出内置场景
    python3 run.py run --scenario fanout_basic [--strategy reserved|sliced] \
                       [--out artifacts/trace.json]
    python3 run.py replay --trace artifacts/traces/trace_fanout_basic_reserved.json
    python3 run.py deadlocks [--outdir artifacts]
    python3 run.py compare [--outdir artifacts]
    python3 run.py all [--outdir artifacts]  # 死锁枚举确认 + 策略对比 + 轨迹落盘
    python3 run.py fuzz [--seeds 100]         # 随机场景守恒/回放性质测试
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

# 保证跨进程哈希顺序等行为一致（dict 仍按插入序；这是额外保险）
if os.environ.get("PYTHONHASHSEED") != "0":
    os.environ["PYTHONHASHSEED"] = "0"
    os.execv(sys.executable, [sys.executable, os.path.abspath(__file__), *sys.argv[1:]])

sys.path.insert(0, str(Path(__file__).resolve().parent))

from coordinator.scenarios import (  # noqa: E402
    all_functional_scenarios,
    generate_random_scenario,
)
from coordinator.engine import run_scenario  # noqa: E402
from coordinator.replay import verify_trace, determinism_check  # noqa: E402
from coordinator.compare import (  # noqa: E402
    run_one,
    run_matrix,
    matrix_markdown,
    run_deadlock_analysis,
    write_all_artifacts,
    compute_metrics,
)
from coordinator.model import Trace  # noqa: E402


SCENARIO_BY_NAME = {s.name: s for s in all_functional_scenarios()}


def _print_json(obj: object) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True, default=str))


def cmd_list(_args: argparse.Namespace) -> int:
    for s in all_functional_scenarios():
        print(f"{s.name:32s} strategy={s.strategy:9s} capacity={s.capacity} "
              f"requests={len(s.requests)} desc={s.description}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    if args.scenario not in SCENARIO_BY_NAME:
        print(f"未知场景 {args.scenario!r}。可用: {sorted(SCENARIO_BY_NAME)}", file=sys.stderr)
        return 2
    sc = SCENARIO_BY_NAME[args.scenario]
    result = run_one(sc, strategy=args.strategy, verify=True)
    trace: Trace = result["trace"]
    print(f"场景 {sc.name} / {trace.strategy}: status={trace.status} "
          f"stop_t={trace.stop_time} hash={trace.hash()}")
    print(f"指标: {json.dumps(result['metrics'], ensure_ascii=False, sort_keys=True)}")
    print(f"回放守恒校验: {'OK' if result['replay_ok'] else 'FAIL'}")
    if not result["replay_ok"]:
        for err in result["replay_errors"][:10]:
            print("  -", err, file=sys.stderr)
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        trace.save(str(out))
        print(f"轨迹已写入 {out}")
    return 0 if result["replay_ok"] and not trace.invariants_violations else 1


def cmd_replay(args: argparse.Namespace) -> int:
    report = verify_trace(Trace.load(args.trace))
    _print_json(report)
    if report["ok"]:
        lc = report["loan_check"]
        if lc["outstanding"]:
            loan_msg = (
                f"{lc['fully_repaid']} 笔已退出尝试贷款全额结清；"
                f"{len(lc['outstanding'])} 笔贷款在轨迹截断时仍合法持有"
                f"（僵局/超时未退出，计入 outstanding）"
            )
        else:
            loan_msg = f"{lc['fully_repaid']} 笔贷款全部借还相等"
        print(f"\n✅ 回放证明通过：{report['events']} 个事件、"
              f"{report['transfers']} 笔转移后总额恒为 {report['capacity']}；"
              f"{loan_msg}。")
        return 0
    print("\n❌ 回放校验失败", file=sys.stderr)
    return 1


def cmd_deadlocks(args: argparse.Namespace) -> int:
    report = run_deadlock_analysis(outdir=args.outdir)
    print(f"静态枚举到循环服务顺序 {len(report['cyclic_orders'])} 个、"
          f"超深链顺序 {len(report['chain_orders'])} 条（预算 {report['budget']}）")
    for cyc in report["cyclic_orders"]:
        confs = [c for c in report["confirmations"]
                 if c["kind"] == "cycle" and c["order"] == cyc["order"]]
        tags = []
        for c in confs:
            tags.append(f"{c['strategy']}:{'CONFIRMED' if c['confirmed_deadlock'] else c['status']}")
        print(f"  环 {'→'.join(cyc['order'])}→{cyc['order'][0]}  "
              f"栈成本={cyc['cycle_stack_cost']} 见证预算={cyc['witness_budget']}  "
              f"[{' '.join(tags)}]")
    print(f"\n线性链确认 {report['chain_confirmed_count']} 条（前 "
          f"{sum(1 for c in report['confirmations'] if c['kind']=='chain')} 条见证）")
    if args.outdir:
        print(f"完整报告: {Path(args.outdir) / 'deadlock_orders.json'}")
    return 0 if report["all_cycles_confirmed"] else 1


def cmd_compare(args: argparse.Namespace) -> int:
    matrix = run_matrix()
    out = Path(args.outdir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "comparison.json").write_text(
        json.dumps(matrix, ensure_ascii=False, indent=2, sort_keys=True, default=str),
        encoding="utf-8")
    md = matrix_markdown(matrix)
    (out / "comparison.md").write_text(md, encoding="utf-8")
    print(md)
    bad = [r for r in matrix["rows"] if not r["replay_ok"]
           or r["metrics"]["invariant_violations"]]
    det_bad = [d for d in matrix["determinism"] if not d["identical"]]
    print(f"\n回放全部通过: {not bad}; 确定性一致: {not det_bad}")
    return 0 if not bad and not det_bad else 1


def cmd_all(args: argparse.Namespace) -> int:
    result = write_all_artifacts(args.outdir)
    _print_json(result["summary"])
    ok = (
        result["summary"]["all_replay_ok"]
        and result["summary"]["determinism_all_identical"]
        and result["summary"]["all_cycles_confirmed"]
        and result["summary"]["all_traces_replay_ok"]
    )
    print("\n产物目录:", Path(args.outdir).resolve())
    print("总体验证:", "✅ 全部通过" if ok else "❌ 存在失败项")
    return 0 if ok else 1


def cmd_fuzz(args: argparse.Namespace) -> int:
    failures = []
    checked = 0
    for seed in range(args.seeds):
        for strategy in ("reserved", "sliced"):
            sc = generate_random_scenario(seed, strategy=strategy)
            result = run_one(sc, strategy=None, verify=True)
            checked += 1
            if not result["replay_ok"] or result["metrics"]["invariant_violations"]:
                failures.append({
                    "seed": seed, "strategy": strategy,
                    "errors": result["replay_errors"][:5],
                    "violations": result["metrics"]["invariant_violations"],
                })
            det = determinism_check(sc, runs=2)
            if not det["identical"]:
                failures.append({"seed": seed, "strategy": strategy,
                                 "errors": ["nondeterministic rerun"]})
    print(f"随机场景检查完成: {checked} 次运行（{args.seeds} 种子 × 2 策略），"
          f"失败 {len(failures)}")
    if failures:
        _print_json(failures[:10])
        return 1
    print("✅ 全部场景守恒、回放通过且确定性重跑一致")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="多服务 RPC 并发协调器（确定性事件回放）")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list", help="列出内置场景").set_defaults(func=cmd_list)

    pr = sub.add_parser("run", help="运行单个场景")
    pr.add_argument("--scenario", required=True)
    pr.add_argument("--strategy", choices=["reserved", "sliced"], default=None)
    pr.add_argument("--out", default=None)
    pr.set_defaults(func=cmd_run)

    pr = sub.add_parser("replay", help="回放轨迹并验证额度守恒")
    pr.add_argument("--trace", required=True)
    pr.set_defaults(func=cmd_replay)

    pr = sub.add_parser("deadlocks", help="枚举并回放确认僵局服务顺序")
    pr.add_argument("--outdir", default="artifacts")
    pr.set_defaults(func=cmd_deadlocks)

    pr = sub.add_parser("compare", help="两种归还通道对比跑批")
    pr.add_argument("--outdir", default="artifacts")
    pr.set_defaults(func=cmd_compare)

    pr = sub.add_parser("all", help="生成全部产物并运行全部验证")
    pr.add_argument("--outdir", default="artifacts")
    pr.set_defaults(func=cmd_all)

    pr = sub.add_parser("fuzz", help="随机场景守恒性质测试")
    pr.add_argument("--seeds", type=int, default=100)
    pr.set_defaults(func=cmd_fuzz)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
