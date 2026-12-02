"""两种归还通道的对比跑批、指标采集与僵局顺序确认。

产物（写入 ``artifacts/``）
--------------------------
* ``comparison.json`` / ``comparison.md``：全部内置场景 × 两种策略的指标矩阵；
* ``deadlock_orders.json``：静态枚举的循环/超深服务顺序 + 最小见证回放确认；
* ``traces/*.json``：关键场景的完整事件轨迹（可 ``run.py replay`` 验证）。
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Callable

from .deadlock import enumerate_service_orders
from .model import Trace
from .replay import verify_trace, determinism_check
from .scenarios import (
    CATALOG_EDGES,
    CATALOG_BUDGET,
    CATALOG_MAX_CYCLE_LEN,
    CATALOG_MAX_PATH_LEN,
    all_functional_scenarios,
    chain_witness_scenario,
    cycle_witness_scenario,
)
from .engine import run_scenario


# ---------------------------------------------------------------------------
# 指标
# ---------------------------------------------------------------------------

def compute_metrics(trace: Trace) -> dict[str, Any]:
    evs = trace.events
    grants = [e for e in evs if e.get("kind") == "quota_granted"]
    wait_ticks = [int(e.get("wait_ticks", 0)) for e in grants]
    requested = [e for e in evs if e.get("kind") == "acquire_requested"]
    exited = [e for e in evs if e.get("kind") == "attempt_exited"]
    outcomes = [e for e in evs if e.get("kind") == "attempt_outcome"]
    transfers = [e for e in evs if e.get("kind") == "credit_transfer"]

    transit_peak = 0
    for e in evs:
        bal = e.get("bal") or {}
        transit = sum(int(v) for k, v in bal.items() if k.startswith("transit:"))
        transit_peak = max(transit_peak, transit)

    result_terminals = {
        rid: r.get("terminal") for rid, r in trace.request_results.items()
    }
    settled = sum(1 for r in trace.request_results.values() if r.get("status") == "settled")
    cancelled_requests = sum(
        1 for t in result_terminals.values() if t == "cancelled"
    )

    return {
        "status": trace.status,
        "stop_time": trace.stop_time,
        "events": len(evs),
        "transfers": len(transfers),
        "acquire_requests": len(requested),
        "quota_grants": len(grants),
        "attempt_exits": len(exited),
        "retries_started": sum(1 for e in evs if e.get("kind") == "retry_started"),
        "failed_outcomes": sum(1 for e in outcomes if e.get("outcome") == "failed"),
        "cancelled_exits": sum(1 for e in exited if e.get("outcome") == "cancelled"),
        "acquire_wait_sum": sum(wait_ticks),
        "acquire_wait_max": max(wait_ticks, default=0),
        "transit_peak": transit_peak,
        "deadlock_cycles": len(trace.deadlocks),
        "deadlock_observed": sum(1 for e in evs if e.get("kind") == "deadlock_cycle_observed"),
        "deadlock_breaks": sum(1 for e in evs if e.get("kind") == "deadlock_break"),
        "requests_total": len(trace.request_results),
        "requests_settled": settled,
        "requests_cancelled": cancelled_requests,
        "request_terminals": result_terminals,
        "invariant_violations": len(trace.invariants_violations),
        "trace_hash": trace.hash(),
    }


def run_one(scenario: Any, strategy: str | None = None, verify: bool = True) -> dict[str, Any]:
    sc = scenario.with_strategy(strategy) if strategy else scenario
    trace = run_scenario(sc)
    metrics = compute_metrics(trace)
    replay = verify_trace(trace) if verify else None
    return {
        "scenario": sc.name,
        "strategy": sc.strategy,
        "trace": trace,
        "metrics": metrics,
        "replay_ok": (replay or {}).get("ok"),
        "replay_errors": (replay or {}).get("errors", []),
        "replay_report": {
            "ok": (replay or {}).get("ok"),
            "conservation_ok": (replay or {}).get("conservation_ok"),
            "events": (replay or {}).get("events"),
            "transfers": (replay or {}).get("transfers"),
            "final_total": (replay or {}).get("final_total"),
            "snapshot_mismatches": (replay or {}).get("snapshot_mismatches"),
            "loans_checked": ((replay or {}).get("loan_check") or {}).get("checked_loans"),
            "loans_fully_repaid": ((replay or {}).get("loan_check") or {}).get("fully_repaid"),
            "loans_outstanding": len(((replay or {}).get("loan_check") or {}).get("outstanding", [])),
            "trace_hash": (replay or {}).get("trace_hash"),
        } if replay else None,
    }


def run_matrix(scenarios: list[Any] | None = None) -> dict[str, Any]:
    scenarios = scenarios if scenarios is not None else all_functional_scenarios()
    rows: list[dict[str, Any]] = []
    determinism: list[dict[str, Any]] = []
    for sc in scenarios:
        for strategy in ("reserved", "sliced"):
            row = run_one(sc, strategy)
            rows.append({k: v for k, v in row.items() if k != "trace"})
        determinism.append(determinism_check(sc, runs=2))
        if sc.strategy != "sliced":
            determinism.append(determinism_check(sc.with_strategy("sliced"), runs=2))
    return {"rows": rows, "determinism": determinism}


def matrix_markdown(matrix: dict[str, Any]) -> str:
    cols = [
        ("scenario", "场景"),
        ("strategy", "策略"),
        ("status", "结果"),
        ("stop_time", "结束时刻"),
        ("acquire_wait_sum", "取额等待合计"),
        ("acquire_wait_max", "单次最大等待"),
        ("retries_started", "重试次数"),
        ("cancelled_exits", "取消退出数"),
        ("transit_peak", "中转额度峰值"),
        ("deadlock_cycles", "宣告环数"),
        ("invariant_violations", "守恒违规"),
        ("replay_ok", "回放校验"),
    ]
    lines = [
        "# 归还通道对比矩阵（确定性回放）",
        "",
        "| " + " | ".join(label for _, label in cols) + " |",
        "|" + "---|" * len(cols),
    ]
    for row in matrix["rows"]:
        m = row["metrics"]
        vals = []
        for key, _ in cols:
            if key == "scenario":
                vals.append(row["scenario"])
            elif key == "strategy":
                vals.append({"reserved": "预留返回通道", "sliced": "分时归还"}[row["strategy"]])
            elif key == "replay_ok":
                vals.append("✅" if row["replay_ok"] else "❌")
            else:
                vals.append(str(m.get(key, row.get(key, ""))))
        lines.append("| " + " | ".join(vals) + " |")
    lines.append("")
    lines.append("## 确定性重跑比对")
    lines.append("")
    lines.append("| 场景 | 策略 | 两次 hash 一致 | hash |")
    lines.append("|---|---|---|---|")
    for d in matrix["determinism"]:
        lines.append(
            f"| {d['scenario']} | {d['strategy']} | "
            f"{'✅' if d['identical'] else '❌'} | {d['hashes'][0]} |"
        )
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 僵局服务顺序枚举 + 回放确认
# ---------------------------------------------------------------------------

def run_deadlock_analysis(
    outdir: str | Path | None = None,
    confirm_chain_limit: int = 8,
) -> dict[str, Any]:
    report = enumerate_service_orders(
        list(CATALOG_EDGES),
        budget=CATALOG_BUDGET,
        max_cycle_len=CATALOG_MAX_CYCLE_LEN,
        max_path_len=CATALOG_MAX_PATH_LEN,
    )

    confirmations: list[dict[str, Any]] = []
    # 1) 每个循环顺序：两种策略各跑最小见证，必须 DEADLOCKED 且等待图中
    #    存在与枚举顺序同构的环（允许旋转，允许闭合重入帧重复首服务）。
    for cyc in report["cyclic_orders"]:
        order = cyc["order"]
        for strategy in ("reserved", "sliced"):
            wit = cycle_witness_scenario(order, strategy=strategy)
            result = run_one(wit, verify=True)
            tr: Trace = result["trace"]
            ok_status = tr.status == "deadlocked"
            observed_cycles: list[list[str]] = []
            for dl in tr.deadlocks:
                observed_cycles.append(dl.get("services") or dl.get("order") or [])
                for cdesc in dl.get("all_cycles", []):
                    observed_cycles.append(cdesc.get("services", []))
            matched = realizes_cycle_order(order, observed_cycles)
            confirmations.append({
                "kind": "cycle",
                "order": order,
                "strategy": strategy,
                "status": tr.status,
                "confirmed_deadlock": bool(ok_status and matched and result["replay_ok"]),
                "cycle_services_seen": observed_cycles,
                "full_order_realized": matched,
                "stop_time": tr.stop_time,
                "replay_ok": result["replay_ok"],
                "trace_hash": result["metrics"]["trace_hash"],
            })

    # 2) 超深线性链：取排序后前 N 条，reserved 见证确认
    for ch in report["chain_orders"][:confirm_chain_limit]:
        order = ch["order"]
        budget = ch["required_budget"] - 1  # 让所有帧恰好... 实际阻塞在 blocked_frame
        # 见证预算取阻塞帧之前的累计成本（uniform cost 下 = blocked_frame）
        budget = ch["cumulative_cost"][ch["blocked_frame"] - 1] if ch["blocked_frame"] > 0 else 1
        wit = chain_witness_scenario(
            order, budget=budget, blocked_frame=ch["blocked_frame"]
        )
        result = run_one(wit, verify=True)
        tr = result["trace"]
        confirmations.append({
            "kind": "chain",
            "order": order,
            "strategy": "reserved",
            "status": tr.status,
            "blocked_frame": ch["blocked_frame"],
            "witness_budget": budget,
            "confirmed_deadlock": bool(
                tr.status == "deadlocked" and result["replay_ok"]
            ),
            "cycle_services_seen": [
                dl.get("services") or dl.get("order") for dl in tr.deadlocks
            ],
            "stop_time": tr.stop_time,
            "replay_ok": result["replay_ok"],
            "trace_hash": result["metrics"]["trace_hash"],
        })

    report["confirmations"] = confirmations
    report["all_cycles_confirmed"] = all(
        c["confirmed_deadlock"]
        for c in confirmations if c["kind"] == "cycle"
    )
    report["chain_confirmed_count"] = sum(
        1 for c in confirmations if c["kind"] == "chain" and c["confirmed_deadlock"]
    )

    if outdir is not None:
        out = Path(outdir)
        out.mkdir(parents=True, exist_ok=True)
        (out / "deadlock_orders.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
    return report


def _rotation_equal(a: list[str], b: list[str]) -> bool:
    """两个等长序列是否互为循环旋转。"""
    if len(a) != len(b) or not a:
        return False
    if a == b:
        return True
    n = len(a)
    return any(a == b[i:] + b[:i] for i in range(n))


def realizes_cycle_order(intended: list[str], observed: list[list[str]]) -> bool:
    """运行时等待图中的环是否实现了枚举的服务顺序。

    接受三种证据：
    1. 观测环与枚举顺序等长且互为旋转（同一服务环）；
    2. 观测环是展开见证的完整栈环 ``[s0,...,s{k-1},s0]``（长度 k+1，
       闭合重入帧与根服务同名但为不同尝试节点）；
    3. 观测到闭合边对应的尖端二元环 ``[s{k-1}, s0]``（最短 WFG 环，
       证明闭合调用与其直接持有父帧互相等待）。
    """
    closed = intended + [intended[0]]
    tip = [intended[-1], intended[0]] if len(intended) >= 2 else []
    for oc in observed:
        if not oc:
            continue
        if _rotation_equal(intended, oc):
            return True
        if _rotation_equal(closed, oc):
            return True
        if tip and _rotation_equal(tip, oc):
            return True
    return False


def write_all_artifacts(outdir: str | Path = "artifacts") -> dict[str, Any]:
    out = Path(outdir)
    traces_dir = out / "traces"
    traces_dir.mkdir(parents=True, exist_ok=True)

    matrix = run_matrix()
    (out / "comparison.json").write_text(
        json.dumps(matrix, ensure_ascii=False, indent=2, sort_keys=True, default=str),
        encoding="utf-8",
    )
    (out / "comparison.md").write_text(matrix_markdown(matrix), encoding="utf-8")

    # 保存关键轨迹并逐条回放
    trace_summaries = []
    for sc in all_functional_scenarios():
        for strategy in ("reserved", "sliced"):
            result = run_one(sc, strategy)
            tr: Trace = result["trace"]
            fname = f"trace_{sc.name}_{strategy}.json"
            tr.save(str(traces_dir / fname))
            trace_summaries.append({
                "file": f"traces/{fname}",
                "scenario": sc.name,
                "strategy": strategy,
                "status": tr.status,
                "replay_ok": result["replay_ok"],
                "hash": tr.hash(),
                "events": len(tr.events),
            })
    (out / "trace_index.json").write_text(
        json.dumps(trace_summaries, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )

    deadlock_report = run_deadlock_analysis(outdir=out)

    summary = {
        "matrix_rows": len(matrix["rows"]),
        "all_replay_ok": all(r["replay_ok"] for r in matrix["rows"]),
        "determinism_all_identical": all(d["identical"] for d in matrix["determinism"]),
        "cyclic_order_count": len(deadlock_report["cyclic_orders"]),
        "chain_order_count": len(deadlock_report["chain_orders"]),
        "all_cycles_confirmed": deadlock_report["all_cycles_confirmed"],
        "chain_confirmed_count": deadlock_report["chain_confirmed_count"],
        "trace_count": len(trace_summaries),
        "all_traces_replay_ok": all(t["replay_ok"] for t in trace_summaries),
    }
    (out / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return {"summary": summary, "matrix": matrix, "deadlock": deadlock_report,
            "trace_summaries": trace_summaries}
