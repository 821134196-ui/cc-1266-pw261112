"""确定性事件回放与额度守恒证明。

提供三层校验：

1. :func:`verify_trace` —— 仅凭轨迹中的 ``credit_transfer`` 事件重建账本，
   逐事件比对轨迹附带的非零桶快照，并校验总额 == capacity。
2. :func:`verify_loan_lifecycle` —— 逐笔贷款校验：每次 ``loan_granted``
   向 ``held:<aid>`` 转入 cost，且该 held 桶最终转出恰好 cost
   （reserved 一笔还款；sliced 为 held→transit 再 transit→lease 两笔）。
3. :func:`determinism_check` —— 同一场景在同一进程内运行两次，
   canonical hash 必须完全一致（确定性回放的前提）。

CLI: ``python3 run.py replay --trace artifacts/trace.json``
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .ledger import Ledger
from .model import Trace
from .engine import run_scenario


def canonical_hash(trace: Trace | dict[str, Any]) -> str:
    if isinstance(trace, Trace):
        return trace.hash()
    payload = json.dumps(trace, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    import hashlib

    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _normalize_snapshot(bal: dict[str, int] | None) -> dict[str, int]:
    return {k: int(v) for k, v in (bal or {}).items() if int(v) != 0}


def verify_trace(trace: Trace | dict[str, Any]) -> dict[str, Any]:
    """重放轨迹并返回结构化验证报告。"""
    data = trace.to_dict() if isinstance(trace, Trace) else trace
    capacity = int(data["capacity"])
    events = data.get("events", [])

    ledger = Ledger(capacity)
    errors: list[str] = []
    snapshot_mismatches: list[dict[str, Any]] = []
    transfer_count = 0

    for ev in events:
        kind = ev.get("kind")
        if kind == "credit_transfer":
            transfer_count += 1
            try:
                ledger.transfer(
                    time=int(ev["t"]),
                    src=ev["src"],
                    dst=ev["dst"],
                    amount=int(ev["amount"]),
                    reason=ev.get("reason", ""),
                    ref=ev.get("ref"),
                )
            except Exception as exc:  # ConservationError etc.
                errors.append(f"event rec={ev.get('rec')} transfer failed: {exc}")
        # 逐事件比对快照（转移事件的 bal 是转移后快照；其余事件状态不变）
        expected = _normalize_snapshot(ev.get("bal"))
        actual = ledger.snapshot()
        if expected != actual:
            snapshot_mismatches.append(
                {
                    "rec": ev.get("rec"),
                    "t": ev.get("t"),
                    "kind": kind,
                    "expected": expected,
                    "actual": actual,
                }
            )
            if len(snapshot_mismatches) <= 10:
                errors.append(
                    f"snapshot mismatch at rec={ev.get('rec')} kind={kind}: "
                    f"expected {expected} actual {actual}"
                )

    final_expected = _normalize_snapshot(data.get("final_balances"))
    final_actual = ledger.snapshot()
    if final_expected != final_actual:
        errors.append(
            f"final balances mismatch: expected {final_expected} actual {final_actual}"
        )

    conservation = ledger.check_conservation()
    errors.extend(conservation)

    loan_report = verify_loan_lifecycle(data)
    errors.extend(loan_report["errors"])

    # 正常完成的轨迹：所有请求已结算，全部额度必须回到共享池
    closure_errors: list[str] = []
    if data.get("status") == "completed":
        if ledger.snapshot() != {"pool": capacity}:
            closure_errors.append(
                f"completed trace but final balances {ledger.snapshot()} != "
                f"{{'pool': {capacity}}}"
            )
        errors.extend(closure_errors)

    return {
        "ok": not errors,
        "conservation_ok": not (conservation or snapshot_mismatches),
        "capacity": capacity,
        "events": len(events),
        "transfers": transfer_count,
        "final_total": ledger.total(),
        "final_balances": ledger.snapshot(),
        "snapshot_mismatches": len(snapshot_mismatches),
        "loan_check": loan_report,
        "closure_errors": closure_errors,
        "errors": errors,
        "trace_hash": canonical_hash(data),
        "status": data.get("status"),
        "deadlock_count": len(data.get("deadlocks", [])),
    }


def verify_loan_lifecycle(data: dict[str, Any]) -> dict[str, Any]:
    """逐尝试核对 held 桶的流入/流出金额。

    * 已有 ``attempt_exited`` 的尝试：必须恰好一笔授予且 held 流入==流出
      （失败重试的旧尝试、取消排空的尝试都在此列——还款先于重试/结算）。
    * 轨迹结束时仍未退出的尝试（僵局/超时截断）：贷款合法地仍在持有，
      计入 ``outstanding`` 作为僵局/未决证据，不算守恒错误。
    """
    events = data.get("events", [])
    held: dict[str, dict[str, Any]] = {}

    def bucket_aid(bucket: str) -> str | None:
        if bucket.startswith("held:"):
            return bucket[len("held:"):]
        return None

    for ev in events:
        if ev.get("kind") != "credit_transfer":
            continue
        src_aid = bucket_aid(ev["src"])
        dst_aid = bucket_aid(ev["dst"])
        amount = int(ev["amount"])
        if dst_aid is not None:
            rec = held.setdefault(dst_aid, {"in": 0, "out": 0, "grants": 0})
            rec["in"] += amount
            if ev.get("reason") == "loan_granted":
                rec["grants"] += 1
        if src_aid is not None:
            rec = held.setdefault(src_aid, {"in": 0, "out": 0, "grants": 0})
            rec["out"] += amount

    exited_aids = {
        ev.get("aid") for ev in events if ev.get("kind") == "attempt_exited"
    }

    errors: list[str] = []
    fully_repaid = 0
    outstanding: list[dict[str, Any]] = []
    for aid, rec in sorted(held.items()):
        if aid in exited_aids:
            if rec["grants"] != 1:
                errors.append(
                    f"attempt {aid}: expected exactly 1 loan_granted, got {rec['grants']}"
                )
            if rec["in"] != rec["out"]:
                errors.append(
                    f"attempt {aid}: exited but held credits in={rec['in']} "
                    f"out={rec['out']} (loan not returned before exit)"
                )
            if rec["in"] <= 0:
                errors.append(f"attempt {aid}: held bucket received no credits")
            else:
                fully_repaid += 1
        else:
            outstanding.append({"attempt": aid, "held": rec["in"] - rec["out"]})

    return {
        "checked_loans": len(held),
        "fully_repaid": fully_repaid,
        "outstanding": outstanding,
        "errors": errors,
    }


def replay_file(path: str | Path) -> dict[str, Any]:
    trace = Trace.load(str(path))
    return verify_trace(trace)


def determinism_check(scenario: Any, runs: int = 2) -> dict[str, Any]:
    """同一脚本运行多次，比较 canonical hash 与事件数。"""
    hashes: list[str] = []
    event_counts: list[int] = []
    statuses: list[str] = []
    for _ in range(runs):
        trace = run_scenario(scenario)
        hashes.append(trace.hash())
        event_counts.append(len(trace.events))
        statuses.append(trace.status)
    identical = len(set(hashes)) == 1
    return {
        "scenario": scenario.name,
        "strategy": scenario.strategy,
        "identical": identical,
        "hashes": hashes,
        "event_counts": event_counts,
        "statuses": statuses,
    }
