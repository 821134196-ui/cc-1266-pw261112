"""额度账本。

每个额度单位在任意时刻恰好位于一个桶（bucket）中：

    pool                共享池空闲额度
    lease:<rid>         父请求租约中尚未借出的空闲额度（父请求“尚未使用的额度”）
    held:<aid>          某个在途尝试已借出、正在占用的额度
    transit:<rid>       分时归还策略下已从 held 移出、尚未切片入账的归还额度

任何余额变化都必须经过 :meth:`Ledger.transfer`，并留下一条不可变的
:class:`Transfer` 记录。守恒不变量：

    sum(所有桶余额) == capacity

该不变量由引擎在每个事件后检查，并由 :mod:`coordinator.replay` 仅凭
轨迹中的 ``credit_transfer`` 事件独立重放验证。
"""
from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Callable, Optional


class ConservationError(RuntimeError):
    """额度守恒被破坏（余额为负或总额不等于容量）。"""


@dataclass(frozen=True)
class Transfer:
    seq: int
    time: int
    src: str
    dst: str
    amount: int
    reason: str
    ref: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def lease_bucket(rid: str) -> str:
    return f"lease:{rid}"


def held_bucket(aid: str) -> str:
    return f"held:{aid}"


def transit_bucket(rid: str) -> str:
    return f"transit:{rid}"


class Ledger:
    def __init__(self, capacity: int):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self.capacity = capacity
        self.balances: dict[str, int] = {"pool": capacity}
        self.transfers: list[Transfer] = []
        self._seq = 0

    def balance(self, bucket: str) -> int:
        return self.balances.get(bucket, 0)

    def total(self) -> int:
        return sum(self.balances.values())

    def snapshot(self) -> dict[str, int]:
        """非零桶快照（回放时与事件附带快照逐桶比较）。"""
        return {k: v for k, v in self.balances.items() if v != 0}

    def transfer(
        self,
        time: int,
        src: str,
        dst: str,
        amount: int,
        reason: str,
        ref: Optional[str] = None,
    ) -> Transfer:
        if amount <= 0:
            raise ConservationError(f"transfer amount must be positive, got {amount}")
        if src == dst:
            raise ConservationError(f"src == dst ({src}) is not a transfer")
        if self.balance(src) < amount:
            raise ConservationError(
                f"insufficient credits in {src}: have {self.balance(src)}, "
                f"need {amount} (reason={reason}, ref={ref})"
            )
        self.balances[src] = self.balance(src) - amount
        if self.balances[src] == 0:
            del self.balances[src]
        self.balances[dst] = self.balance(dst) + amount
        self._seq += 1
        tr = Transfer(
            seq=self._seq, time=time, src=src, dst=dst,
            amount=amount, reason=reason, ref=ref,
        )
        self.transfers.append(tr)
        self.check_conservation()
        return tr

    def check_conservation(self) -> list[str]:
        """返回违规描述列表；空列表表示守恒成立。"""
        violations: list[str] = []
        total = self.total()
        if total != self.capacity:
            violations.append(
                f"total credits {total} != capacity {self.capacity} "
                f"(drift={total - self.capacity})"
            )
        for bucket, bal in self.balances.items():
            if bal < 0:
                violations.append(f"negative balance at {bucket}: {bal}")
        return violations

    def assert_conservation(self) -> None:
        violations = self.check_conservation()
        if violations:
            raise ConservationError("; ".join(violations))


def verify_ledger_snapshot(capacity: int, transfers: list[dict[str, Any]]) -> tuple[Ledger, list[str]]:
    """从转移事件列表重建账本，返回账本与违规列表（回放器使用）。"""
    ledger = Ledger(capacity)
    errors: list[str] = []
    for t in transfers:
        try:
            ledger.transfer(
                time=t["time"],
                src=t["src"],
                dst=t["dst"],
                amount=int(t["amount"]),
                reason=t.get("reason", ""),
                ref=t.get("ref"),
            )
        except ConservationError as exc:
            errors.append(f"transfer seq={t.get('seq')} failed: {exc}")
    errors.extend(ledger.check_conservation())
    return ledger, errors
