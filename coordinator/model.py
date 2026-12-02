"""数据模型：场景声明、运行状态枚举、事件轨迹。

所有时间均为整数逻辑时钟（tick）。引擎是单线程确定性离散事件模拟器，
不依赖真实墙钟，因此同一场景在任何机器上重放都会得到逐字节一致的轨迹。
"""
from __future__ import annotations

import enum
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Optional


class AttemptState(str, enum.Enum):
    """一次 RPC 尝试（一次取额度 -> 执行 -> 退出）的状态。"""

    ACQUIRE_WAIT = "acquire_wait"   # 已请求额度，在租约 FIFO 队列中等待
    RUNNING = "running"             # 已拿到额度，调用在途（含等待下游）
    CANCELING = "canceling"         # 已收到取消信号，仍持有额度，等待真实退出排空
    EXITED = "exited"               # 已真实退出，额度已按归还通道处理


class Outcome(str, enum.Enum):
    SUCCESS = "success"
    FAILED = "failed"               # 下游脚本化失败（可能触发重试）
    CANCELLED = "cancelled"         # 取消后排空退出


class RunStatus(str, enum.Enum):
    COMPLETED = "completed"        # 所有请求树都已结算并归还租约
    DEADLOCKED = "deadlocked"      # 等待图出现环且策略为 report
    TIMEOUT = "timeout"            # 到达 horizon 仍有未完成尝试
    STALLED = "stalled"            # 事件队列耗尽但仍有未决请求（异常信号）


@dataclass(frozen=True)
class CallSpec:
    """一个 RPC 调用节点的声明（树中的一个位置）。

    属性
    ----
    service:        目标服务名
    cost:           本次尝试需要的额度单位数（通常为 1）
    retries:        失败后的额外重试次数（总尝试数 = 1 + retries）
    fail_attempts:  脚本化失败的尝试序号（从 1 开始），确定性故障注入
    retry_backoff:  两次尝试之间的退避 tick 数
    duration:       本节点自身处理时长；叶子节点从启动起计时，
                    内部节点在所有子调用结算后再计时（join 后的收尾）
    drain_duration: 收到取消后到“真实退出”的排空时长
    children:       并行下游调用（同步父调用会 join 全部子调用）
    label:          可选的人类可读标签
    """

    service: str
    cost: int = 1
    retries: int = 0
    fail_attempts: tuple[int, ...] = ()
    retry_backoff: int = 1
    duration: int = 1
    drain_duration: int = 1
    children: tuple["CallSpec", ...] = ()
    label: Optional[str] = None

    def __post_init__(self) -> None:
        if self.cost < 1:
            raise ValueError(f"cost must be >= 1, got {self.cost}")
        if self.retries < 0:
            raise ValueError("retries must be >= 0")
        if self.duration < 0 or self.drain_duration < 0:
            raise ValueError("durations must be >= 0")
        for n in self.fail_attempts:
            if n < 1:
                raise ValueError("fail_attempts are 1-based")

    def display(self) -> str:
        return self.label or self.service


@dataclass(frozen=True)
class RequestSpec:
    """一个顶层父请求（进入某个根服务）。"""

    rid: str
    root: CallSpec
    budget: int = 2                 # 向共享池申请的租约额度（父请求可借给后代的总额）
    arrive_at: int = 0
    cancel_at: Optional[int] = None  # 父请求取消信号时刻（逻辑时间）

    def __post_init__(self) -> None:
        if self.budget < 1:
            raise ValueError("request budget must be >= 1")
        if self.cancel_at is not None and self.cancel_at < self.arrive_at:
            raise ValueError("cancel_at must be >= arrive_at")


@dataclass(frozen=True)
class Scenario:
    """一个完整的确定性实验场景。"""

    name: str
    requests: tuple[RequestSpec, ...]
    capacity: int = 4               # 共享池总额度单位 N
    strategy: str = "reserved"      # "reserved"（预留返回通道）| "sliced"（分时归还）
    slice_period: int = 2          # 分时归还的切片周期
    slice_batch: int = 1            # 每个切片最多归还的条目数
    horizon: int = 20               # 仿真截止时间
    detect_interval: int = 1        # 周期死锁检测 tick
    deadlock_policy: str = "report"  # "report" | "break"（检测到环后确定性抢占受害节点）
    break_drain: int = 1            # break 策略下受害调用的排空时长
    deadlock_grace: int = 0         # 环存在且额度零进展持续多少 tick 才宣告僵局（0=立即）
    description: str = ""

    def __post_init__(self) -> None:
        if self.strategy not in ("reserved", "sliced"):
            raise ValueError(f"unknown strategy {self.strategy!r}")
        if self.deadlock_policy not in ("report", "break"):
            raise ValueError(f"unknown deadlock_policy {self.deadlock_policy!r}")
        if self.capacity < 1:
            raise ValueError("capacity must be >= 1")
        if self.slice_period < 1 or self.slice_batch < 1:
            raise ValueError("slice period/batch must be >= 1")
        if self.deadlock_grace < 0:
            raise ValueError("deadlock_grace must be >= 0")
        for r in self.requests:
            if r.budget > self.capacity:
                raise ValueError(
                    f"request {r.rid} budget {r.budget} exceeds pool capacity {self.capacity}"
                )

    def with_strategy(self, strategy: str) -> "Scenario":
        """返回同一场景但更换归还策略（对比跑批用）。"""
        return Scenario(
            name=self.name,
            requests=self.requests,
            capacity=self.capacity,
            strategy=strategy,
            slice_period=self.slice_period,
            slice_batch=self.slice_batch,
            horizon=self.horizon,
            detect_interval=self.detect_interval,
            deadlock_policy=self.deadlock_policy,
            break_drain=self.break_drain,
            deadlock_grace=self.deadlock_grace,
            description=self.description,
        )


@dataclass
class Trace:
    """一次引擎运行的完整事件轨迹（可序列化、可回放）。"""

    scenario_name: str
    strategy: str
    capacity: int
    params: dict[str, Any]
    events: list[dict[str, Any]] = field(default_factory=list)
    status: str = RunStatus.COMPLETED.value
    stop_time: int = 0
    final_balances: dict[str, int] = field(default_factory=dict)
    deadlocks: list[dict[str, Any]] = field(default_factory=list)
    request_results: dict[str, dict[str, Any]] = field(default_factory=dict)
    invariants_violations: list[dict[str, Any]] = field(default_factory=list)

    def canonical_json(self) -> str:
        payload = {
            "scenario_name": self.scenario_name,
            "strategy": self.strategy,
            "capacity": self.capacity,
            "params": self.params,
            "events": self.events,
            "status": self.status,
            "stop_time": self.stop_time,
            "final_balances": self.final_balances,
            "deadlocks": self.deadlocks,
            "request_results": self.request_results,
            "invariants_violations": self.invariants_violations,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    def hash(self) -> str:
        return hashlib.sha256(self.canonical_json().encode("utf-8")).hexdigest()[:16]

    def to_dict(self) -> dict[str, Any]:
        return json.loads(self.canonical_json())

    def save(self, path: str) -> None:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.to_dict(), f, ensure_ascii=False, indent=2, sort_keys=True)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Trace":
        return cls(
            scenario_name=d["scenario_name"],
            strategy=d["strategy"],
            capacity=d["capacity"],
            params=d.get("params", {}),
            events=d.get("events", []),
            status=d.get("status", RunStatus.COMPLETED.value),
            stop_time=d.get("stop_time", 0),
            final_balances=d.get("final_balances", {}),
            deadlocks=d.get("deadlocks", []),
            request_results=d.get("request_results", {}),
            invariants_violations=d.get("invariants_violations", []),
        )

    @classmethod
    def load(cls, path: str) -> "Trace":
        with open(path, "r", encoding="utf-8") as f:
            return cls.from_dict(json.load(f))
