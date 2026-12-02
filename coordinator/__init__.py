"""多服务 RPC 并发协调器（确定性离散事件内核）。

模块划分
--------
- model:     场景/调用规格/事件轨迹等数据模型
- ledger:    额度单位账本与守恒不变量
- engine:    确定性事件引擎、协调器、两种归还通道
- deadlock:  服务依赖图、僵局服务顺序枚举、等待图
- replay:    事件轨迹回放与守恒证明、确定性重跑比对
- scenarios: 内置场景与死锁目录、随机场景生成
- compare:   两种归还通道的对比跑批与指标
"""

__version__ = "1.0.0"

from .model import (
    CallSpec,
    RequestSpec,
    Scenario,
    Trace,
    AttemptState,
    Outcome,
    RunStatus,
)
from .ledger import Ledger, ConservationError
from .engine import Engine, run_scenario, NaiveCancelEngine
from .replay import verify_trace, replay_file, canonical_hash
from .deadlock import enumerate_service_orders, build_service_graph, WaitGraph

__all__ = [
    "CallSpec",
    "RequestSpec",
    "Scenario",
    "Trace",
    "AttemptState",
    "Outcome",
    "RunStatus",
    "Ledger",
    "ConservationError",
    "Engine",
    "run_scenario",
    "NaiveCancelEngine",
    "verify_trace",
    "replay_file",
    "canonical_hash",
    "enumerate_service_orders",
    "build_service_graph",
    "WaitGraph",
    "__version__",
]
