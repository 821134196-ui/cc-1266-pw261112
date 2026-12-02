"""内置场景、服务依赖目录与确定性随机场景生成器。

场景分三类：
* 功能场景：并行扇出、额度借贷排队、重试重新取额度、归还滞后对比、
  取消排空、多请求共享池准入；
* 僵局见证：最小化的反向调用环（``A→B→A``、``A→B→C→A``），
  用于回放确认枚举器报告的服务顺序；
* 随机场景：固定种子生成调用树，用于大规模守恒/回放性质测试。
"""
from __future__ import annotations

import random
from typing import Any

from .model import CallSpec, RequestSpec, Scenario


# ---------------------------------------------------------------------------
# 服务依赖目录（静态僵局顺序枚举的输入）
# ---------------------------------------------------------------------------

# (caller, callee, 被调帧成本)
CATALOG_EDGES: tuple[tuple[str, str, int], ...] = (
    ("gateway", "user", 1),
    ("gateway", "order", 1),
    ("gateway", "notify", 1),
    ("user", "order", 1),
    ("order", "user", 1),        # 反向调用：订单回调用户资料
    ("order", "inventory", 1),
    ("order", "payment", 1),
    ("order", "shipping", 1),
    ("inventory", "order", 1),   # 反向调用：库存预留回查订单
    ("payment", "risk", 1),
    ("payment", "notify", 1),
    ("risk", "order", 1),        # 反向调用：风控回查订单
    ("shipping", "order", 1),    # 反向调用：物流回查订单
    ("shipping", "gateway", 1),  # 物流回调网关，构成跨层长环
    ("notify", "order", 1),      # 通知回查订单状态
)

CATALOG_BUDGET = 3
CATALOG_MAX_CYCLE_LEN = 6
CATALOG_MAX_PATH_LEN = 5


# ---------------------------------------------------------------------------
# 场景构造小工具
# ---------------------------------------------------------------------------

def leaf(service: str, **kw: Any) -> CallSpec:
    return CallSpec(service=service, **kw)


def cycle_witness_scenario(
    order: list[str],
    strategy: str = "reserved",
    name: str | None = None,
    grace: int = 0,
    horizon: int = 8,
    policy: str = "report",
) -> Scenario:
    """根据枚举到的循环服务顺序构造最小僵局见证场景。

    环 ``s0→s1→...→s{k-1}→s0`` 被展开为嵌套链，末端闭合边是一个
    回到 ``s0`` 的叶子重入调用。预算 B=k：环上 k 帧恰好占满租约，
    闭合重入帧获取不到额度 → 等待图出现环。
    """
    k = len(order)
    closing = CallSpec(service=order[0], cost=1, duration=1, drain_duration=1)
    node = closing
    for svc in reversed(order[1:]):
        node = CallSpec(
            service=svc, cost=1, duration=0, drain_duration=1, children=(node,)
        )
    root = CallSpec(
        service=order[0], cost=1, duration=0, drain_duration=1, children=(node,)
    )
    # 上面循环构造会把 order[1:] 包成链；root 与最外层重复 order[0] 一次，
    # 实际栈为 order[0](root) -> order[1] -> ... -> order[k-1] -> order[0](closing)
    return Scenario(
        name=name or f"witness-cycle-{'_'.join(order)}-{strategy}",
        requests=(RequestSpec(rid="W", root=root, budget=k, arrive_at=0),),
        capacity=k,
        strategy=strategy,
        slice_period=1,
        slice_batch=1,
        horizon=horizon,
        detect_interval=1,
        deadlock_policy=policy,
        break_drain=1,
        deadlock_grace=grace,
        description=f"cycle witness for ordering {'→'.join(order)}→{order[0]}",
    )


def chain_witness_scenario(
    order: list[str],
    budget: int,
    blocked_frame: int,
    strategy: str = "reserved",
) -> Scenario:
    """为线性超深链构造僵局见证：前 ``blocked_frame`` 帧占满 budget，
    第 ``blocked_frame`` 帧（索引即阻塞位置）排队。"""
    nodes: list[CallSpec] = [
        CallSpec(service=svc, cost=1, duration=0, drain_duration=1)
        for svc in order
    ]
    # 最后一帧是阻塞者（叶子）；其余内部帧挂子节点
    for i in range(len(nodes) - 2, -1, -1):
        nodes[i] = CallSpec(
            service=order[i], cost=1, duration=0, drain_duration=1,
            children=(nodes[i + 1],),
        )
    root = nodes[0]
    return Scenario(
        name=f"witness-chain-{'_'.join(order)}-b{budget}",
        requests=(RequestSpec(rid="C", root=root, budget=budget, arrive_at=0),),
        capacity=budget,
        strategy=strategy,
        horizon=8,
        deadlock_policy="report",
        deadlock_grace=0,
        description=f"chain overrun at frame {blocked_frame}: {'→'.join(order)}",
    )


# ---------------------------------------------------------------------------
# 内置功能场景（基准策略均为 reserved；对比跑批时用 with_strategy 切换）
# ---------------------------------------------------------------------------

def fanout_scenario() -> Scenario:
    return Scenario(
        name="fanout_basic",
        description="父请求并行扇出：gateway 同时调 user/order/shipping，order 再并行调 inventory/payment",
        capacity=6,
        strategy="reserved",
        horizon=12,
        deadlock_grace=4,
        requests=(
            RequestSpec(
                rid="R1",
                budget=3,
                root=CallSpec(
                    service="gateway", cost=1, duration=1,
                    children=(
                        CallSpec(service="user", cost=1, duration=1),
                        CallSpec(
                            service="order", cost=1, duration=2,
                            children=(
                                CallSpec(service="inventory", cost=1, duration=1),
                                CallSpec(service="payment", cost=1, duration=1),
                            ),
                        ),
                        CallSpec(service="shipping", cost=1, duration=1),
                    ),
                ),
            ),
        ),
    )


def lend_queue_scenario() -> Scenario:
    return Scenario(
        name="lend_parallel_queue",
        description="父请求预算 2，根帧占 1 后只剩 1 个可借额度；3 个并行后代 FIFO 借贷排队、归还后依次获得",
        capacity=2,
        strategy="reserved",
        slice_period=1,
        slice_batch=1,
        horizon=12,
        deadlock_grace=5,
        requests=(
            RequestSpec(
                rid="L",
                budget=2,
                root=CallSpec(
                    service="parent", cost=1, duration=0,
                    children=(
                        CallSpec(service="downstream", cost=1, duration=1),
                        CallSpec(service="downstream", cost=1, duration=1),
                        CallSpec(service="downstream", cost=1, duration=1),
                    ),
                ),
            ),
        ),
    )


def retry_reacquire_scenario() -> Scenario:
    return Scenario(
        name="retry_reacquire",
        description="payment 前两次尝试失败（retries=2）：每次失败先还款，退避后重新获取额度",
        capacity=4,
        strategy="reserved",
        slice_period=1,
        slice_batch=1,
        horizon=14,
        deadlock_grace=5,
        requests=(
            RequestSpec(
                rid="RT",
                budget=2,
                root=CallSpec(
                    service="gateway", cost=1, duration=0,
                    children=(
                        CallSpec(
                            service="payment", cost=1, retries=2,
                            fail_attempts=(1, 2), retry_backoff=1, duration=1,
                        ),
                    ),
                ),
            ),
        ),
    )


def return_lag_scenario() -> Scenario:
    return Scenario(
        name="return_lag_compare",
        description="同一重试场景对比归还通道：reserved 在 t2 结清；sliced(period=2,batch=2) 还款滞后到切片边界",
        capacity=3,
        strategy="reserved",
        slice_period=2,
        slice_batch=2,
        horizon=8,
        deadlock_grace=10,
        requests=(
            RequestSpec(
                rid="RL",
                budget=3,
                root=CallSpec(
                    service="gateway", cost=1, duration=0,
                    children=(
                        CallSpec(
                            service="payment", cost=1, retries=1,
                            fail_attempts=(1,), retry_backoff=0, duration=1,
                        ),
                    ),
                ),
            ),
        ),
    )


def cancel_drain_scenario() -> Scenario:
    return Scenario(
        name="cancel_drain",
        description="t=2 取消父请求；两个下游各需 2 tick 排空，额度在真实退出前一直持有，请求 t=4 才结算",
        capacity=4,
        strategy="reserved",
        slice_period=2,
        slice_batch=1,
        horizon=12,
        deadlock_grace=0,
        requests=(
            RequestSpec(
                rid="CD",
                budget=3,
                arrive_at=0,
                cancel_at=2,
                root=CallSpec(
                    service="order", cost=1, duration=0, drain_duration=1,
                    children=(
                        CallSpec(service="inventory", cost=1, duration=5, drain_duration=2),
                        CallSpec(service="payment", cost=1, duration=5, drain_duration=2),
                    ),
                ),
            ),
        ),
    )


def deadlock_reverse_ab_scenario() -> Scenario:
    return cycle_witness_scenario(["A", "B"], strategy="reserved",
                                  name="deadlock_reverse_AB", horizon=8)


def deadlock_cycle_abc_scenario() -> Scenario:
    return cycle_witness_scenario(["A", "B", "C"], strategy="reserved",
                                  name="deadlock_cycle_ABC", horizon=8)


def deadlock_break_scenario() -> Scenario:
    """同一 A→B→A 环，但策略为 break：检测到环后确定性取消最年轻持有节点并排空破环。"""
    return cycle_witness_scenario(
        ["A", "B"], strategy="reserved", name="deadlock_break_recovery",
        policy="break", horizon=12,
    )


def multi_request_admission_scenario() -> Scenario:
    return Scenario(
        name="multi_request_pool",
        description="共享池 N=5：R1 租 3 占住，R2 租 3 排队；R1 结束归还后 R2 才准入",
        capacity=5,
        strategy="reserved",
        horizon=12,
        deadlock_grace=0,
        requests=(
            RequestSpec(
                rid="R1", budget=3, arrive_at=0,
                root=CallSpec(
                    service="order", cost=1, duration=0,
                    children=(CallSpec(service="inventory", cost=1, duration=3),),
                ),
            ),
            RequestSpec(
                rid="R2", budget=3, arrive_at=0,
                root=CallSpec(service="payment", cost=1, duration=2),
            ),
        ),
    )


def all_functional_scenarios() -> list[Scenario]:
    return [
        fanout_scenario(),
        lend_queue_scenario(),
        retry_reacquire_scenario(),
        return_lag_scenario(),
        cancel_drain_scenario(),
        deadlock_reverse_ab_scenario(),
        deadlock_cycle_abc_scenario(),
        deadlock_break_scenario(),
        multi_request_admission_scenario(),
    ]


# ---------------------------------------------------------------------------
# 随机场景（确定性种子）
# ---------------------------------------------------------------------------

_RANDOM_SERVICES = ("svcA", "svcB", "svcC", "svcD", "svcE")


def generate_random_scenario(seed: int, strategy: str = "reserved") -> Scenario:
    rng = random.Random(seed * 7919 + 17)

    def build_tree(depth: int) -> CallSpec:
        service = rng.choice(_RANDOM_SERVICES)
        cost = 2 if rng.random() < 0.12 else 1
        retries = rng.choice((0, 0, 0, 1, 1, 2))
        fail_attempts = tuple(
            n for n in range(1, retries + 2) if rng.random() < 0.35
        )
        duration = rng.randint(0, 3)
        drain = rng.randint(0, 2)
        children: tuple[CallSpec, ...] = ()
        if depth < 3 and rng.random() < 0.72:
            children = tuple(build_tree(depth + 1) for _ in range(rng.randint(1, 3)))
        return CallSpec(
            service=service, cost=cost, retries=retries,
            fail_attempts=fail_attempts, retry_backoff=rng.randint(0, 2),
            duration=duration, drain_duration=drain, children=children,
        )

    capacity = rng.randint(3, 8)
    n_req = rng.randint(1, 3)
    requests: list[RequestSpec] = []
    for i in range(n_req):
        arrive = rng.choice((0, 0, 0, 1))
        budget = rng.randint(1, capacity)
        cancel_at = None
        if rng.random() < 0.45:
            cancel_at = arrive + rng.randint(1, 6)
        requests.append(
            RequestSpec(
                rid=f"Q{i}", root=build_tree(0), budget=budget,
                arrive_at=arrive, cancel_at=cancel_at,
            )
        )
    horizon = rng.randint(12, 24)
    policy = rng.choice(("report", "report", "break"))
    return Scenario(
        name=f"random-seed-{seed}-{strategy}",
        requests=tuple(requests),
        capacity=capacity,
        strategy=strategy,
        slice_period=rng.randint(1, 3),
        slice_batch=rng.randint(1, 2),
        horizon=horizon,
        detect_interval=1,
        deadlock_policy=policy,
        break_drain=rng.randint(1, 2),
        deadlock_grace=rng.choice((0, 0, 1, 3)),
        description=f"deterministic random scenario seed={seed}",
    )
