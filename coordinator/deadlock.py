"""僵局分析：服务依赖图上的顺序枚举 + 运行时等待图（WFG）环检测。

两层分析
--------
1. 静态层 :func:`enumerate_service_orders`
   从场景调用树抽取服务有向图，枚举：
   - **循环服务顺序**（反向调用构成的环，如 ``A→B→A``、``A→B→C→A``）；
   - **超深线性顺序**（纯嵌套链在给定租约预算下，某一帧无法取到额度，
     而额度正被其祖先链持有 → 循环等待）。
   每个候选顺序都可由引擎用最小见证场景确定性回放确认。

2. 动态层 :class:`WaitGraph`
   引擎在每个事件后构造等待图：
   - 调用等待边：父节点等待尚未结算的子节点；
   - 额度等待边：``ACQUIRE_WAIT`` 的尝试 → 持有同一租约额度的在途尝试。
   图中出现有向环即僵局（circular wait），环上的服务顺序写入报告。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Optional


@dataclass(frozen=True)
class ServiceEdge:
    caller: str
    callee: str
    cost: int = 1
    source: str = ""          # 来源场景/目录名


def edges_from_scenario(scenario: Any) -> list[ServiceEdge]:
    """从一个 Scenario 的调用树抽取全部服务边（含并行子节点）。"""
    edges: list[ServiceEdge] = []

    def walk(spec: Any, caller_service: Optional[str]) -> None:
        if caller_service is not None:
            edges.append(
                ServiceEdge(
                    caller=caller_service,
                    callee=spec.service,
                    cost=spec.cost,
                    source=scenario.name,
                )
            )
        for child in spec.children:
            walk(child, spec.service)

    for req in scenario.requests:
        walk(req.root, None)
    return edges


def build_service_graph(scenarios: Iterable[Any]) -> dict[str, dict[str, ServiceEdge]]:
    """合并多个场景的服务边，返回 ``adj[caller][callee] = ServiceEdge``。"""
    adj: dict[str, dict[str, ServiceEdge]] = {}
    for sc in scenarios:
        for e in edges_from_scenario(sc):
            adj.setdefault(e.caller, {})[e.callee] = e
            adj.setdefault(e.callee, {})
    return adj


def _canonical_cycle(cycle: tuple[str, ...]) -> tuple[str, ...]:
    """把环旋转到字典序最小的起点，保证同一环只有一种表示。"""
    n = len(cycle)
    rotations = [cycle[i:] + cycle[:i] for i in range(n)]
    return min(rotations)


def enumerate_cycles(
    adj: dict[str, dict[str, ServiceEdge] | dict[str, int]],
    max_len: int = 6,
) -> list[tuple[str, ...]]:
    """枚举所有简单有向环（每个环以字典序最小节点为起点，去重）。"""
    nodes = sorted(adj.keys())
    index = {n: i for i, n in enumerate(nodes)}
    cycles: set[tuple[str, ...]] = set()

    def neighbors(u: str) -> list[str]:
        nbrs = adj.get(u, {})
        return sorted(nbrs.keys()) if isinstance(nbrs, dict) else sorted(nbrs)

    for start in nodes:
        start_idx = index[start]
        path: list[str] = [start]
        on_path: set[str] = {start}

        def dfs(u: str) -> None:
            for v in neighbors(u):
                if v == start and len(path) >= 2:
                    cycles.add(_canonical_cycle(tuple(path)))
                elif v not in on_path and len(path) < max_len:
                    # 只访问编号不小于起点的节点，使每个环只从最小节点展开一次
                    if index[v] < start_idx:
                        continue
                    path.append(v)
                    on_path.add(v)
                    dfs(v)
                    path.pop()
                    on_path.remove(v)

        dfs(start)

    return sorted(cycles, key=lambda c: (len(c), c))


def enumerate_simple_paths(
    adj: dict[str, dict[str, ServiceEdge]],
    max_len: int = 6,
) -> list[tuple[str, ...]]:
    """枚举全部简单路径（服务顺序），用于线性嵌套链分析。"""
    paths: set[tuple[str, ...]] = set()
    nodes = sorted(adj.keys())

    for start in nodes:
        path: list[str] = [start]
        on_path: set[str] = {start}

        def dfs(u: str) -> None:
            paths.add(tuple(path))
            if len(path) >= max_len:
                return
            for v in sorted(adj.get(u, {}).keys()):
                if v not in on_path:
                    path.append(v)
                    on_path.add(v)
                    dfs(v)
                    path.pop()
                    on_path.remove(v)

        dfs(start)

    return sorted(paths, key=lambda p: (len(p), p))


def chain_blocking_budget(order: tuple[str, ...], adj: dict[str, dict[str, ServiceEdge]]) -> dict[str, Any]:
    """计算一条嵌套链在统一额度预算下的阻塞位置。

    顺序 ``s0 -> s1 -> ... -> sk`` 表示同步嵌套调用；第 i 帧的成本取
    进入 ``s_i`` 的那条边的成本（根帧取其自身节点成本，缺省 1）。
    帧 i 能拿到额度当且仅当 ``budget >= 累计成本(0..i)``。
    返回首个无法获取的帧、所需总预算等。
    """
    costs: list[int] = []
    for i, svc in enumerate(order):
        if i == 0:
            costs.append(1)  # 根请求帧；目录图不含根成本，默认 1
        else:
            edge = adj.get(order[i - 1], {}).get(svc)
            costs.append(edge.cost if edge else 1)
    cumulative: list[int] = []
    total = 0
    for c in costs:
        total += c
        cumulative.append(total)
    return {
        "order": list(order),
        "costs": costs,
        "cumulative_cost": cumulative,
        "chain_total_cost": total,
        "min_budget_to_enter_all_frames": total,
    }


def enumerate_service_orders(
    edges: list[ServiceEdge] | dict[str, dict[str, ServiceEdge]],
    budget: int = 3,
    max_cycle_len: int = 6,
    max_path_len: int = 5,
) -> dict[str, Any]:
    """生成僵局服务顺序报告数据。

    返回
    ----
    cyclic_orders:
        所有简单服务环；``witness_budget`` 取环上各帧成本之和
        （恰好让环上 k 帧全部占用额度、闭合边的重入调用排队）。
    chain_orders:
        在给定 ``budget`` 下会在某一嵌套帧阻塞的线性链（纯嵌套也可死锁）。
    """
    if isinstance(edges, dict):
        adj = edges
    else:
        adj = {}
        for e in edges:
            if isinstance(e, ServiceEdge):
                caller, callee, cost = e.caller, e.callee, e.cost
            elif isinstance(e, (tuple, list)):
                caller, callee = e[0], e[1]
                cost = e[2] if len(e) > 2 else 1
            else:
                raise TypeError(f"unsupported edge type: {type(e)!r}")
            adj.setdefault(caller, {})[callee] = ServiceEdge(
                caller=caller, callee=callee, cost=cost
            )
            adj.setdefault(callee, {})

    cyclic = []
    for cyc in enumerate_cycles(adj, max_len=max_cycle_len):
        frame_costs: list[int] = []
        for i, svc in enumerate(cyc):
            nxt = cyc[(i + 1) % len(cyc)]
            edge = adj.get(svc, {}).get(nxt)
            frame_costs.append(edge.cost if edge else 1)
        stack_cost = sum(frame_costs)  # 环上每帧各占一份
        closing_cost = frame_costs[0]   # 闭合边回到 cyc[0]，重入帧成本
        cyclic.append(
            {
                "order": list(cyc),
                "edges": [f"{cyc[i]}→{cyc[(i + 1) % len(cyc)]}" for i in range(len(cyc))],
                "frame_costs": frame_costs,
                "cycle_stack_cost": stack_cost,
                "closing_call_cost": closing_cost,
                # B = stack_cost 时：环上帧全部获取，闭合重入帧无法获取 -> 环
                "witness_budget": stack_cost,
                # 该顺序“可形成僵局”的预算区间：stack_cost <= B < stack_cost+closing
                "deadlock_budget_range": [stack_cost, stack_cost + closing_cost - 1],
            }
        )

    dangerous_chains = []
    for path in enumerate_simple_paths(adj, max_len=max_path_len):
        if len(path) < 2:
            continue
        info = chain_blocking_budget(path, adj)
        blocked_at = None
        for i, cum in enumerate(info["cumulative_cost"]):
            if cum > budget:
                blocked_at = i
                break
        if blocked_at is not None:
            dangerous_chains.append(
                {
                    "order": info["order"],
                    "cumulative_cost": info["cumulative_cost"],
                    "blocked_frame": blocked_at,
                    "blocked_service": path[blocked_at],
                    "required_budget": info["chain_total_cost"],
                    "budget_used_in_analysis": budget,
                }
            )

    # 排序：先按阻塞深度/链长，保证报告确定性
    dangerous_chains.sort(key=lambda c: (c["blocked_frame"], len(c["order"]), c["order"]))
    cyclic.sort(key=lambda c: (len(c["order"]), c["order"]))
    return {"budget": budget, "cyclic_orders": cyclic, "chain_orders": dangerous_chains}


# ---------------------------------------------------------------------------
# 运行时等待图
# ---------------------------------------------------------------------------

class WaitGraph:
    """从引擎运行态构造等待图并提取规范环。"""

    def __init__(self, adj: dict[str, set[str]], service_of: dict[str, str]):
        self.adj = {k: set(v) for k, v in adj.items()}
        self.service_of = dict(service_of)

    @classmethod
    def from_engine(cls, engine: Any) -> "WaitGraph":
        adj: dict[str, set[str]] = {}
        service_of: dict[str, str] = {}

        def add_node(nid: str, svc: str) -> None:
            adj.setdefault(nid, set())
            service_of[nid] = svc

        for nid, node in engine.nodes.items():
            add_node(nid, node.service)

        # 调用等待边：父节点 -> 当前代尚未结算的子节点
        for nid, node in engine.nodes.items():
            for child in sorted(node.pending_children):
                if child in engine.nodes:
                    adj.setdefault(nid, set()).add(child)
                    add_node(child, engine.nodes[child].service)

        # 额度等待边：排队尝试 -> 持有同一租约额度的在途尝试所在节点
        for aid, att in engine.attempts.items():
            if att.state.value != "acquire_wait":
                continue
            waiter_nid = att.node_nid
            add_node(waiter_nid, att.service)
            lease = f"lease:{att.req_id}"
            for holder_nid, hnode in engine.nodes.items():
                hatt = hnode.current
                if hatt is None or hatt.loan_id is None:
                    continue
                if hatt.state.value not in ("running", "canceling"):
                    continue
                if hatt.req_id != att.req_id:
                    continue
                # 所有尝试贷款都来自其所属请求的租约桶
                if hnode.req_id == att.req_id:
                    adj.setdefault(waiter_nid, set()).add(holder_nid)

        return cls(adj, service_of)

    def cycles(self, max_len: int = 12) -> list[tuple[str, ...]]:
        """返回规范表示的全部简单环（nid 层面，确定性排序）。"""
        cycles: set[tuple[str, ...]] = set()
        for start in sorted(self.adj.keys()):
            path: list[str] = [start]
            on_path: set[str] = {start}

            def dfs(u: str) -> None:
                for v in sorted(self.adj.get(u, ())):  # type: ignore[arg-type]
                    if v == start and len(path) >= 2:
                        cycles.add(_canonical_cycle(tuple(path)))
                    elif v not in on_path and len(path) < max_len:
                        path.append(v)
                        on_path.add(v)
                        dfs(v)
                        path.pop()
                        on_path.remove(v)

            dfs(start)
        return sorted(cycles, key=lambda c: (len(c), c))

    def service_cycle(self, nid_cycle: tuple[str, ...]) -> list[str]:
        return [self.service_of.get(n, "?") for n in nid_cycle]

    def describe_cycle(self, nid_cycle: tuple[str, ...]) -> dict[str, Any]:
        return {
            "nodes": list(nid_cycle),
            "services": self.service_cycle(nid_cycle),
            "order": self.service_cycle(nid_cycle),
        }
