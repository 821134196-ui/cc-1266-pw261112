"""确定性离散事件引擎与 RPC 额度协调器。

执行模型（单线程、逻辑时钟、全序事件）
--------------------------------------
* 事件堆按 ``(time, schedule_seq)`` 排序，调度序号全局单调，因此同一脚本
  在任意进程中跑出的事件序列逐字节一致（轨迹带 canonical hash）。
* 每个 RPC 调用节点（CallNode）是调用树上的一个位置；每次尝试（Attempt）
  对应一次“取额度贷款 -> 在途执行 -> 真实退出 -> 还款”的完整生命周期。
* 额度层级：共享池 ``pool`` -> 父请求租约 ``lease:<rid>``（预算 B，
  即父请求可借给后代的未用额度总额）-> 尝试持有桶 ``held:<aid>``。
* 并行子调用在父调用启动时一次性调度；父调用 join 全部子节点结算后，
  再经过自身 duration 收尾才结束。
* 取消只是信号：RUNNING 尝试进入 CANCELING 并按 ``drain_duration`` 排空，
  直到 ``drain_exit`` 事件才真实退出并归还额度；请求结算（及租约回池）
  还要等该请求所有尝试退出、所有中转归还入账。
* 失败重试：旧尝试先还款（额度离开 held），退避后发起全新获取，
  绝不携带旧额度。
"""
from __future__ import annotations

import heapq
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

from .deadlock import WaitGraph
from .ledger import (
    Ledger,
    ConservationError,
    lease_bucket,
    held_bucket,
    transit_bucket,
)
from .model import (
    AttemptState,
    CallSpec,
    Outcome,
    RequestSpec,
    RunStatus,
    Scenario,
    Trace,
)


# ---------------------------------------------------------------------------
# 运行时对象
# ---------------------------------------------------------------------------

@dataclass
class Loan:
    loan_id: str
    aid: str
    nid: str
    req_id: str
    amount: int
    dest: str  # 还款目标桶（请求租约）


@dataclass
class Attempt:
    aid: str
    node_nid: str
    req_id: str
    service: str
    cost: int
    attempt_no: int
    state: AttemptState = AttemptState.ACQUIRE_WAIT
    loan_id: Optional[str] = None
    acquire_requested_at: int = 0
    queued_at: Optional[int] = None
    granted_at: Optional[int] = None
    drain_at: Optional[int] = None
    drain_exit_at: Optional[int] = None
    outcome: Optional[Outcome] = None


@dataclass
class CallNode:
    nid: str
    req_id: str
    spec: CallSpec
    service: str
    depth: int
    parent_nid: Optional[str]
    create_seq: int
    generation: int = 1
    attempt_no: int = 0
    current: Optional[Attempt] = None
    children: list[str] = field(default_factory=list)
    pending_children: set[str] = field(default_factory=set)
    cancel_requested: bool = False
    settled: bool = False
    terminal_outcome: Optional[Outcome] = None
    child_failure: Optional[Outcome] = None
    outcome_scheduled: bool = False
    drain_scheduled: bool = False


@dataclass
class RequestRT:
    spec: RequestSpec
    rid: str
    status: str = "waiting_admission"  # waiting_admission | active | settled
    lease: str = ""
    root_nid: Optional[str] = None
    admitted_at: Optional[int] = None
    settled_at: Optional[int] = None
    terminal: Optional[str] = None
    open_attempts: set[str] = field(default_factory=set)
    cancel_requested: bool = False


# ---------------------------------------------------------------------------
# 归还通道
# ---------------------------------------------------------------------------

class ReservedReturnChannel:
    """预留返回通道：贷款授予时即为该笔贷款预留专用返回车道。

    尝试真实退出时，还款在退出事件内原子完成（``held -> lease``），
    不排队、不被切片延迟；预留车道随贷款生命周期存在。
    """

    name = "reserved"

    def __init__(self) -> None:
        self.lanes: dict[str, Loan] = {}

    def on_grant(self, engine: "Engine", loan: Loan) -> None:
        self.lanes[loan.loan_id] = loan
        engine.emit(
            "return_lane_reserved",
            loan=loan.loan_id, attempt=loan.aid, amount=loan.amount, dest=loan.dest,
        )

    def repay(self, engine: "Engine", loan: Loan, t: int) -> None:
        engine.move(
            t, held_bucket(loan.aid), loan.dest, loan.amount,
            "loan_repaid_reserved", ref=loan.loan_id,
        )
        engine.emit(
            "credit_returned",
            loan=loan.loan_id, attempt=loan.aid, amount=loan.amount,
            dest=loan.dest, mode="reserved",
        )
        self.lanes.pop(loan.loan_id, None)
        engine.emit("return_lane_released", loan=loan.loan_id, attempt=loan.aid)

    def tick(self, engine: "Engine", t: int) -> int:
        return 0


class TimeSlicedReturnChannel:
    """分时归还：退出只把额度移入 ``transit:<rid>`` 中转队列，

    周期切片 tick 每拍按 FIFO 最多入账 ``batch`` 笔（``transit -> lease``）。
    额度全程守恒，但在切片窗口内不可被重新获取。
    """

    name = "sliced"

    def __init__(self, period: int, batch: int) -> None:
        self.period = period
        self.batch = batch
        self.queue: deque[Loan] = deque()

    def queued(self) -> int:
        return len(self.queue)

    def on_grant(self, engine: "Engine", loan: Loan) -> None:
        engine.emit(
            "return_path_shared",
            loan=loan.loan_id, attempt=loan.aid, slice_period=self.period,
            slice_batch=self.batch,
        )

    def repay(self, engine: "Engine", loan: Loan, t: int) -> None:
        engine.move(
            t, held_bucket(loan.aid), transit_bucket(loan.req_id), loan.amount,
            "return_deferred_to_slice", ref=loan.loan_id,
        )
        self.queue.append(loan)
        engine.emit(
            "return_deferred",
            loan=loan.loan_id, attempt=loan.aid, amount=loan.amount,
            transit=transit_bucket(loan.req_id), queue_len=len(self.queue),
        )

    def tick(self, engine: "Engine", t: int) -> int:
        drained = 0
        for _ in range(self.batch):
            if not self.queue:
                break
            loan = self.queue.popleft()
            engine.move(
                t, transit_bucket(loan.req_id), loan.dest, loan.amount,
                "return_sliced", ref=loan.loan_id,
            )
            engine.emit(
                "credit_returned",
                loan=loan.loan_id, attempt=loan.aid, amount=loan.amount,
                dest=loan.dest, mode="sliced",
            )
            drained += 1
        engine.emit(
            "slice_tick", drained=drained, remaining=len(self.queue),
            queue_total=len(self.queue),
        )
        engine.pump()
        return drained


# ---------------------------------------------------------------------------
# 引擎
# ---------------------------------------------------------------------------

class Engine:
    def __init__(self, scenario: Scenario):
        self.sc = scenario
        self.ledger = Ledger(scenario.capacity)
        if scenario.strategy == "reserved":
            self.channel: Any = ReservedReturnChannel()
        else:
            self.channel = TimeSlicedReturnChannel(
                scenario.slice_period, scenario.slice_batch
            )

        self.heap: list[tuple[int, int, str, dict[str, Any]]] = []
        self._sched_seq = 0
        self._rec_seq = 0
        self.now = 0

        self.events: list[dict[str, Any]] = []
        self.nodes: dict[str, CallNode] = {}
        self.attempts: dict[str, Attempt] = {}
        self.requests: dict[str, RequestRT] = {}
        self.loans: dict[str, Loan] = {}

        self.lease_waits: dict[str, deque[str]] = {}
        self.admission_queue: deque[str] = deque()

        self.deadlocks: list[dict[str, Any]] = []
        self.reported_cycles: set[str] = set()
        self.broken_cycles: set[str] = set()
        self.cycle_first_seen: dict[str, int] = {}
        self.last_progress_t = 0

        self.status: str = RunStatus.COMPLETED.value
        self.stop_time = 0
        self.violations: list[dict[str, Any]] = []
        self._node_seq = 0
        self._deadlock_stop = False

    # -- 基础记录 -----------------------------------------------------------

    def emit(self, kind: str, **payload: Any) -> dict[str, Any]:
        self._rec_seq += 1
        ev: dict[str, Any] = {
            "rec": self._rec_seq,
            "t": self.now,
            "kind": kind,
            **payload,
            "bal": self.ledger.snapshot(),
            "total": self.ledger.total(),
        }
        self.events.append(ev)
        return ev

    def move(
        self, t: int, src: str, dst: str, amount: int, reason: str, ref: Optional[str] = None
    ) -> None:
        tr = self.ledger.transfer(t, src, dst, amount, reason, ref)
        # 任何额度转移都代表系统取得了进展（授予/还款/准入/回池）
        self.last_progress_t = t
        self._rec_seq += 1
        self.events.append(
            {
                "rec": self._rec_seq,
                "t": t,
                "kind": "credit_transfer",
                "xfer_seq": tr.seq,
                "src": src,
                "dst": dst,
                "amount": amount,
                "reason": reason,
                "ref": ref,
                "bal": self.ledger.snapshot(),
                "total": self.ledger.total(),
            }
        )

    def schedule(self, t: int, kind: str, **data: Any) -> None:
        self._sched_seq += 1
        heapq.heappush(self.heap, (t, self._sched_seq, kind, data))

    # -- 运行入口 -----------------------------------------------------------

    def run(self) -> Trace:
        sc = self.sc
        for req in sc.requests:
            self.requests[req.rid] = RequestRT(spec=req, rid=req.rid)
            self.schedule(req.arrive_at, "req_arrive", rid=req.rid)
        if sc.strategy == "sliced" and sc.slice_period <= sc.horizon:
            self.schedule(sc.slice_period, "slice_tick")
        if sc.detect_interval > 0:
            self.schedule(sc.detect_interval, "detect_tick")

        while self.heap:
            t, _seq, kind, data = heapq.heappop(self.heap)
            if t > sc.horizon:
                self.now = sc.horizon
                if not self._all_settled():
                    self.status = RunStatus.TIMEOUT.value
                self.stop_time = sc.horizon
                break
            self.now = t
            self._dispatch(kind, data)
            if self._deadlock_stop:
                self.stop_time = t
                break
            self.pump()
            self._check_invariants()
            self._detect()
            if self.status == RunStatus.DEADLOCKED.value:
                self.stop_time = t
                break
            if self._all_settled():
                self.status = RunStatus.COMPLETED.value
                self.stop_time = t
                break
        else:
            if not self._all_settled():
                self._check_invariants()
                self._detect()
                if self.status != RunStatus.DEADLOCKED.value:
                    self.status = (
                        RunStatus.TIMEOUT.value
                        if self.now >= sc.horizon
                        else RunStatus.STALLED.value
                    )
            self.stop_time = self.now

        return self._build_trace()

    def _dispatch(self, kind: str, data: dict[str, Any]) -> None:
        handler = getattr(self, f"_on_{kind}", None)
        if handler is None:
            raise RuntimeError(f"unknown event kind: {kind}")
        handler(**data)

    def _build_trace(self) -> Trace:
        request_results: dict[str, dict[str, Any]] = {}
        for rid, rt in self.requests.items():
            request_results[rid] = {
                "rid": rid,
                "budget": rt.spec.budget,
                "root_service": rt.spec.root.service,
                "status": rt.status,
                "terminal": rt.terminal,
                "admitted_at": rt.admitted_at,
                "settled_at": rt.settled_at,
                "arrive_at": rt.spec.arrive_at,
                "cancel_at": rt.spec.cancel_at,
            }
        return Trace(
            scenario_name=self.sc.name,
            strategy=self.sc.strategy,
            capacity=self.sc.capacity,
            params={
                "capacity": self.sc.capacity,
                "strategy": self.sc.strategy,
                "slice_period": self.sc.slice_period,
                "slice_batch": self.sc.slice_batch,
                "horizon": self.sc.horizon,
                "detect_interval": self.sc.detect_interval,
                "deadlock_policy": self.sc.deadlock_policy,
                "break_drain": self.sc.break_drain,
                "deadlock_grace": self.sc.deadlock_grace,
                "request_count": len(self.sc.requests),
            },
            events=self.events,
            status=self.status,
            stop_time=self.stop_time,
            final_balances=self.ledger.snapshot(),
            deadlocks=self.deadlocks,
            request_results=request_results,
            invariants_violations=self.violations,
        )

    # -- 工具 ---------------------------------------------------------------

    def _all_settled(self) -> bool:
        return all(rt.status == "settled" for rt in self.requests.values())

    def _make_node(
        self,
        nid: str,
        req_id: str,
        spec: CallSpec,
        parent_nid: Optional[str],
        depth: int,
        generation: int = 1,
    ) -> CallNode:
        self._node_seq += 1
        node = CallNode(
            nid=nid, req_id=req_id, spec=spec, service=spec.service,
            depth=depth, parent_nid=parent_nid, create_seq=self._node_seq,
            generation=generation,
        )
        self.nodes[nid] = node
        return node

    def _check_invariants(self) -> None:
        for violation in self.ledger.check_conservation():
            rec = {"t": self.now, "violation": violation}
            self.violations.append(rec)
            self.emit("invariant_violation", **rec)
        for aid, att in self.attempts.items():
            bal = self.ledger.balance(held_bucket(aid))
            active_hold = att.loan_id is not None and att.state in (
                AttemptState.RUNNING, AttemptState.CANCELING
            )
            if active_hold:
                if bal != att.cost:
                    msg = (
                        f"held bucket {held_bucket(aid)} balance {bal} != cost "
                        f"{att.cost} while attempt {aid} is {att.state.value}"
                    )
                    self.violations.append({"t": self.now, "violation": msg})
                    self.emit("invariant_violation", violation=msg)
            elif bal != 0:
                msg = (
                    f"held bucket {held_bucket(aid)} has balance {bal} but attempt "
                    f"{aid} is {att.state.value} (no active hold)"
                )
                self.violations.append({"t": self.now, "violation": msg})
                self.emit("invariant_violation", violation=msg)

    # -- 事件：请求到达 / 准入 ---------------------------------------------

    def _on_req_arrive(self, rid: str) -> None:
        rt = self.requests[rid]
        req = rt.spec
        self.emit(
            "request_arrived", rid=rid, budget=req.budget,
            root_service=req.root.service, arrive_at=req.arrive_at,
        )
        if req.cancel_at is not None:
            self.schedule(req.cancel_at, "cancel_request", rid=rid)
        if self.ledger.balance("pool") >= req.budget:
            self._admit(rt, self.now)
        else:
            rt.status = "waiting_admission"
            self.admission_queue.append(rid)
            self.emit(
                "admission_waiting", rid=rid, need=req.budget,
                pool_free=self.ledger.balance("pool"),
                admission_queue=list(self.admission_queue),
            )

    def _admit(self, rt: RequestRT, t: int) -> None:
        req = rt.spec
        lb = lease_bucket(rt.rid)
        self.move(t, "pool", lb, req.budget, "lease_granted", ref=rt.rid)
        rt.status = "active"
        rt.lease = lb
        rt.admitted_at = t
        root_nid = f"{rt.rid}/root"
        self._make_node(root_nid, rt.rid, req.root, None, 0)
        rt.root_nid = root_nid
        self.emit(
            "lease_granted", rid=rt.rid, budget=req.budget, lease=lb,
            root_nid=root_nid,
        )
        self.emit(
            "call_spawned", nid=root_nid, rid=rt.rid, service=req.root.service,
            depth=0, parent=None,
        )
        self.schedule(t, "acquire_request", nid=root_nid)

    def _pump_admission(self, t: int) -> None:
        while self.admission_queue:
            rid = self.admission_queue[0]
            rt = self.requests[rid]
            if rt.status != "waiting_admission":
                self.admission_queue.popleft()
                continue
            if self.ledger.balance("pool") >= rt.spec.budget:
                self.admission_queue.popleft()
                self._admit(rt, t)
            else:
                break

    # -- 事件：额度获取 -----------------------------------------------------

    def _on_acquire_request(self, nid: str) -> None:
        node = self.nodes[nid]
        if node.settled:
            return
        # 取消信号先于本次获取到达：没有任何额度被占用，直接取消结算
        if node.cancel_requested and node.current is None:
            self._settle_node(nid, self.now, Outcome.CANCELLED)
            return
        self._start_attempt(node, self.now)

    def _start_attempt(self, node: CallNode, t: int) -> Attempt:
        node.attempt_no += 1
        aid = f"{node.nid}#a{node.attempt_no}"
        att = Attempt(
            aid=aid, node_nid=node.nid, req_id=node.req_id,
            service=node.service, cost=node.spec.cost,
            attempt_no=node.attempt_no,
            state=AttemptState.ACQUIRE_WAIT, acquire_requested_at=t,
        )
        self.attempts[aid] = att
        node.current = att
        self.requests[node.req_id].open_attempts.add(aid)
        self.emit(
            "acquire_requested", aid=aid, nid=node.nid, rid=node.req_id,
            service=node.service, cost=att.cost, attempt_no=att.attempt_no,
        )
        self._try_grant(att, t)
        return att

    def _try_grant(self, att: Attempt, t: int) -> None:
        lb = lease_bucket(att.req_id)
        if self.ledger.balance(lb) >= att.cost:
            self._grant(att, t)
            return
        att.state = AttemptState.ACQUIRE_WAIT
        att.queued_at = t
        q = self.lease_waits.setdefault(lb, deque())
        if att.aid not in q:
            q.append(att.aid)
        self.emit(
            "acquire_waiting", aid=att.aid, nid=att.node_nid, lease=lb,
            need=att.cost, lease_free=self.ledger.balance(lb), queue_len=len(q),
        )

    def _grant(self, att: Attempt, t: int) -> None:
        node = self.nodes[att.node_nid]
        lb = lease_bucket(att.req_id)
        loan_id = f"loan:{att.aid}"
        loan = Loan(
            loan_id=loan_id, aid=att.aid, nid=att.node_nid,
            req_id=att.req_id, amount=att.cost, dest=lb,
        )
        self.loans[loan_id] = loan
        att.loan_id = loan_id
        att.state = AttemptState.RUNNING
        att.granted_at = t
        att.started_at = t
        q = self.lease_waits.get(lb)
        if q is not None and att.aid in q:
            try:
                q.remove(att.aid)
            except ValueError:
                pass
        self.move(t, lb, held_bucket(att.aid), att.cost, "loan_granted", ref=loan_id)
        self.channel.on_grant(self, loan)
        self.emit(
            "quota_granted", aid=att.aid, nid=att.node_nid, loan=loan_id,
            amount=att.cost, attempt_no=att.attempt_no,
            wait_ticks=att.granted_at - att.acquire_requested_at,
        )
        self._dispatch_call(node, att, t)

    def pump(self) -> None:
        """按租约 FIFO 队列尝试发放等待中的额度（队首阻塞式严格 FIFO）。"""
        for lb in list(self.lease_waits.keys()):
            q = self.lease_waits[lb]
            while q:
                aid = q[0]
                att = self.attempts.get(aid)
                if att is None or att.state != AttemptState.ACQUIRE_WAIT:
                    q.popleft()
                    continue
                if self.ledger.balance(lb) >= att.cost:
                    q.popleft()
                    self._grant(att, self.now)
                else:
                    break

    # -- 调用派发与完成 -----------------------------------------------------

    def _dispatch_call(self, node: CallNode, att: Attempt, t: int) -> None:
        spec = node.spec
        self.emit(
            "rpc_dispatched", aid=att.aid, nid=node.nid, service=spec.service,
            attempt_no=att.attempt_no, child_count=len(spec.children),
        )
        if spec.children:
            node.pending_children = set()
            node.children = []
            for i, child_spec in enumerate(spec.children):
                if node.generation > 1:
                    cnid = f"{node.nid}/r{node.generation}/{i}"
                else:
                    cnid = f"{node.nid}/{i}"
                cnode = self._make_node(
                    cnid, node.req_id, child_spec, node.nid, node.depth + 1,
                )
                node.children.append(cnid)
                node.pending_children.add(cnid)
                self.schedule(t, "acquire_request", nid=cnid)
        else:
            self.schedule(t + spec.duration, "attempt_outcome", aid=att.aid)

    def _on_attempt_outcome(self, aid: str) -> None:
        att = self.attempts[aid]
        node = self.nodes[att.node_nid]
        if att.state != AttemptState.RUNNING:
            self.emit("stale_outcome_ignored", aid=aid, state=att.state.value)
            return
        if node.settled:
            return
        t = self.now
        if att.attempt_no in node.spec.fail_attempts:
            outcome = Outcome.FAILED
        elif node.child_failure is not None:
            outcome = node.child_failure
        else:
            outcome = Outcome.SUCCESS
        self.emit(
            "attempt_outcome", aid=aid, nid=node.nid, service=node.service,
            attempt_no=att.attempt_no, outcome=outcome.value,
        )
        self._exit_attempt(att, t, outcome)

        if outcome == Outcome.FAILED and att.attempt_no <= node.spec.retries:
            self.emit(
                "retry_scheduled", nid=node.nid, aid=aid,
                next_attempt=att.attempt_no + 1,
                backoff=node.spec.retry_backoff,
                retries_left=node.spec.retries - att.attempt_no,
            )
            self.schedule(t + node.spec.retry_backoff, "retry_start", nid=node.nid)
        else:
            self._settle_node(node.nid, t, outcome)

    def _on_retry_start(self, nid: str) -> None:
        node = self.nodes[nid]
        if node.settled:
            return
        t = self.now
        if node.cancel_requested:
            self.emit("retry_cancelled", nid=nid)
            self._settle_node(nid, t, Outcome.CANCELLED)
            return
        if node.spec.children:
            # 内部节点重试：重新执行处理器并重新生成整棵子树
            node.generation += 1
            node.pending_children = set()
            node.children = []
        self.emit("retry_started", nid=nid, next_attempt=node.attempt_no + 1)
        self._start_attempt(node, t)

    def _exit_attempt(self, att: Attempt, t: int, outcome: Outcome) -> None:
        """尝试真实退出：状态落定并经归还通道还款（取消路径也只在此刻还款）。"""
        node = self.nodes[att.node_nid]
        att.outcome = outcome
        att.state = AttemptState.EXITED
        loan = self.loans.get(att.loan_id) if att.loan_id else None
        if loan is not None:
            self.channel.repay(self, loan, t)
        self.requests[node.req_id].open_attempts.discard(att.aid)
        node.current = None
        self.emit(
            "attempt_exited", aid=att.aid, nid=node.nid, service=node.service,
            outcome=outcome.value, attempt_no=att.attempt_no,
        )

    def _settle_node(self, nid: str, t: int, outcome: Outcome) -> None:
        node = self.nodes[nid]
        if node.settled:
            return
        node.settled = True
        node.terminal_outcome = outcome
        self.emit(
            "node_settled", nid=nid, rid=node.req_id, service=node.service,
            outcome=outcome.value, depth=node.depth,
        )
        parent_nid = node.parent_nid
        if parent_nid is not None:
            parent = self.nodes[parent_nid]
            parent.pending_children.discard(nid)
            if outcome != Outcome.SUCCESS:
                # 子树最终失败/取消向上聚合；若父已在取消排空则由其 drain 处理
                parent.child_failure = outcome
            if not parent.pending_children:
                patt = parent.current
                if (
                    patt is not None
                    and patt.state == AttemptState.RUNNING
                    and not parent.outcome_scheduled
                ):
                    parent.outcome_scheduled = True
                    self.schedule(
                        t + parent.spec.duration, "attempt_outcome", aid=patt.aid
                    )
        else:
            rt = self.requests[node.req_id]
            rt.terminal = outcome.value
            self.emit(
                "request_root_settled", rid=node.req_id, outcome=outcome.value,
            )
        self._maybe_close_request(node.req_id, t)

    def _maybe_close_request(self, rid: str, t: int) -> None:
        rt = self.requests[rid]
        if rt.status != "active" or rt.root_nid is None:
            return
        root = self.nodes.get(rt.root_nid)
        if root is None or not root.settled:
            return
        if rt.open_attempts:
            # 仍有调用（含取消排空中的调用）未真实退出
            return
        if self.ledger.balance(transit_bucket(rid)) != 0:
            # 分时归还的中转额度尚未切片入账
            return
        lb = lease_bucket(rid)
        bal = self.ledger.balance(lb)
        if bal != rt.spec.budget:
            msg = (
                f"request {rid} lease balance {bal} != budget "
                f"{rt.spec.budget} at close"
            )
            self.violations.append({"t": t, "violation": msg})
            self.emit("invariant_violation", violation=msg)
        if bal > 0:
            self.move(t, lb, "pool", bal, "lease_returned", ref=rid)
        rt.status = "settled"
        rt.settled_at = t
        self.emit(
            "request_settled", rid=rid, terminal=rt.terminal,
            settled_at=t, lease_returned=bal,
        )
        self._pump_admission(t)

    # -- 取消 ---------------------------------------------------------------

    def _on_cancel_request(self, rid: str) -> None:
        rt = self.requests[rid]
        if rt.status == "waiting_admission":
            try:
                self.admission_queue.remove(rid)
            except ValueError:
                pass
            rt.status = "settled"
            rt.terminal = "cancelled_while_waiting_admission"
            rt.settled_at = self.now
            self.emit(
                "request_cancelled_waiting_admission", rid=rid, at=self.now,
            )
            return
        if rt.status == "settled":
            self.emit("cancel_ignored_settled", rid=rid)
            return
        rt.cancel_requested = True
        self.emit("parent_cancel", rid=rid, at=self.now)
        if rt.root_nid is not None:
            self._cancel_node(rt.root_nid, self.now, reason="parent_cancel")

    def _cancel_node(self, nid: str, t: int, reason: str = "parent_cancel") -> None:
        """传播取消信号。正确实现：不立即释放 RUNNING 尝试的额度。"""
        node = self.nodes[nid]
        if node.settled or node.cancel_requested:
            return
        node.cancel_requested = True
        self.emit(
            "cancel_signaled", nid=nid, rid=node.req_id, service=node.service,
            reason=reason,
        )
        att = node.current
        if att is not None and att.state == AttemptState.ACQUIRE_WAIT:
            q = self.lease_waits.get(lease_bucket(node.req_id))
            if q is not None and att.aid in q:
                try:
                    q.remove(att.aid)
                except ValueError:
                    pass
            att.state = AttemptState.EXITED
            att.outcome = Outcome.CANCELLED
            self.requests[node.req_id].open_attempts.discard(att.aid)
            node.current = None
            self.emit(
                "attempt_exited", aid=att.aid, nid=nid,
                outcome="cancelled", mode="queued_cancel",
            )
            self._settle_node(nid, t, Outcome.CANCELLED)
        elif att is not None and att.state == AttemptState.RUNNING:
            att.state = AttemptState.CANCELING
            att.drain_at = t
            self.emit(
                "attempt_canceling", aid=att.aid, nid=nid, service=node.service,
                drain_duration=node.spec.drain_duration, held_cost=att.cost,
                note="credits remain held until drain_exit",
            )
            if not node.drain_scheduled:
                node.drain_scheduled = True
                self.schedule(t + node.spec.drain_duration, "drain_exit", aid=att.aid)
        # 向当前代全部子节点传播（已结算者自行 no-op）
        for cnid in list(node.children):
            child = self.nodes.get(cnid)
            if child is not None and not child.settled:
                self._cancel_node(cnid, t, reason=reason)

    def _on_drain_exit(self, aid: str) -> None:
        att = self.attempts[aid]
        node = self.nodes[att.node_nid]
        if att.state != AttemptState.CANCELING:
            self.emit("stale_drain_ignored", aid=aid, state=att.state.value)
            return
        t = self.now
        att.drain_exit_at = t
        self.emit(
            "drain_completed", aid=aid, nid=node.nid, service=node.service,
            drain_ticks=t - (att.drain_at if att.drain_at is not None else t),
        )
        self._exit_attempt(att, t, Outcome.CANCELLED)
        self._settle_node(node.nid, t, Outcome.CANCELLED)

    # -- 切片 / 检测 tick ---------------------------------------------------

    def _on_slice_tick(self) -> None:
        self.channel.tick(self, self.now)
        # 切片入账可能使在途请求满足关闭条件（中转清零、根已结算）
        for rt in self.requests.values():
            if rt.status == "active":
                self._maybe_close_request(rt.rid, self.now)
        nxt = self.now + self.sc.slice_period
        if nxt <= self.sc.horizon:
            self.schedule(nxt, "slice_tick")

    def _on_detect_tick(self) -> None:
        wg = WaitGraph.from_engine(self)
        self.emit(
            "deadlock_check",
            cycles=[wg.describe_cycle(c) for c in wg.cycles()],
            node_count=len(self.nodes),
        )
        nxt = self.now + self.sc.detect_interval
        if nxt <= self.sc.horizon:
            self.schedule(nxt, "detect_tick")

    # -- 死锁检测与处置 -----------------------------------------------------

    def _detect(self) -> None:
        wg = WaitGraph.from_engine(self)
        cycles = wg.cycles()
        for cyc in cycles:
            sig = "->".join(cyc)
            if sig in self.reported_cycles:
                continue
            first = self.cycle_first_seen.setdefault(sig, self.now)
            stall = self.now - self.last_progress_t
            age = self.now - first
            desc = wg.describe_cycle(cyc)
            # grace=0：环一旦形成立即宣告（最小僵局见证场景）。
            # grace>0：要求环持续存在且额度零进展达到宽限 tick 数，
            # 以避免把“并行扇出中即将被叶子归还打破”的瞬时等待环误报为僵局。
            if self.sc.deadlock_grace > 0 and stall < self.sc.deadlock_grace:
                self.emit(
                    "deadlock_cycle_observed", signature=sig, age=age,
                    stall_ticks=stall, grace=self.sc.deadlock_grace, **desc,
                )
                continue
            self.reported_cycles.add(sig)
            all_cycle_descs = [wg.describe_cycle(c) for c in cycles]
            record = {
                "t": self.now, "signature": sig, "stall_ticks": stall,
                **desc, "all_cycles": all_cycle_descs,
            }
            self.deadlocks.append(record)
            self.emit(
                "deadlock_detected", signature=sig, stall_ticks=stall,
                all_cycles_services=[c["services"] for c in all_cycle_descs],
                **desc,
            )
            if self.sc.deadlock_policy == "report":
                self.status = RunStatus.DEADLOCKED.value
                self._deadlock_stop = True
                return
            if sig not in self.broken_cycles:
                self.broken_cycles.add(sig)
                victim = self._choose_victim(cyc)
                if victim is not None:
                    self.emit(
                        "deadlock_break", signature=sig, cycle=desc,
                        victim=victim, victim_service=self.nodes[victim].service,
                        break_drain=self.sc.break_drain,
                    )
                    # 破环：对最年轻的在途持有节点发起取消，仍走排空语义
                    self._cancel_node(victim, self.now, reason="deadlock_break")
                else:
                    self.emit(
                        "deadlock_break_skipped", signature=sig,
                        reason="all_cycle_holders_draining",
                    )

    def _choose_victim(self, cyc: tuple[str, ...]) -> Optional[str]:
        candidates: list[tuple[int, str]] = []
        for nid in cyc:
            node = self.nodes.get(nid)
            if node is None or node.current is None:
                continue
            if node.current.state == AttemptState.RUNNING:
                candidates.append((node.create_seq, nid))
        if not candidates:
            return None
        candidates.sort()
        return candidates[-1][1]


class NaiveCancelEngine(Engine):
    """对照实现（故意保留的错误语义）。

    父请求取消时**立即**把整棵树的在途尝试标记为已退出并释放全部额度，
    不经过 CANCELING/drain，也不等待下游真实结束。账本总额仍然守恒
    （转账本身合法），但“持有额度 ↔ 调用仍在途”的语义不变量被破坏：
    协调器会在取消信号时刻就宣布请求结束，而下游调用在脚本时间线上
    仍占着资源。测试用它与正确引擎做行为对照。
    """

    def _cancel_node(self, nid: str, t: int, reason: str = "parent_cancel") -> None:  # type: ignore[override]
        node = self.nodes[nid]
        if node.settled or node.cancel_requested:
            return
        node.cancel_requested = True
        self.emit("cancel_signaled", nid=nid, rid=node.req_id, service=node.service,
                  reason=reason, naive_immediate=True)
        att = node.current
        if att is not None:
            if att.state == AttemptState.ACQUIRE_WAIT:
                q = self.lease_waits.get(lease_bucket(node.req_id))
                if q is not None and att.aid in q:
                    try:
                        q.remove(att.aid)
                    except ValueError:
                        pass
            loan = self.loans.get(att.loan_id) if att.loan_id else None
            if loan is not None:
                self.move(
                    t, held_bucket(att.aid), loan.dest, loan.amount,
                    "naive_cancel_immediate_release", ref=loan.loan_id,
                )
                self.emit(
                    "credit_returned", loan=loan.loan_id, attempt=att.aid,
                    amount=loan.amount, dest=loan.dest, mode="naive_immediate",
                )
            att.state = AttemptState.EXITED
            att.outcome = Outcome.CANCELLED
            self.requests[node.req_id].open_attempts.discard(att.aid)
            node.current = None
            self.emit(
                "attempt_exited", aid=att.aid, nid=nid, outcome="cancelled",
                mode="naive_immediate",
            )
        self._settle_node(nid, t, Outcome.CANCELLED)
        for cnid in list(node.children):
            child = self.nodes.get(cnid)
            if child is not None and not child.settled:
                self._cancel_node(cnid, t, reason=reason)


def run_scenario(scenario: Scenario, engine_cls: type[Engine] = Engine) -> Trace:
    """便捷入口：运行一个场景并返回轨迹。"""
    return engine_cls(scenario).run()
