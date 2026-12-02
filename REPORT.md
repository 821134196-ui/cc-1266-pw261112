# 多服务 RPC 并发协调器 —— 设计、确定性证明与僵局顺序报告

> 版本 1.0.0 ｜ 仅依赖 Python 3.11 标准库 ｜ 工作目录 `/workspace`
> 配套文档：[`README.md`](README.md)（用法与架构）｜ 证据产物：[`artifacts/`](artifacts/)

## 0. 结论摘要

本项目交付了一个可执行的多服务 RPC 并发协调内核，并用**确定性事件回放**
对"额度守恒"给出了独立于引擎实现的机器证明，同时对共享服务目录中的
**可形成僵局的服务顺序**完成了静态枚举、预算区间推导与最小见证回放确认。

对原始任务七项要求的覆盖：

| 任务要求 | 实现载体 | 证据 |
|---|---|---|
| 父请求并行调用下游 | 调用树同刻 fanout、事件堆并行调度 | `test_engine_semantics.TestFanout`；`fanout_basic` 轨迹 6 次授予、3 个顶层兄弟 `acquire_requested` 均在 t=0 |
| 未使用额度借给后代、贷款可追溯、归还到借出方 | `pool→lease:<rid>→held:<aid>` 桶模型 + `Loan` 记录 + FIFO 租约等待队列 | `TestLendingQueue`：等待时序 (t0,wait0)/(t1,wait1)/(t2,wait2)，4 笔贷款全额结清 |
| 失败重试重新拿额度（不携带额度） | 失败 outcome → 先 `_exit_attempt` 还款 → backoff → 新 attempt/新 aid 重新获取 | `TestRetryReacquire`：attempt_no=[1,2,3]，两笔失败还款时刻 ≤ 下一次获取；`retry_reacquire` 矩阵行 |
| 取消是信号而非释放，等待所有后代真实退出 | `CANCELING` 排空状态机；请求关闭四条件；`NaiveCancelEngine` 错误对照 | `TestCancelDrain` 3 用例：cancel t2 → 子还款 t4/t6、请求结算 t4/t6；朴素实现 t2 即结束（错误） |
| 共享池嵌套调用与反向调用 | 递归调用树 + 重试代子树重建；服务图环枚举 + 运行时 WFG | 8 个服务环（含 3 个反向二元环）双策略见证全部 `deadlocked` 且 WFG 同构 |
| 比较预留返回通道 vs 分时归还 | `ReservedReturnChannel` / `TimeSlicedReturnChannel` 同接口对照跑批 | `artifacts/comparison.md` 18 行矩阵 + 18 组确定性 hash |
| 确定性回放证明守恒 + 报告僵局顺序 | 三层回放校验 + canonical hash；`enumerate_service_orders` + 见证确认 | 32 单测 OK；18 轨迹回放 0 失配；200 次 fuzz 0 失败；8 环 + 8 链见证确认 |

**核心定量结论**

1. **守恒**：全部 18 条功能矩阵轨迹、24 个僵局/链见证、32 个测试与
   200 次 CLI 随机运行（另有测试内 80 次随机 + 20 次强制破环）中，
   账本总额恒等于容量，逐事件快照零失配，引擎自检零违规；
   所有 `completed` 轨迹终态恰为 `{"pool": <capacity>}`。
2. **确定性**：9 个场景 × 2 策略共 18 组重跑 canonical hash 两两一致
   （`artifacts/comparison.md` 末表）；`run.py` 固定 `PYTHONHASHSEED=0`。
3. **通道对比**：预留返回通道在全部 9 个场景的结束时刻不晚于分时归还，
   取额等待合计更低（典型 fanout：等待合计 6 vs 12、最大等待 3 vs 6），
   且无 `transit` 中转存量；分时归还产生 1–2 单位中转峰值并把归还延迟
   传导为排队或尾延迟（cancel_drain 结算 t4→t8，multi_request t5→t10）。
   但对**纯环形硬僵局**，两种通道都在 t=0 即死锁——归还通道设计只影响
   "归还滞后型"周转，不解决循环等待。
4. **僵局顺序**：示例服务目录（16 条调用边）在预算 3、环长 ≤6 下枚举到
   **8 个规范服务环**与 **52 条超深链**；8 个环各以 `B=S` 最小见证在
   reserved/sliced 下全部回放确认死锁（16/16），前 8 条链见证全部确认
   （8/8）。`break` 策略可确定性抢占最年轻持有节点、经排空取消破环并
   恢复完成，终态额度全部回池。

---

## 1. 系统架构

```
                         ┌──────────────────────────────────────────────┐
                         │                  run.py (CLI)                 │
                         │ list / run / replay / deadlocks / compare /   │
                         │ all / fuzz          （启动即固定 HASHSEED=0）  │
                         └───────────────┬──────────────────────────────┘
                                         │
        ┌────────────────────────────────┼────────────────────────────────┐
        ▼                                ▼                                ▼
 coordinator/scenarios.py      coordinator/compare.py          coordinator/replay.py
 9 个内置场景 + 服务目录边       指标采集 / 矩阵 / 僵局分析        独立重放账本、快照比对、
 环/链见证构造 + 随机生成器       / 产物写出 artifacts/            贷款生命周期、hash 确定性
        │                                │                                ▲
        ▼                                ▼                                │ 只读 Trace
 coordinator/model.py          coordinator/engine.py                     │
 Scenario/CallSpec/RequestSpec  ┌────────────────────────────────────┐    │
 Trace(events, hash, 结果)      │ DES 事件堆 (time,sched_seq,kind,data)│    │
 Attempt/Node/Request 状态      │  请求准入 → 获取 → 授予 → 派发 RPC   │────┘
                                │  结果/重试/取消排空/退出还款         │
                                │  检测 WFG → report / break          │
                                │  每事件 _check_invariants           │
                                └──────────┬─────────────────────────┘
                                           │ 只允许经
                                           ▼
                                coordinator/ledger.py
                     Ledger.transfer() 唯一余额变更入口
                     桶: pool / lease:<rid> / held:<aid> / transit:<rid>
                                ▲
                                │ 两种归还通道（engine 内可插拔）
                    ReservedReturnChannel   TimeSlicedReturnChannel
                    （授予即预留车道，       （held→transit FIFO，
                      退出同事件原子归还）     slice tick 分批入账）
                                ▲
                                │ 静态分析
                     coordinator/deadlock.py
                     服务图 DFS 环/链枚举 + 预算公式；WaitGraph 运行时环
```

**确定性事件循环**（`Engine.run`）：事件堆按 `(time, sched_seq)` 排序，
`sched_seq` 全局单调递增；逻辑时钟为整数 tick，无墙钟、无线程、无随机数
（随机场景的随机性来自固定种子的 `random.Random`）。同一时刻事件的处理顺序
由调度序号唯一确定；所有顺序敏感结构使用 `deque`、插入序 dict 或 sorted。
每个事件 `emit` 时附上账本当前非零桶快照 `bal` 与总额 `total`，
`Trace.canonical_json()` 用 `sort_keys + 紧凑分隔符 + ensure_ascii=False`
序列化，SHA-256 前 16 位作为轨迹 hash。

## 2. 额度模型：层级借贷与唯一转移入口

### 2.1 桶账本

总额 `capacity` 恒定，分布在四类桶中：

- `pool`：共享池空闲额度。请求准入时整笔 `B` 从 `pool` 划入 `lease:<rid>`；
  请求关闭时租约剩余（应恰为 `B`）划回 `pool`。
- `lease:<rid>`：父请求预算租约中**尚未借出**的额度。父请求根帧与所有后代
  的贷款都从该桶支取、还款都回到该桶——"借给后代"就是同一租约内的贷款，
  借出方始终是父请求，贷款边带 `Loan(loan_id, aid, nid, req_id, amount, dest)`。
- `held:<aid>`：某个尝试在 `RUNNING/CANCELING` 期间占用的贷款。
  一个尝试恰好一笔授予（`loan_granted`），退出时全额转出。
- `transit:<rid>`：仅分时归还通道使用的中转桶。

`Ledger.transfer` 是唯一的余额变更入口，拒绝余额不足、同桶转移、非正金额，
每次转移后执行 `check_conservation`（总额 == capacity、各桶非负），
并追加不可变 `Transfer` 记录。引擎的 `move()` 在此之上额外发出
`credit_transfer` 轨迹事件（含 `xfer_seq`、原因、引用与转移后快照），
并更新 `last_progress_t`（僵局宽限的"额度进展"时钟）。

### 2.2 一次请求的额度生命周期

```
req_arrive
  └─ 准入 _admit:  pool ──B──▶ lease:<rid>          （发 lease_granted）
       └─ 根节点 acquire_request → _try_grant
            ├─ 余额足: lease ──cost──▶ held:<root#a1> （Loan + quota_granted + 派发）
            └─ 余额不足: 入 lease_waits[lease] FIFO，发 acquire_waiting
                 └─ 每次还款/切片入账后 pump() 按队首 FIFO 授予
  （后代节点同构：每个 CallNode 的每次 attempt 独立获取/归还）
尝试结束（成功/失败/取消排空）:
  _exit_attempt → channel.repay
     reserved: held ──cost──▶ lease        （同事件；return_lane 释放）
     sliced:   held ──cost──▶ transit     （FIFO 入队；return_deferred）
                每个 slice_tick: transit 至多 batch 笔 ──▶ lease
失败且可重试: _exit_attempt 完成后才 schedule retry_start（backoff）
     → 新 attempt_no、新 aid（<nid>#a<n>）→ 重新 _try_grant
请求关闭 _maybe_close_request 四条件全部满足:
     root 已 settled 且 open_attempts 为空 且 transit:<rid> 余额为 0
     且 lease:<rid> 余额 == B
  → lease ──B──▶ pool，发 request_settled，泵 admission_queue
```

关键不变量（引擎每事件后 `_check_invariants`）：

1. `Σ bal == capacity` 且每个桶余额 ≥ 0；
2. 每个 `held:<aid>` 的余额等于该尝试当前贷款额（尝试存在且未退出）；
3. 已退出尝试不再持有 `held` 余额；`CANCELING` 尝试的 held 余额与
   排空状态一致（取消信号不触发任何转移）。

## 3. 确定性回放证明（三层）

证明代码在 `coordinator/replay.py`，CLI 为 `python3 run.py replay --trace <file>`。
回放器**不导入引擎运行状态**，只读取轨迹 JSON 中的事件流。

**第一层：转移重放 + 逐事件快照比对。** 用初始 `{"pool": capacity}` 的全新
`Ledger` 依次重放每个 `credit_transfer`；对轨迹中**每一个事件**，把事件携带的
`bal` 归一化（丢弃零桶）后与重放账本快照比对。任何不一致都记入
`snapshot_mismatches` 与 `errors`。由于引擎的 `bal` 快照来自同一账本，
这一层证明"轨迹记录的每个瞬间都满足同一套转移规则"。

**第二层：终态与总额闭包。** 重放终态必须等于轨迹 `final_balances`；
`check_conservation` 必须无违规；当 `status=="completed"` 时，终态必须
**恰好**是 `{"pool": capacity}`——即所有额度在请求结算后回到共享池，
不存在泄漏在 lease/held/transit 中的余额。

**第三层：贷款生命周期核对。** 按 `held:<aid>` 桶汇总流入/流出/授予次数：

- 凡出现在 `attempt_exited` 中的尝试且有 held 桶（即曾获贷）：
  必须恰好 1 笔 `reason=="loan_granted"`，且流入 == 流出
  （reserved 一笔直还；sliced 为 held→transit 与 transit→lease 两跳，
  按 held 桶口径仍是一进一出）；
- 排队中被取消、从未获贷的尝试没有 held 桶，不计贷款（正确行为：无贷可还）；
- 轨迹结束时仍未退出的尝试（僵局/超时截断）其贷款合法地仍在持有，
  计入 `outstanding` 作为未决证据，**不算**守恒错误。

此外 `determinism_check` 对同一规格多次运行比对 canonical hash 与事件数，
构成"回放可信"的前提：轨迹本身可复现。

### 3.1 实际验证结果（本次交付时重新执行）

| 验证 | 命令 | 结果 |
|---|---|---|
| 单元/语义/回放/僵局/模糊测试 | `python3 -m unittest discover -s tests` | **Ran 32 tests in 30.1s — OK** |
| 全量产物 + 总体验证 | `python3 run.py all` | `summary.json` 全 `true`，打印 **总体验证: ✅ 全部通过** |
| 随机 fuzz | `python3 run.py fuzz --seeds 100` | **200 次运行（100 种子 × 2 策略），失败 0**，重跑 hash 全一致 |
| 矩阵回放 | `artifacts/comparison.json` 18 行 | `replay_ok` 全 ✅，`invariant_violations` 全 0，`final_total` 全 == capacity |
| 轨迹落盘回放 | `artifacts/traces/trace_*.json` 18 条 | `all_traces_replay_ok: true` |
| 确定性重跑 | 矩阵末表 18 组 | `determinism_all_identical: true`（每组两次 hash 相同） |
| 僵局见证 | `run_deadlock_analysis` | 8 环 × 2 策略 = 16/16 CONFIRMED；8 链 8/8 CONFIRMED |

实例：`trace_cancel_drain_reserved.json`（取消排空场景）的回放报告原文要点：

```json
{ "ok": true, "conservation_ok": true, "events": 50, "transfers": 8,
  "capacity": 4, "final_total": 4, "final_balances": {"pool": 4},
  "snapshot_mismatches": 0,
  "loan_check": { "checked_loans": 3, "fully_repaid": 3, "outstanding": [], "errors": [] },
  "closure_errors": [], "trace_hash": "9ef8cacbe7b49e15", "status": "completed" }
```

僵局截断轨迹 `trace_deadlock_reverse_AB_reserved.json`（capacity=2）：

```json
{ "ok": true, "events": 17, "transfers": 3, "snapshot_mismatches": 0,
  "final_balances": { "held:W/root#a1": 1, "held:W/root/0#a1": 1 },
  "loan_check": { "checked_loans": 2, "fully_repaid": 0,
    "outstanding": [ {"attempt":"W/root#a1","held":1},
                     {"attempt":"W/root/0#a1","held":1} ], "errors": [] },
  "status": "deadlocked", "trace_hash": "3e3e596247a1f838" }
```

这正体现了证明的区分度：**僵局轨迹的守恒同样成立**——两个在途帧合法持有
全部 2 单位额度，第三个闭合重入帧在排队；回放器把未退出贷款列为
`outstanding` 而非误报泄漏。

## 4. 关键语义的事件级证据

### 4.1 并行 fanout 与预算紧张时的 FIFO 借贷

`fanout_basic`：capacity=6、请求预算 B=3；gateway 根帧（cost1）在 t0 获贷后
并行派发三个顶层下游 user / order / shipping；order 又在同刻并行派发
inventory / payment。测试断言三个顶层兄弟的 `acquire_requested` 事件
`nid ∈ {R1/root/0, R1/root/1, R1/root/2}` 的时刻**全部为 t=0**
（并行发起，而非串行），最终 `rpc_dispatched` 共 6 次、`quota_granted` 6 次，
轨迹 completed 且终态 `{"pool": 6}`。

由于 B=3 恰好被根 + user + order 三帧占满，shipping 与 order 的两个子帧
进入租约等待；额度随叶子完成逐笔归还后按 FIFO 授予。矩阵聚合指标：
reserved 结束 t=7、取额等待合计 6、单次最大等待 3；sliced 对应 t=12、
等待合计 12、最大 6（详见第 5 节）。

专门的借贷队列场景 `lend_parallel_queue`（N=B=2，根 cost1 后三个
cost1 后代并行）给出了逐笔时序断言：

| 授予节点 | 时刻 t | wait_ticks |
|---|---|---|
| `L/root`（根帧） | 0 | 0 |
| `L/root/0`（第一个后代，租约剩 1） | 0 | 0 |
| `L/root/1`（FIFO 队首） | 1 | 1 |
| `L/root/2` | 2 | 2 |

回放确认 4 笔贷款 `fully_repaid=4、outstanding=[]`，终态 `{"pool": 2}`。
这证明"父请求把尚未使用的额度借给后代"不是记账口号：租约桶内的余额
被后代竞争、等待队列严格 FIFO、还款精确回到同一租约。

### 4.2 失败重试：先还款，再重新获取

`retry_reacquire`：payment 节点配置 `retries=2`、前两次尝试失败
（`fail_attempts=(1,2)`）、backoff=1。事件断言：

- 该节点 `acquire_requested` 的 `attempt_no` 序列恰为 `[1, 2, 3]`，
  对应 3 次 `quota_granted` 与 2 次 `retry_started`；
- 失败尝试 `RT/root/0#a1`、`#a2` 各有**恰好一笔**
  `src=held:<aid>`、`reason=loan_repaid_reserved`、amount=1 的还款转移，
  且还款时刻 `≤` 下一次 `acquire_requested` 时刻；
- 每次尝试使用独立 aid 与独立贷款，额度不跨尝试携带；
- 轨迹 completed，4 次授予（根 + payment 三次）、4 次退出，终态 `{"pool": 4}`。

`return_lag_compare` 进一步覆盖 `retries=1, fail_attempts=(1,)`、
backoff=0 的快速重试：两策略均 completed、各 1 次重试，
reserved t=2 结束，sliced t=4（中转峰值 2：失败还款与正常还款
先后进入 transit 等待切片入账）。

### 4.3 取消是信号，不是资源释放（含错误对照）

内置 `cancel_drain`（capacity=4，请求 B=3，`cancel_at=2`；order 根
drain=1，inventory/payment 两个子调用 duration=5、drain=2）：

- t=2 同一时刻发出 3 个 `cancel_signaled`（根 + 2 子，递归传播）与
  3 个 `attempt_canceling` 事件，事件备注明确
  "credits remain held until drain_exit"；
- 两个子尝试在 **t=4** 排空结束时才各发生一笔 held→lease 还款
  （测试精确断言还款事件时刻为 4），3 个 `drain_completed`；
- 请求 `settled_at=4`、terminal=`cancelled`；轨迹 50 事件 / 8 转移，
  终态 `{"pool": 4}`，回放 3 笔贷款全额结清。

更长排空的自定义场景（取消 t=2；两个子 duration=10、drain=4）证明
取消时原始 RPC 远未自然完成：子额度唯一出账时刻为 **t=6**，
请求 `settled_at=6`；根在 t=3 先完成排空，其 `drain_completed`
事件快照中三个 `held:` 桶合计仍为 **3**（两个下游尚未退出）。

**朴素实现对照** `NaiveCancelEngine`（`coordinator/engine.py` 中
故意写错的子类，重写 `_cancel_node`）：收到取消立即对当前尝试做
`naive_cancel_immediate_release` 的 held→lease 转移、发
`attempt_exited` 并结算请求。同一长排空场景下它：

- 请求 `settled_at=2`（正确实现为 6）；
- t=2 产生 3 笔立即释放转移，`drain_completed` 事件数为 0；
- **但其轨迹 `verify_trace` 仍然 `ok`**——账本总额依然守恒。

这个对照是本项目最重要的方法论注脚：**总额守恒是必要条件而非充分条件**；
要捕获"把仍占资源的调用当作已退出"这类语义错误，必须校验
"held 余额 ↔ 尝试真实退出事件"的时序与请求级 join。我们的测试
同时锁定正确实现的延迟结算与朴素实现的可观测错误。

另外两个取消边界也有测试：

- **准入前取消**：R1（B=3）在 capacity=3 的池中占满额度跑 duration=5；
  R2（B=3）arrive=0、cancel_at=1，始终在 admission_queue 中。
  R2 在 t=1 以 `cancelled_while_waiting_admission` 结算，
  轨迹中**不存在任何 `lease:R2` 转移**（从未准入、无额度可释放）；
  R1 于 t=5 正常结算，终态 `{"pool": 3}`。
- **多请求准入 FIFO** `multi_request_pool`（N=5，R1 B=3 占 3 跑
  duration=3，R2 B=3 同时到达）：R2 `admitted_at=3`、`settled_at=5`，
  两个请求均 settled，终态 `{"pool": 5}`。

### 4.4 嵌套、反向调用与破环恢复

- `deadlock_reverse_AB`：`A→B→A` 反向回调环的最小展开
  （根 A → B → 闭合叶子 A；B=capacity=2，三帧各 cost1）。
  t=0 准入 + 前两帧授予后租约耗尽，闭合 A 帧 `ACQUIRE_WAIT`；
  运行时 WFG 同时存在调用边（A根→B→A闭合）与额度边
  （等待者 → 同请求持额者），检测在 t=0 宣告 `deadlocked`，
  记录的 `all_cycles` 含与枚举序 `["A","B"]` 同构的环
  （`realizes_cycle_order` 接受旋转 / 闭环长度 k+1 / 尖端二元环
  三种证据）。期末两个 held 桶各 1，合计 2 = capacity，回放 ok。
- `deadlock_cycle_ABC`：`A→B→C→A` 同理，两策略均 t=0 死锁、回放 ok。
- `deadlock_break_recovery`：同一 AB 环改用 `policy="break"`。
  一次检测中两个不同节点级环签名各触发一次处置（矩阵
  `deadlock_cycles=2, deadlock_breaks=2`），受害者为环中
  `create_seq` 最大的 RUNNING 节点；取消沿树传播，2 个获贷持有者
  走 drain=1 排空退出（reserved 于 t=1 还款），1 个从未获贷的
  排队帧立即取消退出——共 3 个 `cancelled` 退出、仅 2 笔授予、
  6 笔转移；请求 completed（reserved t=1 / sliced t=3），
  终态 `{"pool": 2}`，回放 ok。sliced 下两笔还款经 transit
  （峰值 2）按 period=1、batch=1 分两拍入账，故收尾晚 2 个 tick。

## 5. 预留返回通道 vs 分时归还：实测对比

两种通道实现同一 `ReturnChannel` 接口，引擎其余部分（账本、状态机、
调度、检测）完全共用；`Scenario.with_strategy()` 只切换通道与名称，
保证对比是单变量的。完整数据见 [`artifacts/comparison.md`](artifacts/comparison.md)
与 `comparison.json`。

### 5.1 机制差异

| 维度 | `reserved` 预留返回通道 | `sliced` 分时归还 |
|---|---|---|
| 授予时刻 | `on_grant` 登记专用返回车道（`return_lane_reserved`，记录车道并发） | 无车道 |
| 退出还款 | 退出事件内即时 `held→lease`（reason `loan_repaid_reserved`），车道释放 | `held→transit:<rid>` 入 FIFO（`return_deferred`） |
| 租约可见性 | 还款在同一事件对 pump 可见 | 需等 `SliceTick`（每 `slice_period` tick，每拍最多 `slice_batch` 笔）`transit→lease` 后才 pump |
| 守恒跳数 | 授予 1 跳 + 归还 1 跳 | 授予 1 跳 + 归还 2 跳（held→transit→lease） |
| 额外状态 | 返回车道计数（可观测预留并发） | `transit:<rid>` 队列与峰值 |
| 取消语义 | 相同：CANCELING 持额到 drain_exit | 相同：还款进入中转仍受切片节奏约束；请求关闭要求 transit 清零 |

### 5.2 18 行对比矩阵（本次产物原样摘录关键列）

| 场景 | 策略 | 状态 | 结束 t | 事件数 | 转移数 | 取额等待合计/最大 | 取消退出 | transit 峰值 | 宣告环 | 回放 |
|---|---|---|---|---|---|---|---|---|---|---|
| fanout_basic | 预留 | completed | 7 | 113 | 14 | 6 / 3 | 0 | 0 | 0 | ✅ |
| fanout_basic | 分时 | completed | 12 | 149 | 20 | 12 / 6 | 0 | 1 | 0 | ✅ |
| lend_parallel_queue | 预留 | completed | 3 | 63 | 10 | 3 / 2 | 0 | 0 | 0 | ✅ |
| lend_parallel_queue | 分时 | completed | 5 | 78 | 14 | 5 / 3 | 0 | 1 | 0 | ✅ |
| retry_reacquire | 预留 | completed | 5 | 58 | 10 | 0 / 0 | 0 | 0 | 0 | ✅ |
| retry_reacquire | 分时 | completed | 7 | 70 | 14 | 0 / 0 | 0 | 2 | 0 | ✅ |
| return_lag_compare | 预留 | completed | 2 | 43 | 8 | 0 / 0 | 0 | 0 | 0 | ✅ |
| return_lag_compare | 分时 | completed | 4 | 49 | 11 | 0 / 0 | 0 | 2 | 0 | ✅ |
| cancel_drain | 预留 | completed | 4 | 50 | 8 | 0 / 0 | 3 | 0 | 0 | ✅ |
| cancel_drain | 分时 | completed | 8 | 63 | 11 | 0 / 0 | 3 | 2 | 0 | ✅ |
| deadlock_reverse_AB | 预留 | **deadlocked** | 0 | 17 | 3 | 0 | 0 | 0 | 1 | ✅ |
| deadlock_reverse_AB | 分时 | **deadlocked** | 0 | 17 | 3 | 0 | 0 | 0 | 1 | ✅ |
| deadlock_cycle_ABC | 预留 | **deadlocked** | 0 | 22 | 4 | 0 | 0 | 0 | 1 | ✅ |
| deadlock_cycle_ABC | 分时 | **deadlocked** | 0 | 22 | 4 | 0 | 0 | 0 | 1 | ✅ |
| deadlock_break_recovery | 预留 | completed | 1 | 43 | 6 | 0 | 3 | 0 | 2 | ✅ |
| deadlock_break_recovery | 分时 | completed | 3 | 49 | 8 | 0 | 3 | 2 | 2 | ✅ |
| multi_request_pool | 预留 | completed | 5 | 52 | 10 | 0 | 0 | 0 | 0 | ✅ |
| multi_request_pool | 分时 | completed | 10 | 65 | 13 | 0 | 0 | 0 | 2 | ✅ |

（所有行 `invariant_violations=0`、`final_total=capacity`；hash 见
`artifacts/comparison.md` 确定性表，18 组重跑全部一致。）

### 5.3 分析结论

1. **预留通道在关键路径上严格更优或持平**：9 个场景中 reserved 的结束
   时刻全部不晚于 sliced（差值 0–5 tick）；凡存在额度排队的场景
   （fanout、lend），reserved 的等待合计与最大等待都更低——因为还款在
   退出事件内立即可被 `pump()` 授予队首，而 sliced 的还款要等下一个
   切片点且每拍限量。fanout 的等待合计从 6 翻倍到 12、最大等待 3→6，
   是切片批处理把"一次归还唤醒一个等待者"变成"攒批/错拍"的直接代价。
2. **分时通道的代价有两种传导形式**：(a) 有排队者时转化为**等待时间**
   （fanout/lend）；(b) 无排队者时转化为**结算尾延迟**
   （return_lag 2→4、cancel_drain 4→8、multi_request 5→10、
   retry 5→7、break 1→3），并伴随可观测的 `transit` 存量峰值 1–2。
   事件数/转移数也相应增加（每次 deferred 还款多一跳转移，外加 tick 事件）。
3. **分时通道的价值在速率整形而非正确性**：它把"退出即全额回租"
   改成按固定节拍、固定批量入账，可用于避免大量调用同时退出导致的
   额度回池风暴与准入队首突发；代价是归还滞后与更复杂的关闭条件
   （必须等 transit 清零才能关闭请求）。若采用，建议 `period` 取小、
   `batch` 不小于单拍预期还款笔数，并把 `transit` 积压纳入监控。
4. **两种通道都不能解开环形循环等待**：AB/ABC 纯环在 t=0 即死锁，
   通道差异无从发挥（检测在首个事件批次后立即停止）。环的根因是
   等待图中的循环 + 预算不足以容纳闭合重入帧，必须靠顺序约束、
   预算/深度上界或检测-抢占破环解决（第 6、7 节）。
5. **两者的守恒与取消语义等价**：回放证明对两种策略同样成立；
   取消排空期间 held 不变、sliced 下排空退出后的还款仍要走完中转，
   请求关闭条件统一覆盖 `open_attempts` 与 `transit`。

## 6. 可形成僵局的服务顺序报告

### 6.1 静态枚举方法与形成条件

服务目录（`coordinator/scenarios.py: CATALOG_EDGES`，16 条有向调用边，
边权为默认 cost=1）：

```
gateway → user, order, notify
user    → order
order   → user, inventory, payment, shipping
inventory → order
payment → risk, notify
risk    → order
shipping → order, gateway
notify  → order
```

`enumerate_service_orders(edges, budget=3, max_cycle_len=6, max_path_len=5)`：

- **环枚举**：在服务有向图上 DFS 枚举简单环；每个环只从索引最小的
  节点展开，并用字典序最小旋转 `_canonical_cycle` 去重，结果按
  `(长度, 顺序)` 排序。
- **链枚举**：枚举长度 ≤5 的简单路径，沿路径累计帧成本
  `cumulative_cost`，在预算 B=3 下定位首个 `cumulative_cost > B`
  的帧为 `blocked_frame`（0-based 下标），给出 `required_budget`。
- **环的僵局预算公式**：规范环 `s0→s1→…→s{k-1}→s0` 展开为嵌套栈
  （根 `s0` → … → `s{k-1}` → 闭合叶子 `s0` 重入帧）。环上 k 个
  栈帧成本和 `S = Σ c_i`；前 k 帧占满 `S` 后，闭合重入帧还需 `c0`
  才能获取额度。因此可形成"环等待"的预算区间为
  **`B ∈ [S, S + c0 - 1]`**（`B=S` 时闭合帧恰好排队；`B≥S+c0`
  时闭合帧可获贷，环不闭合为等待环）。见证统一取 `witness_budget=S`，
  capacity 同设为 S，使共享池/租约口径一致。

### 6.2 枚举到的 8 个循环服务顺序（全部双策略回放确认）

| # | 规范环顺序（闭合回到首服务） | 长度 | 栈成本 S | 闭合成本 c0 | 可僵局预算区间 | 见证 B | reserved hash | sliced hash | 确认 |
|---|---|---|---|---|---|---|---|---|---|
| 1 | `inventory → order → inventory` | 2（反向环） | 2 | 1 | [2, 2] | 2 | `274e9db308b2f26d` | `6cb41c1ad1477a4e` | 双 ✅ |
| 2 | `order → shipping → order` | 2（反向环） | 2 | 1 | [2, 2] | 2 | `71f2be5093323445` | `f7c42bce3e13c2b2` | 双 ✅ |
| 3 | `order → user → order` | 2（反向环） | 2 | 1 | [2, 2] | 2 | `924726fc45c8412e` | `e29ef25cd76852be` | 双 ✅ |
| 4 | `gateway → order → shipping → gateway` | 3 | 3 | 1 | [3, 3] | 3 | `fc31256eb3e0349a` | `9c67d2c46398de84` | 双 ✅ |
| 5 | `notify → order → payment → notify` | 3 | 3 | 1 | [3, 3] | 3 | `015b41e3dc170f9d` | `71f1d20164f99e85` | 双 ✅ |
| 6 | `order → payment → risk → order` | 3 | 3 | 1 | [3, 3] | 3 | `51941b8557b28b3b` | `ad619a055edc8708` | 双 ✅ |
| 7 | `gateway → notify → order → shipping → gateway` | 4 | 4 | 1 | [4, 4] | 4 | `c5e9cf2a4ef2963d` | `0c37887c4e922180` | 双 ✅ |
| 8 | `gateway → user → order → shipping → gateway` | 4 | 4 | 1 | [4, 4] | 4 | `59a5f1fd14b6fef2` | `304592d3a3091644` | 双 ✅ |

每条确认记录（`artifacts/deadlock_orders.json` 的 `confirmations`）都包含：
`status="deadlocked"`、`confirmed_deadlock=true`、
`full_order_realized=true`（运行时 WFG 的 `all_cycles` 中存在与枚举序
旋转等价/闭环/尖端二元环证据）、`replay_ok=true`、`stop_time=0` 与
该见证轨迹 hash。CLI `python3 run.py deadlocks` 原样打印上表的 CONFIRMED 标签。

解读：最危险的是**三个反向二元环**——`order↔user`、`order↔shipping`、
`order↔inventory`（经 inventory→order 边）。它们对应真实架构中的典型
反模式：核心订单服务在处理请求时回调其下游（用户/库存/发货），而这些
下游在某些路径上又同步调用订单服务（查询/状态回写）。二元环只需
B=2（两帧各持 1）即可死锁，是最小见证。

### 6.3 52 条超深链（预算 3 下的嵌套阻塞）

预算 B=3、每帧 cost=1 时，任何累计深度达到 4 的嵌套链都会在
**第 4 帧（0-based `blocked_frame=3`）** 因租约耗尽而排队；若链上没有
环，它本身不构成循环等待，但在"祖先帧持有额度等待子调用返回、子帧
等待额度"的意义上是**纯嵌套资源阻塞**——在多请求/共享池场景中可与
其他请求的等待边组合成环。枚举共得 **52 条**链顺序，
`required_budget` 均为 4（即把预算提到 4 可解除该链的帧阻塞）。

排序后前 8 条已用 `chain_witness_scenario` 逐条回放确认
（`chain_confirmed_count=8`，全部 `deadlocked` + replay ok，见证预算取
阻塞前累计成本 3）：

| # | 链顺序（调用栈自上而下） | 累计成本 | 阻塞帧 | 所需预算 |
|---|---|---|---|---|
| 1 | `gateway → notify → order → inventory` | 1,2,3,4 | 第 4 帧 `inventory` | 4 |
| 2 | `gateway → notify → order → payment` | 1,2,3,4 | 第 4 帧 `payment` | 4 |
| 3 | `gateway → notify → order → shipping` | 1,2,3,4 | 第 4 帧 `shipping` | 4 |
| 4 | `gateway → notify → order → user` | 1,2,3,4 | 第 4 帧 `user` | 4 |
| 5 | `gateway → order → payment → notify` | 1,2,3,4 | 第 4 帧 `notify` | 4 |
| 6 | `gateway → order → payment → risk` | 1,2,3,4 | 第 4 帧 `risk` | 4 |
| 7 | `gateway → user → order → inventory` | 1,2,3,4 | 第 4 帧 `inventory` | 4 |
| 8 | `gateway → user → order → payment` | 1,2,3,4 | 第 4 帧 `payment` | 4 |

其余 44 条（含 `inventory→order→payment→notify/risk`、
`inventory→order→shipping→gateway` 等）完整列表与每条的
`cumulative_cost / blocked_frame / required_budget` 见
`artifacts/deadlock_orders.json` 的 `chain_orders`。
测试 `test_full_analysis_report_all_cycles_confirmed` 以
`confirm_chain_limit=5` 复跑分析并断言环确认数 = 环数 × 2、链确认 ≥5；
CI 全量测试已覆盖。

### 6.4 运行时等待图、宽限防抖与确定性破环

`WaitGraph.from_engine(engine)` 在每个检测点构造两类边：

- **调用等待边**：每个未结算节点 → 其 `pending_children`（父在等子）；
- **额度等待边**：每个 `ACQUIRE_WAIT` 尝试节点 → 同一请求内所有
  状态为 `RUNNING/CANCELING` 且有贷款的持有者节点（保守过近似，
  宁可多报候选环，再由回放/宽限/处置收敛）。

`wg.cycles(max_len=12)` 用 DFS 枚举节点级规范环，并由
`describe_cycle` 映射为服务序列。检测在主循环**每个事件后**执行
（另有名为 `detect_tick` 的周期事件携带 `deadlock_check` 全量环描述）。

**宽限机制**（`Scenario.deadlock_grace`，默认 0 立即宣告用于见证）：
`grace>0` 时，仅当环签名首次出现后持续存在、且
`now - last_progress_t >= grace`（`last_progress_t` 在任何额度转移时
更新）才宣告；此前每个检测点发 `deadlock_cycle_observed`
（含 age/stall/grace）。`fanout_basic` 设 grace=4：其扇出中曾出现
短暂的额度等待结构，但叶子归还持续推动 `last_progress_t`，场景正常
completed、`deadlock_cycles=0`，证明宽限能滤除"即将被归还打破的
瞬时环"。随机生成器以概率选取 grace∈{0,0,1,3}，200 次 fuzz 与
20 次强制 break 随机场景均零违规。

**破环策略**（`deadlock_policy="break"`）：宣告后对每个新环签名选
`_choose_victim`——环中 `current.state == RUNNING` 的节点里
`create_seq` 最大者（最年轻的在途调用），发 `deadlock_break`
（含 victim 节点与服务、break_drain），随后调用与人工取消完全相同的
`_cancel_node(reason="deadlock_break")`：传播取消、运行中节点转
CANCELING 并按排空时长退出还款。因此破环不会绕过第 4.3 节的
"取消≠释放"语义。`deadlock_break_recovery` 实测恢复完成且守恒
（第 4.4 节）；若环中持有者都已在排空，发
`deadlock_break_skipped` 避免重复取消。

## 7. 防御与设计建议

基于上述枚举与回放证据，对真实多服务 RPC 协调器给出可落地建议：

1. **对服务调用图做静态顺序约束（最有效）**。把第 6.2 节的 8 个环
   （尤其 `order↔user`、`order↔shipping`、`order↔inventory`
   三个反向二元环）纳入架构评审与准入校验：禁止下游在同步调用链中
   回调祖先服务，或把回调改为异步事件/消息，从图上消除环。
   `enumerate_service_orders` 可在 CI 中对真实服务依赖表定期跑，
   环数应为 0 或显式登记豁免。
2. **预算按最大栈深/环成本上界预留**。对线性嵌套，令每请求预算
   `B ≥ 最大允许调用栈的累计 cost`（本目录 budget=3 时深度 4 的链
   必然阻塞，需 B≥4）；对可能的环，若无法消除，至少保证
   `B ≥ S + c0` 使闭合重入帧可获贷而不形成等待环——但这只是
   缓解（占用更多额度），环上若有多个并发请求仍可能组合成跨请求环。
3. **反向调用使用独立额度域/重入令牌**。A→B→A 的闭合 A 是一个新帧，
   与原栈帧竞争同一 `lease` 是二元环死锁的直接机制。可为"回调入口"
   分配独立配额池或可重入令牌（reentrancy token），并在账本中
   单独桶位核算，使回调不与祖先帧循环等待。
4. **归还通道默认选预留返回通道**。实测其延迟与等待指标全面更优、
   无中转存量、证明路径更短；分时归还仅在需要归还速率整形/防回池
   风暴时启用，并配置小 period、足够 batch 与 transit 积压告警。
5. **取消协议必须是"信号 + 排空 + 请求级 join"**。取消传播后，
   运行中调用在 `drain` 窗口内继续持有配额直到真实退出；请求结算
   必须等待全部 open attempts 与（分时通道的）transit 清零后才
   归还租约。切勿在取消信号时刻释放配额——本项目的
   `NaiveCancelEngine` 对照证明这种实现账面上仍守恒，但会让配额
   被重复超卖、让下游仍在执行的调用失去配额保护。建议把
   "取消后 held 余额与在途状态一致"列为不变量与回归测试。
6. **重试遵循"先还款、再取额"并设重试预算**。每次尝试独立贷款、
   失败退出即全额归还，退避后重新获取；限制单请求总重试次数与
   全局重试并发，避免失败重试潮在额度池上形成额外排队/环。
7. **运行时 WFG 检测 + 宽限 + 确定性抢占**。周期性构建等待图
   （调用边 + 配额等待边），用 `last_progress` 宽限区分瞬时等待与
   真僵局；破环选最年轻在途节点并走标准取消排空；所有检测/破环
   事件入轨迹。`policy="report"` 用于只观测不干预的环境，
   `policy="break"` 用于自动化恢复。
8. **把事件溯源回放纳入 CI**。所有额度变更走单一账本入口并落
   `credit_transfer` 事件与逐快照余额；每条生产/仿真轨迹都应能
   `replay`：快照零失配、贷款借还相等、completed 终态回池；
   关键场景多次重跑 canonical hash 一致，作为确定性回归基线。

## 8. 确定性与可复现性说明

- **进程级**：`run.py` 顶部在 `PYTHONHASHSEED != "0"` 时设置该环境
  变量并 `os.execv` 重新执行自身，消除字符串/集合哈希随机化对
  遍历顺序的影响（代码中顺序敏感结构本就不依赖哈希序，此为双保险）。
- **调度级**：事件堆键 `(time, sched_seq, kind, data)`，`sched_seq`
  由引擎全局单调分配；同刻事件顺序完全确定。
- **数据级**：场景规格全部为不可变 dataclass（`CallSpec` frozen）；
  随机场景使用 `random.Random(seed*7919+17)` 独立 RNG，不消费全局
  随机状态；等待队列用 `deque`、映射用插入序 dict、枚举结果 sorted。
- **序列化级**：`Trace.canonical_json` 固定 `sort_keys=True`、
  `separators=(",",":")`、`ensure_ascii=False`；hash 为
  SHA-256 canonical 字节的前 16 位。
- **复现实验**：

```bash
cd /workspace
python3 -m unittest discover -s tests     # 32 tests OK（本次 30.1s）
python3 run.py all                          # 重建 artifacts/ 并打印 ✅ 全部通过
python3 run.py replay --trace artifacts/traces/trace_cancel_drain_reserved.json
python3 run.py deadlocks                    # 8 环 + 52 链，16 环见证 + 8 链确认
python3 run.py compare                      # 重生成 comparison.md/json
python3 run.py fuzz --seeds 100             # 200 次随机运行 0 失败
```

`artifacts/summary.json` 记录的最终状态：

```json
{ "matrix_rows": 18, "trace_count": 18,
  "all_replay_ok": true, "all_traces_replay_ok": true,
  "determinism_all_identical": true,
  "cyclic_order_count": 8, "chain_order_count": 52,
  "all_cycles_confirmed": true, "chain_confirmed_count": 8 }
```

## 9. 局限与向真实系统的映射

1. **下游行为是脚本化确定性模型**：RPC 时长、失败集合、排空时长由
   `CallSpec` 给定，逻辑时钟是整数 tick，不含墙钟、网络抖动、序列化
   与真实超时。它验证的是**协调协议与记账语义**，不是具体 RPC 框架的
   性能。接入真实服务时，替换边界集中在 `Engine._dispatch_call` 与
   `_on_attempt_outcome`：把脚本定时器换成真实异步调用的完成/失败/
   取消回调，并通过同一 `schedule` 入口注入事件堆；账本、状态机、
   通道、WFG、回放证明无需改动（见 README"设计边界"）。
2. **单进程内核**：账本与事件堆在单线程内；分布式部署时
   `Ledger` 需替换为线性一致的配额服务（或带版本号的配额账本），
   但"转移日志 + 快照 + 独立重放"的证明结构与事件格式可以直接沿用，
   轨迹可作为配额审计日志。
3. **WFG 额度边为保守过近似**：等待节点连接同请求全部持额者，可能
   列出运行时并不会真正循环等待的候选环；宽限 + `all_cycles` 证据 +
   最小见证回放保证了报告的环都被实际确认，静态枚举的环则全部有
   独立见证复现。
4. **枚举有长度上限**：环 ≤6、路径 ≤5（CLI 分析参数可调）；真实
   服务图更大时应配合图缩减与增量枚举。`enumerate_service_orders`
   接受任意 `ServiceEdge` 列表 / `(caller,callee,cost)` 元组 /
   邻接 dict，可直接接入真实依赖图。
5. **对比数字来自固定脚本场景**：矩阵中的 tick 与等待数值是模型语义
   的直接度量，用于揭示两种通道的机制性差异（延迟传导路径），
   不应解读为真实网络下的性能基准；真实适配后可用同一套指标
   （`compute_metrics`）采集墙钟/排队数据做二次对比。

## 附：代码与产物索引

| 文件 | 职责 |
|---|---|
| `coordinator/model.py` | 规格 dataclass、状态枚举、`Scenario`（含 `with_strategy`）、`Trace` canonical 序列化/hash/存取 |
| `coordinator/ledger.py` | 桶式账本、`Transfer`、守恒自检与快照重建 |
| `coordinator/engine.py` | DES 内核、Attempt/CallNode/RequestRT 状态机、两种归还通道、取消排空、重试、WFG 检测/宽限/破环、`NaiveCancelEngine` |
| `coordinator/deadlock.py` | 服务图环/链枚举、预算公式、`WaitGraph` |
| `coordinator/replay.py` | 三层回放证明、贷款生命周期、`determinism_check` |
| `coordinator/scenarios.py` | 16 边服务目录、9 个内置场景、环/链见证构造、确定性随机生成器 |
| `coordinator/compare.py` | 指标、矩阵、僵局确认分析、`write_all_artifacts` |
| `run.py` | 七个 CLI 子命令 |
| `tests/`（5 文件 32 用例） | 账本 5 + 核心语义 9 + 回放 5 + 僵局 10 + 模糊 3 |
| `artifacts/comparison.md/.json` | 18 行双通道矩阵 + 18 组确定性 hash |
| `artifacts/deadlock_orders.json` | 8 环 + 52 链完整目录、预算区间、24 条见证确认与 hash |
| `artifacts/trace_index.json` + `artifacts/traces/*.json` | 18 条完整轨迹（可 `run.py replay`） |
| `artifacts/summary.json` | 一键验证总览 |
