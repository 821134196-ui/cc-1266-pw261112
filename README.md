# 多服务 RPC 并发协调器（确定性事件回放）

一个用 **Python 标准库**实现的多服务 RPC 并发协调内核 + 确定性离散事件仿真 +
独立事件回放验证器。它把"父请求并行 fanout、额度向下代借贷、失败重试重新取额、
取消信号不等于资源释放、共享池中的嵌套/反向调用、两种归还通道对比、僵局服务顺序
枚举与见证"全部落成可执行、可回放、可机器证明的代码与报告。

- 语言：Python 3.11（仅标准库；无第三方依赖，无需 pytest）
- 运行方式：`python3 run.py ...` 或 `python3 -m unittest discover -s tests`
- 主报告：[`REPORT.md`](REPORT.md)（任务结论、守恒证明、策略对比、僵局顺序清单）
- 机器产物：[`artifacts/`](artifacts/)（对比矩阵、僵局报告、18 条完整轨迹）

## 一分钟跑起来

```bash
# 列出 9 个内置语义场景
python3 run.py list

# 跑一个场景（默认场景自带策略；--strategy 可强制 reserved/sliced）
python3 run.py run --scenario fanout_basic --strategy reserved
python3 run.py run --scenario cancel_drain --strategy reserved --out /tmp/cancel.json

# 仅凭落盘轨迹独立回放，验证额度守恒与借还生命周期
python3 run.py replay --trace artifacts/traces/trace_cancel_drain_reserved.json

# 静态枚举僵局服务顺序，并用最小见证场景逐条回放确认
python3 run.py deadlocks

# 两种归还通道 × 9 场景对比，写出 artifacts/comparison.md / comparison.json
python3 run.py compare

# 一键：矩阵 + 18 条轨迹 + 僵局分析 + summary.json（末尾打印总体验证）
python3 run.py all

# 随机场景性质测试（种子 × 2 策略，每条都回放 + 重跑确定性比对）
python3 run.py fuzz --seeds 100

# 全部单元/语义/回放/僵局/模糊测试（32 个用例）
python3 -m unittest discover -s tests -v
```

`run.py` 启动时会把 `PYTHONHASHSEED` 固定为 `0` 并重新 `exec` 自身，
配合单调调度序号与有序集合，保证同一规格多次运行产生**逐字节一致**的轨迹
（轨迹 canonical SHA-256 前 16 位即 `trace_hash`，矩阵中 18 组重跑全部一致）。

## 它解决什么问题

在一个共享额度池（并发槽/配额）之上，多个父请求各自持有一笔预算租约，
请求内部是一棵可并行 fanout、可嵌套、可出现反向回调环（A→B→A）的 RPC 调用树。
协调器必须保证：

1. **并行扇出**：父节点的多个下游在同一逻辑时刻发起获取，额度不足时按 FIFO 排队；
2. **额度借贷**：父请求准入时从共享池整笔划出预算 `B` 到请求租约
   `lease:<rid>`；后代尝试以贷款形式从租约借 `cost` 到 `held:<aid>`，
   还款回到**借出方租约**，贷款边（`Loan`）可追溯；父请求未用完的额度
   始终留在自己的租约桶里，可被后代竞争借用；
3. **重试重新取额**：下游失败后先让失败尝试退出并**全额还款**，
   退避后以新 attempt、新贷款 ID 重新走获取流程——额度不跨尝试携带；
4. **取消是信号不是释放**：取消沿调用树传播；排队中的调用立即移除等待
   （本就没有贷款），运行中的调用转入 `CANCELING` 并按 `drain_duration`
   排空，**期间 `held` 额度原样保留**，直到真实退出事件才还款；
   请求结算条件包含"所有后代尝试真实退出"，因此父请求的结算时刻
   必然晚于最后一个在途调用的退出时刻；
5. **嵌套与反向调用**：调用树节点 ID 支持重试代 `/r{gen}/{i}` 重建子树；
   服务依赖图（含反向边，如 `order→user` 与 `user→order`）做静态环枚举，
   运行时等待图（WFG）同时包含调用等待边与额度等待边；
6. **两种归还通道**对照：
   - `reserved`（预留返回通道）：授予贷款时即登记一条专用返回车道，
     尝试退出事件内在同一事务式步骤中 `held→lease` 原子归还、释放车道；
   - `sliced`（分时归还）：退出时先把额度转入 `transit:<rid>` 中转队列
     （FIFO），由周期切片 tick 每拍按 `slice_batch` 笔数分批入账回租约；
7. **守恒可证明**：账本只有一个不变量入口 `Ledger.transfer`；
   引擎每个事件后自检；回放器不依赖引擎内存，只凭轨迹中的
   `credit_transfer` 事件重建账本，逐事件比对每个快照、校验每笔贷款
   借还相等，并要求 completed 轨迹终态恰为 `{"pool": capacity}`；
8. **僵局顺序报告**：静态枚举服务图中的全部简单环与超深链，
   给出可形成僵局的预算区间公式，再为每个环/链生成最小见证场景，
   在两种归还通道下确定性回放确认 `deadlocked` 且 WFG 中出现同构环；
   另提供 `deadlock_policy="break"` 的确定性破环（选环中最晚创建的
   RUNNING 节点为受害者，走完整取消排空路径）并验证恢复完成且守恒。

## 目录结构

```
/workspace
├── run.py                  # CLI：list/run/replay/deadlocks/compare/all/fuzz
├── README.md               # 本文件
├── REPORT.md               # 中文主报告：方法、证据、对比表、僵局清单、建议
├── coordinator/
│   ├── model.py            # 规格/状态枚举/Scenario/Trace（canonical JSON + hash）
│   ├── ledger.py           # 桶式账本：唯一转移入口、守恒自检、转移记录重建
│   ├── engine.py           # 确定性 DES 内核、尝试/请求状态机、两种归还通道、WFG 检测与破环、NaiveCancelEngine 错误对照
│   ├── deadlock.py         # 服务图环/链枚举、预算区间公式、运行时等待图 WFG
│   ├── replay.py           # 独立回放证明：快照比对、贷款生命周期、终态闭包、确定性 hash
│   ├── scenarios.py        # 9 个内置场景 + 服务目录边 + 见证构造 + 随机生成器
│   └── compare.py         # 指标采集、矩阵跑批、僵局分析确认、产物写出
├── tests/                  # 32 个 unittest 用例（仅标准库）
│   ├── test_ledger.py
│   ├── test_engine_semantics.py
│   ├── test_replay.py
│   ├── test_deadlock.py
│   └── test_fuzz.py
└── artifacts/              # 已生成的证据产物（可随时用 run.py all 重建）
    ├── summary.json
    ├── comparison.md / comparison.json
    ├── deadlock_orders.json
    ├── trace_index.json
    └── traces/trace_<场景>_<策略>.json   # 18 条完整事件轨迹
```

## 核心模型

### 额度桶与守恒

总额 `capacity` 被划分到若干**命名桶**，任何时刻所有桶余额之和恒等于 `capacity`：

| 桶 | 含义 |
|---|---|
| `pool` | 共享池空闲额度（请求准入前 / 请求结算后） |
| `lease:<rid>` | 请求 `rid` 的预算租约中尚未借出的额度（父请求自有） |
| `held:<aid>` | 尝试 `aid` 在途（RUNNING/CANCELING）占用的贷款 |
| `transit:<rid>` | 分时归还通道的中转队列余额（仅 sliced 策略出现） |

全部余额变化只经过 `Ledger.transfer(t, src, dst, amount, reason, ref)`，
每次转移产生一条 `Transfer` 与一条轨迹事件 `credit_transfer`
（事件携带转移后的完整 `bal` 快照与 `total`）。引擎在每个事件派发后执行
`_check_invariants`：总额守恒、余额非负、`held:<aid>` 余额与尝试状态结构一致。

### 层级借贷路径

```
共享池 pool ──准入(整笔 B)──▶ lease:<rid> ──尝试获取(cost 贷款)──▶ held:<aid>
                                 ▲                                      │
                                 │                                      │ 退出/取消排空/失败
                                 └──────── 归还（reserved 即时 / sliced 经 transit 分批）◀┘
请求关闭（root settled 且无 open attempts 且 transit 清零）：
lease:<rid> 剩余余额（=B）──▶ pool，随后泵准入队列
```

每笔贷款有唯一 `Loan(loan_id, aid, nid, req_id, amount, dest)`；
回放器按 `held:<aid>` 桶统计：凡出现过 `attempt_exited` 的尝试，
必须恰好一笔授予、流入 == 流出；未退出者列为 outstanding
（僵局截断轨迹中合法持有的帧正是这种情况）。

### 尝试与请求状态机

- 尝试：`ACQUIRE_WAIT → RUNNING →（CANCELING →）EXITED`
  （`ACQUIRE_WAIT` 被取消直接移除等待并 `EXITED`，无贷款；
  `RUNNING` 被取消先 `CANCELING`，排空 `drain_duration` 后才 `EXITED` 还款）
- 请求：`waiting_admission → active → settled`
  （准入前被取消则以 `cancelled_while_waiting_admission` 终结，无任何额度转移）
- 节点：未结算 → 已结算（success / failed / cancelled）；
  内部节点的最终 outcome 由子节点聚合，任一子失败且节点重试耗尽则失败。
- 事件堆：`(time, sched_seq, kind, data)`，`sched_seq` 全局单调；
  同时刻按调度序号确定顺序，所有等待队列使用 deque / 插入序 dict / sorted，
  因此仿真完全确定。

### 两种归还通道

| 维度 | `reserved` 预留返回通道 | `sliced` 分时归还 |
|---|---|---|
| 授予时 | 登记 `return_lane_reserved` 专用车道与并发数 | 无车道 |
| 退出还款 | 退出事件内即时 `held→lease`（`loan_repaid_reserved`），车道释放 | `held→transit:<rid>`（`return_deferred`）入 FIFO |
| 入账时机 | 当事件时刻，原子可见 | 每 `slice_period` tick，每拍最多 `slice_batch` 笔 `transit→lease` |
| 对等待者 | 归还即刻泵 FIFO 等待队列 | 仅切片入账后泵队列 |
| 额外存量 | 无 | `transit` 峰值可观测（矩阵中 1–2） |
| 语义保证 | 借还同事件原子 | 借还总额仍守恒，但归还滞后一个/多个切片 |

两者的**守恒与取消语义完全相同**；差异只在归还的时间分布与周转延迟
（实测对比见 REPORT.md 第 5 节与 `artifacts/comparison.md`）。

### 僵局检测与处置

- **静态**：从服务调用边建有向图，DFS 枚举长度 ≤6 的简单环
  （每个环以字典序最小旋转为规范序）与长度 ≤5 的简单路径；
  环的预算区间公式：环上 k 帧成本和 `S=Σc_i`，闭合重入帧再需 `c0`，
  故 `B ∈ [S, S+c0-1]` 时可形成环等待，见证取 `B=S`；
  线性链在首个 `cumulative_cost > B` 的帧阻塞。
- **运行时**：`WaitGraph.from_engine` 构造等待图——
  调用边（父节点→未完成子节点）+ 额度边（`ACQUIRE_WAIT` 节点→
  同请求中持有贷款的 RUNNING/CANCELING 节点，保守过近似）；
  每个检测 tick 枚举全部环并附在 `deadlock_detected` / 记录的 `all_cycles`。
- **宽限**：`deadlock_grace>0` 时要求环持续存在且距上次额度移动
  （`last_progress_t`）超过宽限才宣告，期间只发 `deadlock_cycle_observed`，
  避免把扇出中即将被叶子归还打破的瞬时环误报；`grace=0` 立即宣告（见证场景）。
- **处置**：`policy="report"` 置 `deadlocked` 停止并落盘全部环；
  `policy="break"` 选环中 `create_seq` 最大的 RUNNING 节点为受害者，
  走与人工取消完全相同的"信号→排空→退出还款→结算"路径破环，
  之后仿真继续直到完成。

## 作为库使用

```python
from coordinator.model import CallSpec, RequestSpec, Scenario
from coordinator.engine import run_scenario
from coordinator.replay import verify_trace

root = CallSpec(
    service="order", cost=1, duration=2, retries=1, fail_attempts=(1,),
    children=(
        CallSpec(service="inventory", cost=1, duration=1),
        CallSpec(service="payment", cost=2, duration=3, drain_duration=1),
    ),
)
sc = Scenario(
    name="my-scenario",
    requests=(RequestSpec(rid="R1", root=root, budget=4, cancel_at=5),),
    capacity=6, strategy="reserved", horizon=30,
)
trace = run_scenario(sc)          # 也可传 engine_cls=NaiveCancelEngine 做错误对照
report = verify_trace(trace)      # 独立回放证明
print(trace.status, trace.hash(), report["ok"])
trace.save("my-trace.json")       # 可被 run.py replay 或 Trace.load 读取
```

内置场景工厂与随机生成器见 `coordinator/scenarios.py`；
自定义服务目录边可直接传给 `coordinator.deadlock.enumerate_service_orders`。

## 测试

```bash
python3 -m unittest discover -s tests          # 32 个用例
python3 -m unittest tests.test_engine_semantics # 只跑核心语义
python3 run.py fuzz --seeds 150                # 300 次随机运行
```

测试覆盖：账本转移守恒与重建（5）、核心语义含并行/FIFO 借贷时序/重试先还后取/
取消排空与朴素实现对照/准入取消/多请求准入（9）、回放证明与确定性（5）、
僵局枚举与双策略见证/破环恢复/全量分析（10）、随机性质（3）。

## 设计边界（如何接到真实 RPC）

本仓库交付的是**协调内核的确定性可执行模型与证明体系**：下游 RPC 的时长、
成败、排空时长由 `CallSpec` 脚本化，事件堆就是协调器的事件循环。
接到真实服务时，唯一需要替换的边界是 `Engine._dispatch_call` /
`_on_attempt_outcome` 这一对派发-结算点：把脚本化的 `attempt_outcome`
定时器换成真实异步 RPC 的完成/失败/取消回调，回调仍以同一 `schedule`
入口注入事件堆；额度账本、状态机、取消排空、等待图、轨迹与回放证明
可以原样保留。所有需要顺序确定性的地方（调度序号、FIFO、规范环旋转、
canonical JSON hash）不依赖墙钟与线程交错。
