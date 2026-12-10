# Database Connection Pool Failover Validator

这是一个纯 Python 标准库实现的**数据库主节点切换、连接池缩容与租户并发重连一致性验证器**。它用确定性虚拟时钟和固定种子负载，复现“旧连接恢复后提交半完成事务、slot ID 复用导致晚到结果串事务、租户会话变量/Prepared Statement 跨连接复用、缩容释放在途事务连接、只读请求落到旧主”的并发事故，并由独立审计器和 SLO 门禁验证安全协议。

本项目不连接真实数据库、不发送网络报文、不依赖第三方包。所有关键并发顺序都在进程内显式建模；`scenarios/canonical_failover.json` 给出事故参数，`artifacts/database-failover-report.json` 保存最近一次完整验收结果，`artifacts/trace.jsonl` 保存逐事件轨迹。

## 一分钟运行

```bash
# 编译、35 个 unittest、完整验收和 demo 冒烟
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -v

# 运行完整验收，写入 artifacts/ 下报告和 trace
python3 run_validator.py acceptance

# 只回放安全主场景
python3 run_validator.py run \
  --report artifacts/canonical-report.json \
  --trace artifacts/canonical-trace.jsonl

# 运行验收并打印摘要
python3 -m db_failover_validator demo
```

环境要求：Python 3.10+；开发验证环境为 Python 3.14.4。无需 `pip install`、数据库、Docker 或网络。

最近一次 `./run_checks.sh` 结果：

- `35/35` 个单元测试通过。
- 完整验收 `35/35` 门禁通过，总体判定 `PASS`。
- 关键恢复时间 `250 ms`，门禁 `<= 5000 ms`。
- 15,000 个确定性负载请求全部完成；吞吐比 `1.0000`，P99 比 `1.0799`（门禁 `>= 0.80`、`<= 1.15`）。
- 未受影响的 `pool-b` / `db-r1` 流 3,000 请求零失败，P99 比 `1.1386`。
- 安全平面违规数 `0`；朴素缺陷对照复现 `8` 条违规、覆盖全部 `7` 类目标病理。
- 主场景所有状态表峰值均低于硬上限，容量拒绝数为 `0`；压力场景精确触达五类上限并按预期拒绝溢出。

## 题面风险与强制机制

| 题面风险 | 验证器中的根因级约束 | 主场景证据 |
| --- | --- | --- |
| 每个事务可能绑定多个连接代次 | `Transaction.connection_token` 在创建时固定；`bind()` 拒绝更换；审计检查 `binding_tokens == [connection_token]` | `TX-A1` 固定 `pool-a:slot-1:inc-1`，`TX-A3` 固定 `pool-a:slot-1:inc-13` |
| 连接标识复用后晚到结果写回另一事务 | 数字 `slot_id` 可复用，但每个连接化身有唯一 `token`；结果信封携带 `(result_id, txn_id, connection_token, slot_id, epoch)`；调度器只按 token/事务绑定投递 | 1700ms 的 `RES-TX-A1` 旧 token 被 `LATE_RESULT_STALE_INCARNATION` 拒绝，未写入 `TX-A3` |
| 旧连接恢复后继续提交半完成事务 | 主切换递增 cluster epoch；旧主 `db-a` 被围栏；旧 lease 标记 `FENCED`；旧提交经代次和事务终态校验 | 1520ms `TX-A2` 旧提交返回 `STALE_CONNECTION_GENERATION`，WAL 中无提交记录，恢复为回滚 |
| 切换前未完成事务状态不明 | 恢复屏障扫描切换前事务：有 durable commit record 则按提交恢复，否则完整回滚；结果通过幂等信封只应用一次 | `TX-A1` 从 WAL 恢复提交；`TX-A2` 回滚；二者均在 1250ms 得到唯一结果 |
| 提交/回滚结果可能重复 | `OutcomeEnvelope.idempotency_key`、`Transaction.outcome_applications` 和 `OutcomeEnvelope.delivered_count` 三重去重；重复投递只记录 dedup | 每个事务 `outcome_applications=1`，每个 envelope `delivered_count=1` |
| 新连接复用租户临时变量和 Prepared Statement | 会话状态属于 `ConnectionLease` 化身；重连调用 `create_lease + create_session`，不复制旧 `SessionState`；statement 全局表按 `connection_token` 归属并在连接关闭时删除 | 新 `TX-A3` 会话变量为空；旧 `PS-A1-HANDLE` 返回 `PREPARED_STATEMENT_NOT_FOUND` / `CROSS_CONNECTION_PREPARED_STATEMENT_REUSE` |
| 连接池缩容释放已绑定事务、未发送提交结果的连接 | `ConnectionPool.shrink()` 只关闭 `active_txn_id is None` 且 `IDLE` 的连接；绑定连接标记 deferred；`request_release_slot()` 对活动绑定抛 `POOL_RELEASE_BOUND_TX`；终态投递后才按 shrink 策略关闭 | 990ms 释放 slot 1 被阻断；`TX-A1`/`TX-A2` 恢复完成后旧 fence 连接才关闭 |
| 只读请求落到错误实例 | `Topology.route_read()` 只选择当前 epoch 下 `HEALTHY` 且已追平的 primary/replica；显式指定 fenced 节点会拒绝并重路由；每次读记录 route/actual node | 1800ms 对 `db-a` 的陈旧读被拒绝并改路由到 `db-b`；7 条关键读观测全部授权匹配 |
| 连接、事务、statement、等待队列、重连状态无限增长 | 所有核心表/队列使用 `BoundedRegistry` / `BoundedQueue`，同时限制条目数和估算字节；超限抛 `CapacityExceeded` 并计数 | 压力场景连接 4/4、事务 8/8、PS 6/6、等待队列 3/3、重连队列 2/2 后拒绝 |
| 故障影响未受影响连接池 | `pool-a` 是租户 A 故障池，`pool-b` 独立连接 `db-r1`；SLO 单独统计 pool-b | pool-b 3000 请求零失败，P99 比 `1.1386` |
| 恢复超过 5 秒、吞吐/P99 退化 | 虚拟时间线记录恢复屏障；配对负载使用同一确定性请求流，分别跑 baseline 与安全路径 | 恢复 `250ms`；吞吐比 `1.0000`；全局 P99 比 `1.0799` |

## 主事故时间线

所有时间均为场景内整数毫秒。安全平面按以下顺序运行；动态结果投递由堆调度器安排，因此也覆盖延迟结果和事件交错。

| 时间 | 事件 | 安全平面行为 |
| ---: | --- | --- |
| 600 | `pool-a` 预热 8 条连接 | slot 1–8，均绑定 `db-a` epoch 1 |
| 800–830 | `TX-A1` 占用 slot 1 | 设置旧会话变量，准备并执行 `PS-A1`，暂存 `acct-1 +100` |
| 850–875 | `TX-A2` 占用 slot 2 | 半完成写入 `acct-2 +200`，尚无 commit record |
| 900–940 | `TX-A0` 正常事务 | 920 提交，940 唯一投递并归还 slot 3 |
| 950 | 池缩容目标 6 | 只关闭最旧的两条空闲连接 slot 4/5；活动事务连接不受影响 |
| 970 | `TX-A1` 提交 | WAL 追加 commit record；结果信封延迟，等待恢复/晚到消息 |
| 990 | 缩容回收器请求释放 slot 1 | 因 `TX-A1` 仍绑定且结果 pending，阻断 `POOL_RELEASE_BOUND_TX` |
| 1000 | `db-a → db-b` 主切换 | cluster epoch `1→2`；`db-a` 标记 fenced；旧代次空闲连接关闭，C1/C2 保留给恢复 |
| 1060–1140 | 租户 A 四次并发重连 | 新建 slot 3–6 的唯一化身和全新会话，不复制旧变量/PS |
| 1100–2400 | `pool-b` 对 `db-r1` 读负载 | 独立池和健康副本持续服务 |
| 1200 | 恢复扫描 | `TX-A1` 找到 WAL commit → 恢复提交；`TX-A2` 无 commit → 恢复回滚 |
| 1250 | 恢复结果屏障 | 两个结果各应用一次；C1/C2 作为 fenced 旧代次连接关闭，slot 1/2 释放 |
| 1300–1303 | 四个并发重连事务 | 分别绑定 slot 3–6，直到 2200–2380 提交完成 |
| 1350 | `TX-A3` 新建连接 | 复用数字 slot 1，但 token 为 `pool-a:slot-1:inc-13` |
| 1360 | 尝试使用旧 `PS-A1-HANDLE` | 新会话无此 statement；记录跨连接复用阻断 |
| 1370–1390 | `TX-A3` 新 PS 和写入 | 创建 `PS-A3-HANDLE`，暂存 `acct-3 +300` 和新会话变量 |
| 1500 | 旧 `db-a` 进程恢复 | 状态为 `RECOVERING`，仍不可作为读实例 |
| 1520 | 旧 C2 提交 `TX-A2` | slot/token 已不存在且事务已回滚；拒绝旧代次提交 |
| 1700 | 旧 `RES-TX-A1` 晚到 | 只带旧 slot 1 token；当前 slot 1 属于 `TX-A3` 新化身；拒绝并隔离 |
| 1800 | 陈旧读指定 `db-a` | 路由授权失败，记录阻断并改路由到当前主 `db-b` |
| 1850–1900 | `TX-A3` 提交并投递 | 在 epoch 2 的唯一绑定上完成，结果恰好一次 |
| 2200–2380 | R1–R4 提交 | 四个并发重连事务全部完成，连接回到空闲池 |

## 协议状态机

```text
创建连接化身 ConnectionLease(token=unique, slot_id=reusable)
  -> 路由选择当前 epoch 的 primary/replica
  -> begin_transaction 固定 transaction.connection_token
  -> SessionState 仅属于该 token；PreparedStatement 记录 owner token
  -> 暂存 WriteEffect（提交前不修改余额台账）

提交：
ACTIVE -> COMMITTING -> DurableDatabase.append_commit(WAL)
      -> OutcomeEnvelope(result_id, idempotency_key)
      -> deliver_outcome 幂等应用 -> COMMITTED/RECOVERED_COMMIT
      -> release binding；fenced/shrink-pending 连接关闭，否则归还池

回滚/恢复：
ACTIVE/COMMITTING(unknown) -> RECOVERING
  -> WAL 有 commit record：恢复 COMMIT，复用或创建同一幂等结果
  -> WAL 无 commit record：创建 ROLLBACK 结果并丢弃 provisional writes
  -> deliver 一次 -> ROLLED_BACK/RECOVERED_ROLLBACK

迟到消息：
WireResult/WireCommit
  -> outcome/result 存在性
  -> slot 当前 token 与消息 token 完全一致
  -> txn_id 与 lease.active_txn_id / transaction binding 一致
  -> 否则阻断、隔离并计数；绝不按裸 slot_id 写当前事务
```

关键设计是把“可复用的外部标识”和“不可复用的代次身份”分开：`slot_id` 类似连接池内部编号或 TCP 连接槽，允许回收；`token` 类似带 incarnation 的 lease fence，每次创建唯一。所有安全消息必须携带 token，因此即使数字 ID 被复用，晚到消息也不能命中新事务。

## 内存上限（真实强制）

`BoundedRegistry` 同时检查条目数和估算字节；`BoundedQueue` 检查深度和字节。所有引擎状态均通过这些结构分配，超限会抛出 `CapacityExceeded`，调用方记录拒绝并产生背压/失败，不会静默无限增长。

主场景最终峰值（来自 `artifacts/database-failover-report.json`）：

| 状态 | 峰值条目 | 上限条目 | 峰值字节 | 上限字节 | 拒绝 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `connections:pool-a` | 8 | 10 | 2,384 | 262,144 | 0 |
| `connections:pool-b` | 1 | 8 | 300 | 262,144 | 0 |
| `connection_sessions` | 7 | 24 | 1,280 | 131,072 | 0 |
| `prepared_statements` | 2 | 512 | 882 | 262,144 | 0 |
| `transactions` | 8 | 256 | 2,728 | 262,144 | 0 |
| `outcomes` | 8 | 1,024 | 2,980 | 262,144 | 0 |
| `reconnect_states` | 4 | 128 | 1,188 | 65,536 | 0 |
| `reconnect_queue` | 1 | 64 | 282 | 65,536 | 0 |
| `durable_wal` | 7 | 1,024 | 1,826 | 262,144 | 0 |
| 两个 `wait_queue` | 0 | 128 | 0 | 65,536 | 0 |

`scenarios/memory_pressure.json` 使用极小上限进行洪水测试：

| 资源 | 触达峰值 | 结果 |
| --- | ---: | --- |
| pressure connections | 4/4 | 第 5 条被条目上限拒绝 |
| transactions | 8/8 | 第 9 条被拒绝 |
| prepared statements | 6/6 | 第 7 条被拒绝 |
| wait queue | 3/3 | 第 4 个 ticket 被拒绝 |
| reconnect queue | 2/2 | 第 3 个重连被拒绝 |

## SLO 度量说明

性能部分使用同一个确定性请求序列做配对回放：baseline 是无安全校验开销的直接服务台账；safe 路径加入 token/代次校验、幂等记录、有界账本和会话/statement 记账，并在 1000–1300ms 故障窗口加入确定性排队开销。服务时间模型包含读/写基础成本、传输字节和固定种子抖动；并发池使用每池 worker heap 模拟连接并发。

| 指标 | 基线 | 安全平面 | 比率 | 门禁 | 结果 |
| --- | ---: | ---: | ---: | ---: | --- |
| 总吞吐 | 250.011 ops/s | 250.010 ops/s | 1.0000 | `>= 0.80` | PASS |
| 全局 P99 | 2.7154 ms | 2.9324 ms | 1.0799 | `<= 1.15` | PASS |
| pool-a P99 | 2.7217 ms | 2.9431 ms | 1.0813 | `<= 1.15` | PASS |
| pool-b P99 | 1.5213 ms | 1.7321 ms | 1.1386 | `<= 1.15` | PASS |
| pool-b 请求失败 | 0 | 0 | — | 0 | PASS |
| 恢复时间 | — | 250 ms | — | `<= 5000 ms` | PASS |

这是离线确定性模型的相对门禁，用于回归协议开销和故障窗口影响；它不替代真实数据库驱动、网络和硬件压测。接入真实系统时，应把虚拟服务时间替换为真实 RTT、数据库执行时间、连接池等待和 P99 遥测，并保持同一组不变量断言。

## 朴素对照平面

`db_failover_validator/naive.py` 故意实现题面中的旧行为：裸 slot 映射、租户级共享 session/PS、无代次围栏、缩容直接关闭绑定连接、按 slot 分发晚到结果、无幂等重试和缓存旧主读路由。

同一事故剧本下它复现：

- `POOL_RELEASED_BOUND_TRANSACTION`：990ms 关闭仍绑定 `TX-NA1` 且结果未发送的 C-01/slot 1。
- `SESSION_STATE_CROSS_CONNECTION`：新 C-NEW-1 复用旧租户临时变量。
- `PREPARED_STATEMENT_CROSS_CONNECTION`：新连接执行属于 C-01 的 `PS-A1`。
- `OLD_COMMIT_ON_FENCED_GENERATION`：恢复的 C-02 向 fenced `db-a` 提交半完成 `TX-NA2`。
- `DUPLICATE_COMMIT_OR_OUTCOME`：无幂等的网络重试使 `TX-NA2` 生效两次并产生两个结果。
- `CONNECTION_ID_REUSE_RESULT_MISROUTE`：1700ms 的 `RES-NA1` 按 slot 1 写入当前 `TX-NA3`。
- `READ_SERVED_BY_WRONG_INSTANCE`：1800ms 陈旧读落到旧主 `db-a`。

验收要求 `control_reproduction_ok=true`，即验证器不是只检查自写安全实现，而是能稳定检出目标缺陷。

## 模块结构

```text
db_failover_validator/
  model.py        # 节点、连接化身、事务、结果信封、会话/PS、队列项、限制和违规模型
  errors.py       # CapacityExceeded、ProtocolError、ConnectionBoundError、RoutingError
  bounded.py      # BoundedRegistry、BoundedQueue、TraceRecorder
  hashing.py      # 规范 JSON、SHA-256、确定性 PRNG
  metrics.py      # 百分位和比率
  topology.py     # 主从拓扑、epoch failover、fence、读路由
  database.py     # 有界 WAL、commit record、余额台账和恰好一次提交
  sessions.py     # 连接级 SessionState 与 PreparedStatement 注册表
  pool.py         # slot 复用 + 唯一 token、checkout/bind、shrink、fence、wait queue
  controller.py   # SafeDatabaseSystem：事务、恢复、结果投递、消息校验、读和重连
  verifier.py     # 独立 InvariantMonitor 与内存快照聚合
  workload.py     # 固定种子负载、并发服务台账、baseline/safe 配对 SLO
  naive.py        # 刻意不安全的 legacy 对照和七类病理复现
  engine.py       # 虚拟调度器、canonical 时间线、memory-pressure 洪水
  scenario.py     # JSON 场景加载和资源限制转换
  acceptance.py   # 35 项门禁、报告和摘要落盘
  cli.py          # acceptance / run / demo 命令
tests/            # 35 个 unittest，覆盖边界、身份、事务、缩容、路由、场景、对照和 CLI
scenarios/       # canonical_failover.json 与 memory_pressure.json
artifacts/       # 最近报告、摘要、JSONL trace 和 run-checks.log
```

## 编程接口

```python
from db_failover_validator import run_canonical, evaluate_canonical, run_acceptance

result = run_canonical(trace_path="/tmp/trace.jsonl")
gates, violations = evaluate_canonical(result)

assert not violations
assert result.recovery_time_ms <= 5000
assert result.performance["throughput_ratio"] >= 0.80
assert result.performance["p99_ratio"] <= 1.15

report = run_acceptance(
    output_path="artifacts/database-failover-report.json",
    summary_path="artifacts/acceptance-summary.json",
    trace_path="artifacts/trace.jsonl",
)
assert report["ok"]
```

## 真实系统接入时的落地清单

- 连接协议消息加入 `lease_token` / `connection_incarnation` / `cluster_epoch`，服务端拒绝旧 token。
- 连接池 slot 编号只作本地索引；回收前必须确认事务终态、outbox 已持久化和结果投递完成。
- 提交结果使用持久化事务 ID + 幂等键；恢复先查 WAL/事务日志，再决定 commit 或 rollback。
- 会话变量和 Prepared Statement 绑定物理连接化身；重连后重新认证并只恢复租户持久配置，不复制临时会话状态。
- 主切换使用 term/epoch 围栏旧主；读路由只选择当前 epoch 且复制延迟达标的实例。
- 对连接、事务、statement、等待队列、重连表和 outbox 设置条目/字节双上限及背压指标。
- 将本仓库的剧本转换为真实故障注入（kill 主节点、延迟/丢弃结果、缩容、并发重连），并采集真实 RTO、吞吐、P99 和内存高水位。
