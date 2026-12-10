# VLBI 观测台时排期优选数据协议与接口规范

## 1. 核心候选对象字段（`AntennaSlotCandidate`）

| 字段名 | 类型 | 取值范围 / 约束 | 语义说明 |
| --- | --- | --- | --- |
| `proposal_id` | `str` | 非空字符串 | 天文观测提案唯一编号（如 `VLBI-26B-014`） |
| `station_code` | `str` | 非空大写代码 | 射电望远镜台站代码（如 `ALMA`、`IRAM`、`JCMT`） |
| `elevation_deg` | `float` | 有效区间 `[0.0, 90.0]` | 目标源地平仰角（度）；越界或非有限值视为遥测哨兵 |
| `uv_coverage_idx` | `float` | 有效区间 `[0.0, 1.0]` | 该台站在此窗口对干涉基线 UV 覆盖的贡献度 |
| `pwv_mm` | `float` | 有效区间 `[0.0, 500.0]` | 台站上空可降水量（毫米）；负值或极大值视为气象哨兵 |
| `system_temp_k` | `float` | 有限浮点数 | 接收机系统温度（K），允许携带大基准偏置（如 `1e8 + 140.0`） |
| `slew_seconds` | `float` | 有限浮点数 | 天线从上一目标转至本目标的耗时（秒），允许携带大偏置 |
| `rfi_occupancy_pct` | `float` | `[0.0, 100.0]` | 频段射频干扰占用率（百分比） |
| `science_merit_score` | `float` | 有限浮点数 | 科学评审目标优先级得分（排序回归监督目标） |
| `station_weight` | `float` | `> 0.0`（收镜槽可为 `0.0`） | 台站天线直径与灵敏度权重 |
| `is_stowed_slot` | `bool` | `True / False` | 标记收镜停机槽位或固定宽度微批补齐槽位（强制零贡献） |
| `window_ts` | `int` | UTC 秒级时间戳 | 观测窗口起始时间戳，大于 `cutoff_ts` 的未来窗口将被截断 |

## 2. 排序特征向量（固定 6 维顺序）

`FEATURE_NAMES = ("elevation_deg", "uv_coverage_idx", "neg_pwv_mm", "neg_system_temp_k", "neg_slew_seconds", "clean_spectrum_ratio")`

- 数值越大表示越有利于提升观测质量：仰角、UV 覆盖与洁净频谱占比取正向；大气水汽、系统温度与转台耗时取负向平移标准化值。
- 线性排序评分函数为：$\hat{y} = b + \sum_{j=0}^{5} w_j \cdot x_j$。
- 所有归约求和（有效权重总和、加权平方误差总和、各维梯度总和、偏置梯度总和）均通过精确二进制有理累加完成，确保不同批大小、打乱顺序与按台站分片结果严格对齐。

## 3. SQLite WAL 持久化表结构（`obs_vault`）

1. **`schedule_weight_versions`**：存储每次提交的排期权重向量、偏置、标定锚点 JSON、步数索引 `step_index`、父版本 `parent_version` 及活跃标记 `is_active`。
2. **`ranker_snapshots`**：保存每个版本的完整不可变快照（权重、标定、RFI 隔离清单快照、校验摘要 `digest_hex`），供原子回滚使用。
3. **`window_commit_log`**：以 `batch_id` 为唯一键记录已提交或被核对阻断（`COMMITTED` / `HELD` / `ROLLED_BACK`）的观测排期批次，实现严格幂等提交。
4. **`rfi_quarantine`**：按 `version_id` 与 `batch_id` 记录被隔离的强干扰台站槽位详情，回滚时严格按目标版本快照重建该表状态。

## 4. 核对与阻断规则（`slot_reconcile`）

| 检查指标 | 默认阈值 | 触发动作 |
| --- | --- | --- |
| 五模式参考归约权重最大漂移 `max_weight_drift` | `<= 1e-11` | 超限阻断提交（`HELD`） |
| 更新前后参数 L2 跳变幅值 `weight_jump_norm` | `<= 1.5` | 超限阻断提交（`HELD`） |
| RFI 强干扰隔离占比 `quarantine_ratio` | `<= 0.75` | 超限阻断提交（`HELD`） |
| 有效参与归约样本数 `active_count` | `>= 1` | 为零时保持原版本并记录 `HELD` |

## 5. CLI 与 HTTP API 约定

### CLI 子命令（`python3 -m vlbi_slot_ranker.cli`）

- `demo`：在临时 SQLite WAL 库运行完整 VLBI 观测窗摄取、归一化、RFI 门控、归约、更新、核对与 Top-K 分配示例，输出 JSON 摘要。
- `bench --items <N> --batches <B>`：流式压测引擎吞吐率、耗时与 `tracemalloc` 峰值内存。
- `fault-replay`：执行五模式等价性模糊回放与并发乐观锁/幂等/回滚脏态隔离回放。
- `serve --host <H> --port <P>`：启动多线程 HTTP JSON API 服务。

### HTTP 路由清单

- `GET /healthz` → `200 OK`，返回 `status`、`active_version`、`step_index`。
- `GET /routes` → `200 OK`，返回支持的所有方法与路径列表。
- `POST /api/vlbi/slots` → 接收 `batch_id`、`expected_version`、`cutoff_ts`、`micro_batch_size`、`top_k`、`slots[]`，执行排期对齐更新并返回核对报告与 Top-K 分配。
- `GET /api/vlbi/versions` → 返回全部版本历史与当前活跃版本。
- `POST /api/vlbi/rollback` → 接收 `target_version`，原子回滚并返回恢复后的快照与隔离区计数。
- `GET /api/vlbi/reconcile` → 可选参数 `?batch_id=...` 或 `?version=...`，返回最近或指定批次/版本的核对摘要与漂移指标；不带参数时跟随当前活跃版本。

## 6. 台站窗位占用、基线成对与撤回裁定协议（`slot_occupancy`）

### 6.1 占用身份与硬约束

- 占用唯一键为 `(station_code, window_ts)`（台站代码统一大写、`window_ts` 为 UTC 秒级窗起始），持久化于 `station_occupancy` 表并带 `UNIQUE(station_code, window_ts)` 约束；同一台站同一观测窗在任意时刻只能归属一个提案。
- 一条 `OccupancyBooking` 还携带 `proposal_id`、`priority_score`、`science_merit_score`、`batch_id`、`version_id`、`source`。
- 基线闭包要求同一 `(proposal_id, window_ts)` 至少包含 `OccupancyPolicy.min_baseline_stations`（默认 2）个不同台站；规划器以提案-窗组为单位原子贪心：组内所有台站窗均可分配且闭包满足台站数下限才整体签发，否则整组进入 `rejected`，原因码包括 `station_window_occupied`、`baseline_stations_insufficient`、`baseline_group_contested`。
- 组排序键为 `(-round(组优先级和, score_tie_precision), proposal_id, window_ts, 排序后台站元组)`，保证到达顺序、微批切分与台站分片下结果逐位一致；`occupancy_digest` 只覆盖规范 booking 集合与策略，不含批次/模式标签，因此整窗与分台站提交摘要相同。

### 6.2 并发语义

- `ObsVaultStore` 以可重入锁串行化所有事务，写事务使用 `BEGIN IMMEDIATE`；`station_occupancy` 的 UNIQUE 索引是跨线程/跨进程的最终防线。
- 低层预留入口 `SlotOccupancyService.book(...)` 冲突时抛出 `slot_occupancy.OccupancyConflictError`（HTTP 映射为 `409 occupancy_conflict`，携带 `existing_proposal`）；批量 `book_many` 返回成功列表与结构化冲突列表。
- 高层提交走 `commit_schedule_update(..., occupancy_entries=...)`，占用全量状态与新版本、快照、提交日志在同一事务落盘；乐观锁冲突沿用 `OptimisticLockConflictError` → HTTP 409。

### 6.3 台站撤回与影响范围裁定

`SlotOccupancyService.withdraw_station(station_code, window_ts?, ...)` 的确定性流程：

1. 载入当前占用；标记撤回台站（可选限定窗）名下的 booking 为 `REVOKED_WITHDRAWN`。
2. 按 `(proposal_id, window_ts)` 分组：撤回后仍满足台站数下限的组其剩余 booking 进入**锁定保留核心**（`PRESERVED`）；不足下限的组产生孤儿台时键集合。
3. 将重规划范围扩展到所有竞争孤儿键的需求组（因此“可成对的提案”能接管释放台时），并排除已撤回台站自身的需求；孤儿 incumbent 以原优先级参与同一纯规划器。
4. 重规划结果与旧账本逐键 diff，产出 `WithdrawalImpactReport`：`changes`（`PRESERVED`/`REVOKED_WITHDRAWN`/`RELEASED_ORPHAN`/`REALLOCATED`/`NEW`）、`preserved_keys`、`revoked_keys`、`released_orphan_keys`、`reallocated_keys[[station,window,old_proposal,new_proposal]]`、`new_booking_keys`、`affected_group_keys`（系统裁定的影响范围）、撤回前后孤儿/基线组计数、`retention_rate`、`occupancy_digest` 与 `reconcile_digest`。
5. 裁定结果以新排期版本原子提交（提交日志摘要 `kind="occupancy_withdrawal"` 内含 impact 与 plan），并立即生成三向核对报告。相同 `batch_id` 的撤回重放走幂等日志，返回原裁定而不二次作用于已变更账本。

典型场景：P1 持有 `{ALMA,IRAM}@W`，P2 需求 `{ALMA,JCMT}@W` 被唯一约束拒绝；IRAM 撤回后 ALMA@W 成为 P1 孤儿，裁定将其 `REALLOCATED` 给可成对的 P2（与 JCMT 闭包），P3/P4 的 4 条健康安排全部 `PRESERVED`。

### 6.4 回滚三向一致

- `ranker_snapshots` 新增 `occupancy_state_json`，每个版本快照保存当时完整占用集合；`compute_state_digest` 将占用规范元组纳入 SHA-256。
- `rollback_to_version(target)` 在同一事务内恢复权重、`rfi_quarantine` 与 `station_occupancy` 至目标快照，并写 `occupancy_event_log` 的 `ROLLBACK` 事件；`RollbackReceipt` 新增 `purged_occupancy_count`/`restored_occupancy_count`。
- `SlotOccupancyService.rollback_to_version` 额外返回 `OccupancyRollbackResult`：`rollback_receipt`、`audit`（重算摘要与快照比对、重复键、不完整组）、`corresponding_commit_batch_id`（`result_version == 恢复版本` 的最新提交批次）与 `aligned`。
- `GET /api/vlbi/reconcile` 不带参数时解析当前活跃版本对应的提交摘要，保证回滚后“排期版本、占用行、对账摘要”指向同一恢复版本。

### 6.5 性能预算

`run_occupancy_budget_bench(total_items=600, tsys_offset=1e8, slew_offset=1e7)` 在 `tracemalloc` 下测量整窗/分台站等价规划与大偏移叙事撤回的耗时和峰值内存，沿用现网预算：峰值内存 `<= 32768 KiB`（`OCCUPANCY_MEMORY_BUDGET_KIB`，与 `StreamingBenchReport` 默认上限一致），墙钟 `<= 5000 ms`（`OCCUPANCY_ELAPSED_BUDGET_MS`），并要求分片摘要一致且大偏移撤回改派恰好 1 次。规划为 O(N log N) 时间、O(N) 内存，不保留跨批次增长的中间对象。
