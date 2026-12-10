# VLBI 天线观测台时排期优选引擎架构设计

## 1. 业务背景与数值稳定性目标

在甚长基线干涉测量（VLBI）联合观测调度中，来自多个射电望远镜台站（如 ALMA、IRAM、JCMT、SPT、NOEMA、LMT 等）的候选观测台时记录会以不同批量、不同网络到达顺序或按台站分片的方式汇入调度排序引擎。系统需要结合天线仰角、UV 平面覆盖贡献、大气水汽柱含量（PWV）、接收机系统温度（Tsys）、转台耗时以及射频干扰（RFI）占比，实时校准排序特征、累积排序梯度并输出确定性的 Top-K 观测台时分配方案。

该场景存在五类核心数值与工程挑战：

1. **分片归约与顺序无关性**：普通浮点累加不满足结合律，单条流式输入、微批切片、全窗汇总、乱序到达与按台站并行分片往往会产生权重和得分漂移。
2. **大偏移遥测平移不变性**：部分制冷接收机系统温度或转台时钟读数附带 `1e8+` 级基准偏置，直接计算二阶矩容易发生灾难性消去。
3. **收镜槽位与气象哨兵隔离**：固定宽度微批补齐的收镜槽位（`is_stowed_slot=True`）及非法哨兵值必须对均值、方差、梯度与损失产生严格零贡献。
4. **单调退化与强干扰鲁棒性**：当批次内所有有效台站某特征恒定时需避免零方差除零；当某台站突发强 RFI 干扰时需执行平滑降权或隔离，并对排序梯度施加范数裁剪与衰减步长。
5. **版本绑定与状态回滚隔离**：所有微批缩放、归约和更新均绑定至 SQLite WAL 中的明确权重版本，并通过乐观锁、幂等提交日志与快照原子回滚避免脏权重或残留 RFI 隔离记录。

## 2. 模块分层与有向无环依赖（DAG）

9 个业务子包按单向分层组织，跨子包导入仅通过 `__init__.py`、`contracts.py` 与 `service.py` 暴露的公开契约：

```
Level 0:  obs_vault                  dish_ingest
              \                         /   |   \
Level 1:       +--> baseline_norm <----+    |    |
                         |  \               |    |
Level 1/2:               |   +--> rfi_gate <+    |
                         |          /            |
Level 2:                 +--> array_merge <------+
                                  |
Level 3:                     window_rank
                                  |
Level 4:                    slot_reconcile
                                  |
Level 5:                     array_bench
Level 5/6:                slot_occupancy  (依赖 obs_vault/dish_ingest/baseline_norm/rfi_gate/window_rank；
                                           由 http_api 与 cli 在组合根装配，不被上述基础层反向依赖)
```

> 命名兼容垫片包 `station_occupancy`、`occupancy`、`slot_booking` 仅重导出 `slot_occupancy` 的契约与服务，不包含独立逻辑。

### 各子包职责

- `obs_vault`：SQLite WAL 版本库，管理 `schedule_weight_versions`、`ranker_snapshots`、`window_commit_log` 与 `rfi_quarantine` 四张核心表，提供版本读取、乐观锁提交、批次幂等去重与快照原子回滚。
- `dish_ingest`：候选台时帧切片、固定宽度收镜填充槽位标记、未来窗口截止时间戳过滤（`window_ts <= cutoff_ts`）、按台站分片以及规范键排序。
- `baseline_norm`：读取活跃版本标定参数，使用规范基准枢轴平移两遍法计算有效特征统计，隔离气象哨兵与收镜槽位，并对常量特征施加零方差保护。
- `rfi_gate`：结合 RFI 占比阈值与系统温度中位数绝对偏差（MAD）进行离群评估，输出平滑衰减系数与隔离裁决，并仲裁提案可用基线台站数下限。
- `array_merge`：使用精确二进制有理数累加器（基于 `fractions.Fraction.from_float`，分母保持 2 的幂次）汇总特征矩、加权平方误差损失与特征梯度，使五种执行形态产生逐位等价的归约结果。
- `window_rank`：施加 L2 正则、全局梯度范数裁剪与逆时间学习率衰减生成下一版本权重，并对候选台时执行确定性平手裁决（`(-score, proposal_id, station_code, window_ts)`）的 Top-K 分配。
- `slot_reconcile`：串联一次完整的版本绑定调度更新，同步执行规范参考归约比对、漂移摘要计算，并在发现数值漂移超限、权重异常跳变或 RFI 隔离比例过高时阻断落盘。
- `slot_occupancy`：台站-观测窗占用唯一性与基线成对闭包调度策略层。纯函数规划器 `plan_occupancy` 以规范排序与原子成组贪心保证整窗/微批/乱序/分台站等价；`SlotOccupancyService` 在 `obs_vault` 的 UNIQUE 占用表与版本快照上提供并发预留、台站撤回影响范围裁定、孤儿台时让渡与成对重裁、回滚三向对账，以及大偏移样本预算回放。
- `array_bench`：提供五模式等价性随机回放、并发冲突与回滚脏态隔离回放以及基于 `tracemalloc` 的线性内存流式基准测试；`ArrayBenchSuite` 另委托 `slot_occupancy` 的叙事回放与预算压测。

## 3. 演进扩展切口（Phase-2 Seams）

为后续观测阵扩展预留了三个低耦合演进切口：

1. **多频段大气不透明度模型扩展（`baseline_norm`）**：当前 `CalibrationProfile` 支持按版本绑定 6 维观测特征标定锚点，后续可直接扩展按观测波段（例如 86 GHz / 230 GHz / 345 GHz）分组的 PWV 吸收率查表，而无需改动 `array_merge` 与 `window_rank` 契约。
2. **多台站协同基线图约束（`slot_occupancy`，已落地）**：`SlotOccupancyService` 与纯函数 `plan_occupancy` 在现有平手裁决键不变的前提下，以 `(station_code, window_ts)` 唯一占用和 `(proposal_id, window_ts)` 至少 2 站的基线闭包约束完成成组原子分配；台站撤回时按最小扰动锁定健康安排、释放凑不齐基线的孤儿台时并向可成对提案重裁，影响范围由 `WithdrawalImpactReport` 显式裁定。后续可在组优先级中继续插入 closure-phase 覆盖增益项。
3. **分布式远程观测站异步上报桥接（`obs_vault` & `slot_reconcile`）**：借助现有的 `batch_id` 幂等日志、乐观锁版本号与 `ShardAccumulator` 精确可加性，后续可将 `array_merge` 分片结果通过消息队列由边缘台站预归约后汇总至中心排期节点。
