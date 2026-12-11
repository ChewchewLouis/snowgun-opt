# 契约与接口规范 · snowgun-opt

## 1. 造雪枪遥测输入契约（GunTelemetryRow）

| 字段名 | 类型 | 说明 | 边界规则 |
| --- | --- | --- | --- |
| `gun_tag` | `str` | 造雪枪唯一编号（如 `SG-N1-01`） | 为空时按停枪空位掩码跳过 |
| `piste_zone` | `str` | 所属雪道分区（如 `ZONE-NORTH-BOWL`） | 为空或属于禁用雪道时掩码跳过 |
| `nozzle_ring` | `str` | 喷嘴环构型规格（如 `ring-4x12`） | 缺省为 `std` |
| `sample_ts` | `int` | 遥测采样 Unix 时间戳（秒） | 超出 `[window_start_ts, window_end_ts]` 时截断 |
| `wetbulb_c` | `float \| None` | 湿球温度（℃） | 命中 `-888.0` / `-777.0` 或非有限值时跳过统计 |
| `water_air_ratio` | `float \| None` | 水气压比 | 支持极大/极小指数与大偏移无损归一化 |
| `nucleator_mm` | `float \| None` | 核子喷嘴孔径（mm） | 同上 |
| `plume_throw_m` | `float \| None` | 雾化射程（m） | 零方差常量轴直接输出 `0` 刻度 |
| `freeze_risk` | `float` | 喷嘴冻堵风险指标 `[0, 1]` | 驱动雪道降权/拦截及临界湿球保留判定 |
| `snow_yield_label` | `float` | 成雪质量目标分 | 用于定点数残差与梯度计算 |
| `idle_gun_slot` | `bool` | 停枪空位标记 | 为 `true` 时对统计分母与梯度贡献严格为 `0` |

## 2. SQLite WAL 持久化表结构（`resort_store`）

- `opt_policy_catalog`：`policy_gen (PK)`, `gen_seq`, `window_end_ts`, `coeffs_blob`, `settings_blob`, `active_flag`
- `opt_weight_snapshots`：`snap_key (PK)`, `policy_gen (FK)`, `epoch_seq`, `sample_total`, `ticks_blob`, `floats_blob`, `state_label`（`ACTIVE` / `REWOUND`）
- `opt_replay_keys`：`idem_key (PK)`, `snap_key`, `policy_gen`, `stream_hash`
- `opt_frozen_zones`：`row_id (PK)`, `piste_zone`, `policy_gen`, `alert_tag`, `avg_freeze_risk`, `gun_total`, `shielded_blob`
- `opt_rollback_journal`：`rollback_id (PK)`, `policy_gen`, `from_epoch`, `to_epoch`, `reason_note`
- `opt_event_log`：`seq_no (PK)`, `policy_gen`, `event_kind`, `payload_blob`
- `opt_delivery_batches`：`batch_id (PK)`, `policy_gen`（首段接收时钉死）, `batch_span`, `segment_total`, `received_segments`, `received_items`, `status`（`RECEIVING` / `COMPLETE` / `FINALIZED`）, `stream_hash`, `final_snap_key`, `epoch_seq`, `publish_decision_id`, `result_blob`, `meta_blob`, `created_ts`, `updated_ts`
- `opt_delivery_segments`：`segment_key (PK，batch_id#index)`, `batch_id`, `segment_index`, `segment_total`, `policy_gen`, `idem_key`, `segment_hash`, `item_count`, `rows_blob`（原始分段遥测）, `received_ts`；`UNIQUE(batch_id, segment_index)`，同索引同哈希重放幂等，同索引异载荷返回 `409 segment_conflict`
- `opt_publish_decisions`：`decision_id (PK)`, `board_key`, `policy_gen`, `revision`（按榜单调的决策序号）, `board_revision`（发榜版本号）, `action`（`PUBLISH` / `HOLD`）, `reason_code`, `rationale`, `basis_blob`（覆盖率、截止时间、分段计数、榜单摘要、top_configs、前序版本等依据）, `batch_id`, `supersedes_decision_id`, `created_ts`；`UNIQUE(board_key, revision)`

## 3. HTTP 接口契约

| 方法 | 路径 | 功能与参数 | 状态码 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 服务健康探针与当前 `policy_gen` | `200` |
| `GET` | `/routes` | 返回已注册端点清单 | `200` |
| `GET` | `/api/nozzle/state` | 返回当前 WAL 模式、活跃快照代次、冻堵警报数、回滚计数、投递批次数与发榜决策数 | `200` |
| `POST` | `/api/nozzle/rank` | `{"telemetry": [...], "batch_span": 3, "idem_key": "...", "expected_epoch": 0, "policy_gen": "..."}`，执行优选并持久化快照；带 `segment_index`/`chunk_index`/`part_index` 或 `segments` 时转入分段投递流程 | `200` / `400` / `409` / `503` |
| `POST` | `/api/nozzle/rollback` | `{"target_epoch": 1, "reason_note": "..."}`，回滚快照并同步重置内存状态 | `200` / `400` |
| `POST` | `/api/nozzle/policy` | `{"policy_gen": "alpine-gen2"}`，切换策略代次并绑定该代次已提交快照；不影响已钉在其他代次的在途/已收批次 | `200` / `400` |
| `POST` | `/api/nozzle/parity` | `{"telemetry": [...], "batch_span": 3, "policy_gen": "..."}`，返回五态定点数对拍报告 | `200` / `400` |
| `POST` | `/api/nozzle/delivery/segment`（别名 `/api/nozzle/delivery/submit`、`/api/nozzle/delivery/ingest`、`/api/nozzle/segment`、`/api/nozzle/batch/segment`） | `{"batch_id": "...", "segment_index": 0, "segment_total": 3, "telemetry": [...], "batch_span": 3, "policy_gen": "...", "expected_slopes": 5, "deadline_ts": 1765300100}`，分段落库；到齐且 `auto_finalize=true` 时原子完成整批优选与发榜决策并返回完整榜单/权重 | `200` / `400` / `409` |
| `POST` | `/api/nozzle/delivery/finalize`（别名 `/api/nozzle/batch/finalize`） | `{"batch_id": "...", "force": true}`，按索引重组全部已收分段并执行与整批一致的一次梯度步进；确定性 `delivery-finalize:<batch_id>` 幂等 | `200` / `400` / `409` |
| `POST` | `/api/nozzle/delivery/resume`（别名 `/api/nozzle/batch/resume`） | `{"batch_id": "..."}`，重启后续跑入口，等价于强制 finalize；已完成则回传存储的结果信封并标记 `resumed=true` | `200` / `400` |
| `GET` | `/api/nozzle/delivery/batch?batch_id=...&include_items=false`（别名 `/api/nozzle/batch/status`） | 返回批次元数据、分段清单、最终结果与决策链 | `200` / `400` |
| `GET` | `/api/nozzle/delivery/batches` | 返回所有尚有已收分段但未终结的可续跑批次 | `200` |
| `POST` | `/api/nozzle/publish/decide`（别名 `POST /api/nozzle/publish`、`/api/nozzle/publish/leaderboard`） | 按 `{"batch_id"/"board_key", "deadline_ts", "min_coverage", "now_ts", ...}` 运行确定性发榜闸门并持久化决策与依据 | `200` / `400` |
| `GET` | `/api/nozzle/publish/decisions?board_key=...`（别名 `/api/nozzle/publish/history`，亦可按 `batch_id`） | 返回某榜的全部发榜/等待决策与依据链 | `200` |
| `GET` | `/api/nozzle/leaderboard?board_key=...`（亦可 `batch_id`；`GET /api/nozzle/publish` 同形） | 返回最新一次 `PUBLISH` 版本的榜单与决策依据；从未发榜时 `published=false` | `200` |

并发与一致性约定：

1. 单个 `ResortStateStore` 连接由可重入锁串行化全部事务与读操作，并设置 `busy_timeout=30000` 与 `BEGIN IMMEDIATE` 重试；HTTP 工作线程并发请求不会再出现 `cannot start a transaction within a transaction`。
2. 引擎为每个 `policy_gen` 持有独立的 `SprayGradientAccumulator` 与运行时锁；请求在入口钉死策略代次，同一代次的“计算-提交”临界区线性化，不同代次互不干扰。进程重启后各代次累加器从 `opt_weight_snapshots` 最新 `ACTIVE` 快照水合，不再回退到策略文件初始系数。
3. 分段只持久化原始载荷与哈希；finalize 重组后走与单次整批完全相同的流水线，因此排位序列、排名、`updated_coeffs` 与快照内 `10^12` tick 权重与“同策略整批”逐 tick 相等。
4. 发榜闸门规则（可由策略 `publish_rules` 覆盖）：齐全 → `PUBLISH/ALL_PARTS_RECEIVED`；已发榜摘要被后到数据改变 → `PUBLISH/LATE_DATA_SUPERSEDE`；到达截止且覆盖率 ≥ `min_coverage`（默认 0.60）→ `PUBLISH/DEADLINE_QUORUM`；截止但有部分数据 → `PUBLISH/DEADLINE_PARTIAL`；否则 `HOLD`（`WAITING_FOR_DEADLINE` / `WAITING_FOR_PARTS` / `INSUFFICIENT_COVERAGE`）。每次判定（含 HOLD）都写入 `opt_publish_decisions` 作为依据。

## 4. CLI 规范

- `python3 -m snowgun_opt.cli demo [--batch-span N] [--policy-gen GEN]`
- `python3 -m snowgun_opt.cli bench [--items N] [--batches M]`
- `python3 -m snowgun_opt.cli fault-replay [--policy-gen GEN]`
- `python3 -m snowgun_opt.cli serve [--host 0.0.0.0] [--port 8000]`

## 5. 不变量验收标准

1. 五态模式（`single`、`micro`、`full`、`permuted`、`idle_padded`）的排序序列、总评分刻度与更新后系数刻度偏差均为 `0` tick。
2. 同分喷嘴构型严格按 `(piste_zone ASC, gun_tag ASC)` 确定性裁决。
3. 任意停枪空位或未来时间戳样本对统计分母、得分和梯度分子的贡献严格为 `0`。
4. 多条雪道经并发 `/api/nozzle/rank` 提报时全部得到 `200`，无事务异常；同一策略代次的快照 `epoch_seq` 连续且 `snap_key` 唯一，各请求结果只反映其获得锁时的已提交权重基线。
5. 已接收分段在进程被 `SIGKILL`/重启后不丢失；重启后续跑（或 finalize）产出的排位序列、排名与系数 tick 与同一策略、同一初始状态下的单次整批运行完全一致（`max_delta = 0`），且同一批次的重复 resume 不产生第二个梯度步。
6. 分段/批次在首段接收时绑定 `policy_gen`；此后即使切换全局活跃策略或重启，该批次仍按绑定代次的规格与权重计算，跨代次提交互不串榜。
7. 每次发榜/等待判定均有 `opt_publish_decisions` 记录与完整 `basis`；后到数据改变榜单时产生更高 `board_revision` 的替代版本，旧版本与依据可经 `/api/nozzle/publish/decisions` 追溯。
8. 并发改造不得引入进程池/全量拷贝或额外的 O(N²) 路径：`bench` 的 `wall_ms`/`peak_heap_kb` 与基线同量级，12~16 路并发百条级请求在宽松预算内完成且峰值内存有界。
