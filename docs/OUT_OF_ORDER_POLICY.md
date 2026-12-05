# 乱序变更流接纳裁定口径（Out-of-Order Adjudication Policy）

模块：`fresh_index_ledger.publish_gateway`（M8 发布网关）
裁定版本：`watermark_plus_correction_lane_v1`
入口：`POST /api/publish_stream`、`LedgerApplication.handle_publish_stream`、
CLI `publish-stream` / `stream-demo`。

## 1. 问题与两种朴素口径的失效

前置仓价库变更流（调价、库存、删除）经队列投递，**到达顺序不等于业务发生顺序**：
早前的调价/库存报文可能因队列延迟晚于新报文到达。

| 朴素口径 | 做法 | 收益 | 失效模式 |
| --- | --- | --- | --- |
| A. 严格商品时刻水位拦弃 | 只接受 `event_ts`（或 `sequence_no`）新于该 SKU 当前水位的报文，旧报文一律丢弃 | 阻断过期价格倒灌，杜绝价格回退 | 运营补录的**追溯修正**携带的正是旧业务时刻，被一并挡掉，错误价格无法纠正 |
| B. 按到达顺序 LWW + 修正标记 | 报文按到达顺序直接覆写当前文档，仅靠 `is_correction` 标记放行补录 | 兼容补录，实现简单 | 乱序交错时，延迟到达的**普通旧报文**（或旧修正）会覆写新状态，酿价格回退；修正之间也无单调约束 |

两种口径都把“普通延迟报文”和“运营追溯修正”放进同一条次序通道，这是失效根因。

## 2. 系统裁定口径：双车道 + 单调水位 + 权威折叠

`watermark_plus_correction_lane_v1` 将两类报文分到不同通道，并对每条裁决留存
`reason_code` 与中文 `basis`（依据），随发布回执持久化（`publish_receipts` /
`publish_event_decisions` 表）。

### 2.1 次序坐标

- 普通报文的商品次序键：`OrderKey = (sequence_no, event_ts)`，其中
  `sequence_no` 为生产端单调序列号（主序），规范化 UTC 的 `event_ts` 为
  “商品时刻”（次序键的可读依据与平局判定）。
- 修正报文的修正坐标：`correction_id`（稳定身份）+ `correction_seq`（修正单调序号，
  可缺省）+ 可选 `corrects_event_id` / `corrects_sequence_no`（被修正事实的定位）
  + `correction_scope`（`history` 修正历史事实 / `current` 权威当前改写）。
- 到达次序 `arrival_index` 仅用于流内顺序与审计，**不参与业务裁定的胜负**。

### 2.2 裁决表（与回执 `policy.decision_table` 一致）

| 条件 | 裁决 decision | reason_code | 依据要点 |
| --- | --- | --- | --- |
| 校验失败：schema / 半开窗口 / 未来时间或促销价泄漏 | `QUARANTINED` | `FUTURE_TIMESTAMP_LEAK` / `INVALID_EFFECTIVE_WINDOW` / `SCHEMA_CONSTRAINT_VIOLATION` | 先过 M1 既有守卫，隔离入 `delta_quarantine`，不参与建段 |
| `event_id` 已在已发布回执中以相同载荷应用（跨请求重投/重试） | `REPLAYED` | `REPLAY_EVENT_IDENTICAL` | 事件级幂等，不重复建段 |
| 同一流内 `event_id` 与载荷完全重复 | `REPLAYED` | `DEDUPLICATED_IN_BATCH` | 流内去重，仅接纳一次 |
| 修正 `correction_id` 已应用且载荷一致 | `REPLAYED` | `REPLAY_CORRECTION_IDENTICAL` | 修正重试幂等 |
| 修正报文缺少 `correction_id` | `QUARANTINED` | `CORRECTION_ID_REQUIRED` | 无稳定身份无法做幂等/单调裁定 |
| 修正序号不新于该 SKU 已应用或本批已接纳的更新修正 | `REJECTED_SUPERSEDED_CORRECTION` | `REJECT_SUPERSEDED_CORRECTION` | 修正通道同样单调，防旧修正覆盖新修正 |
| 合法修正（未重复、未被更新修正取代） | `ACCEPTED_CORRECTION` | `ACCEPT_CORRECTION_LANE` | 修正走独立车道，不受旧业务时刻水位限制，兼容运营补录 |
| 普通报文次序键 ≤ SKU 已发布水位（含本批临时水位） | `REJECTED_STALE` | `REJECT_STALE_BEHIND_WATERMARK` | 队列延迟的早前报文，接纳即过期价格倒灌/回退，依单调水位拦弃 |
| 普通报文次序键 > SKU 水位 | `ACCEPTED` | `ACCEPT_NEWER_ORDER_KEY` | 单调业务次序更新，接纳并产出独立段 |
| 同一 `event_id` / `correction_id` 但载荷不同 | 硬冲突（异常 → HTTP 409） | `EVENT_ID_PAYLOAD_MISMATCH` / `CORRECTION_ID_PAYLOAD_MISMATCH` | 身份不可变，禁止同 id 不同内容覆盖 |
| 同一 `idempotency_key` 复用但请求哈希不同 | 硬冲突（HTTP 409） | `IDEMPOTENCY_KEY_PAYLOAD_MISMATCH` | 幂等键绑定具体请求 |

策略预设可用于对比验证：`AdjudicationPolicyConfig.strict_watermark()`
（口径 A，修正也被水位拦弃）与
`AdjudicationPolicyConfig.arrival_last_writer_wins()`（口径 B，旧普通报文也接纳）。
默认构造即本裁定口径。

### 2.3 落段折叠顺序（R4）

被接纳事件传给 `InvertedSegmentService` 前，按**权威业务次序**排序而非原始到达顺序：

1. 普通事件按 `(sku_id, 0, (sequence_no, event_dt))` 升序；
2. `history` 修正定位到被修正事实的次序键（优先 `corrects_event_id` 在本批/已应用
   日志中的事件，其次 `corrects_sequence_no`，最后回退到修正自身旧业务时刻），
   从而“修正后的旧事实”先于其后的新普通调价折叠；
3. 无目标的 `current` 修正作为权威末写（rank=1），在所有普通事件之后应用。

该折叠保证段快照内容与裁定口径一致；跨发布的次序保护则由持久化的
`sku_order_watermarks` 水位与父段链承担。

## 3. 独立段号与不可变旧段

- 每次产生接纳变更的发布都调用 M2 构建**全新**段：`segment_id = seg-<sha256(depot,
  epoch_id, cutoff, sku_ids, doc_count)[:16]>`，文件落于
  `SEGMENT_STORE_DIR/<depot_id>/<segment_id>.json`，临时文件 + fsync + `os.replace`
  原子写盘，SHA-256 摘要登记 `segment_catalog`。
- 新段以当前活跃段为 `parent_segment_id` 合并，**从不原地改写旧段文件或目录行**；
  旧段仍可被回滚（M5）与完整性验签使用。
- 没有任何接纳变更（全部 stale/replay/quarantine）时回执状态为 `NO_CHANGES`，
  不创建段、不推进世代版本。

## 4. 冲突失败不留孤儿段

发布顺序为“校验裁定 → 写段文件+目录登记 → `BEGIN IMMEDIATE` 世代 CAS/窗口切换”。
若激活抛出 `StaleEpochCommitError`（TRAP-26）、`EpochWindowConflictError`（TRAP-25）
或其他 `LedgerError`，网关在同一调用内执行
`discard_staged_segment()` 补偿：

1. 引用安全检查：段若已被 `epoch_history` 或 `depot_epochs.active_segment_id` 引用
   （崩溃恢复场景）则**绝不删除**，并走已提交恢复路径补齐回执/水位；
2. 否则在写事务中删除 `segment_catalog` 行；
3. 校验路径位于 `SEGMENT_STORE_DIR` 之内后删除段文件，并尝试清理空仓目录；
4. 清理证据写入回执 `cleanup` 块（`catalog_row_deleted` / `file_removed` /
   `referenced` / `segment_path`），回执状态 `CONFLICT_FAILED` 持久化后抛出
   `PublishConflictError(receipt)`；HTTP 层映射为 `409`，响应体即完整回执。

另有 `sweep_unreferenced_segments()` 运维清扫：仅删除无任何世代引用的段登记与文件，
活跃/预约/被历史引用（含回滚目标）的段一律保留。

## 5. 重试幂等协议

- 请求可带 `idempotency_key`（或 `request_id` / `publish_key`）；缺省时由规范化请求
  哈希派生 `auto-<hash>`，相同请求体仍收敛到同一键。
- `publish_receipts` 对 `(depot_id, idempotency_key)` 唯一，`request_hash` 覆盖
  规范化请求（事件、cutoff、窗口、`expected_version`、策略等）。
- 同键同哈希且终态为 `PUBLISHED` / `NO_CHANGES`：直接回放持久化回执，
  `idempotent_replay=true`，**不重新裁定、不建段、不切世代、不推进水位**。
- 同键不同哈希：`IdempotencyKeyConflict`（409），要求客户端换键。
- 同键 `CONFLICT_FAILED`：允许重新执行，`attempt_count` 递增，决策按 `attempt_no`
  留痕；每次失败都执行孤儿清理，因此重复冲突重试不会累积段文件/目录行。
- 消息级幂等：已成功应用的 `event_id` / `correction_id` 记入 `applied_change_events`，
  同一报文在新键的流中重投时裁决为 `REPLAYED`。
- 未显式提供 `expected_version` 时，网关在执行前读取当前指针版本作为 CAS 期望值；
  并发竞争落败方走冲突清理，其同键重试会读到新版本后成功。

回执可经 `GET /api/publish_receipt?depot_id=...&idempotency_key=...` 回查。

## 6. 回执结构（摘要）

```json
{
  "receipt_id": "rcp-<hash>",
  "idempotency_key": "...",
  "depot_id": "SH-PD-07",
  "status": "PUBLISHED | NO_CHANGES | CONFLICT_FAILED",
  "idempotent_replay": false,
  "attempt_count": 1,
  "policy": { "policy_name": "watermark_plus_correction_lane_v1", "decision_table": [...], "rules": [...] },
  "counts": { "received": 8, "accepted": 4, "accepted_ordinary": 2,
              "accepted_correction": 2, "stale_rejected": 1,
              "superseded_correction_rejected": 1, "replayed": 1, "quarantined": 1 },
  "epoch_id": "ep-...", "segment_id": "seg-...", "parent_segment_id": "seg-...",
  "activation": { "new_version": 1, "fingerprint": "...", "...": "..." },
  "cleanup": null,
  "conflict_code": null, "conflict_detail": null,
  "decisions": [
    { "arrival_index": 1, "event_id": "...", "sku_id": "...",
      "decision": "REJECTED_STALE", "reason_code": "REJECT_STALE_BEHIND_WATERMARK",
      "basis": "...（含当前水位与本报文次序键）", "order_key": { "sequence_no": 301, "event_ts": "..." } }
  ]
}
```

## 7. 样例与验证

- 样例流：`sample_data/out_of_order_stream.json`（8 条报文覆盖全部裁决分支，
  含冲突探针 `conflict_probe`）。
- CLI 演示：`PYTHONPATH=src python3 -m fresh_index_ledger.cli stream-demo`
  （临时目录回放：首次发布 → 同键 HTTP 回放 → 回执查询 → 修正价检索 →
  409 冲突清理 → 同键冲突重试）。
- 单文件执行：
  `PYTHONPATH=src python3 -m fresh_index_ledger.cli publish-stream --db <db> --segments <dir> --input sample_data/out_of_order_stream.json`
  （冲突时退出码 2 并打印 `CONFLICT_FAILED` 回执）。
- 测试：`tests/test_publish_gateway.py`（23 个用例，纯裁定表、服务集成、
  HTTP 映射、CLI 场景、旧 `/api/publish` 孤儿加固、独立段不可变）。

## 8. 新增存储表

`publish_receipts`（回执与幂等键）、`publish_event_decisions`（逐报文裁决与依据，
按 `(receipt_id, attempt_no, arrival_index)` 唯一）、
`sku_order_watermarks`（仓级 SKU 普通/修正双坐标水位）、
`applied_change_events`（已应用事件身份与载荷哈希，支撑跨请求重放）。
均由 `EpochLedgerStore` 的 `SCHEMA_SQL` 以 `CREATE TABLE IF NOT EXISTS` 维护，
与既有 8 张表同库 WAL。
