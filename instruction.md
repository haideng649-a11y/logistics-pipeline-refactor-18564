# B4 数据管道重构：三级转运仓干线物流调度系统 (`#09551` / Seed `18564`)

## 1. 生产故障背景

你接手了一套服务于三级干线转运链路（`HUB-SH -> HUB-SZ -> HUB-LAX`）的物流分拣与派车调度数据管道（工作目录 `workspace/`）。在夜间迟到补数（Backfill）与实时分拣（Real-Time Ingest）并发运行期间，线上连续发生三类严重生产事故：

1. **撤销托盘未扣减与抖动重发双计**：手持与龙门扫描仪在弱网抖动下会重发相同的入站扫描（`SCAN_IN`），而质检拦截异常托盘后会发出撤销冲正事件（`SCAN_VOID`）。当前系统要么因粗粒度去重直接吞掉合法的 `SCAN_VOID` 导致扣留托盘被照常排车出港，要么在补数重放时对同一扫描重复累加导致舱位双计；当同一事件键携带被篡改/损坏的不同载荷到达时，也缺乏冲突隔离机制。
2. **跨零点迟到件双计、超载发车与半成品脏读**：次日凌晨（如 `00:12Z`）回填到达的前一日晚间波次迟到运单（如事件时间 `23:55Z`，归属 `W23` 波次）与实时处理时间混用，导致部分运单在实时与回填间被重复计重，或把超出 `5000 kg` 核载上限的整票货物硬塞进原车次（甚至把单票不可拆分的运单拆散到两辆车）。此外，管道重算时直接就地删除并逐行覆写派车表，导致调度大屏与下游发车系统并发轮询 `GET /api/v1/dispatch/manifest` 时读到 `0` 件或半成品清单。
3. **回填进程强杀重启后丢分片或重复入账**：夜间回填分片在进程遭遇 `SIGKILL` 强杀（无论是数据库事务提交前被杀，还是数据库已提交但外部流游标确认 `XACK` 前被杀）并重新拉起续跑后，现有管道会出现分片丢失或重复入账扣减。

你的任务是在 `workspace/` 内重构事件摄入（`ingest/`）、批流归约与断点回填管道（`pipeline/`）、派车查询接口（`dispatch_api/`）及必要的数据库迁移脚本（`migrations/`），使系统严格满足下方全部业务不变量与接口契约。

## 2. 业务规则与守恒不变量（禁止违背）

### 2.1 不可变事件账本、幂等去重、异载荷隔离与 `SCAN_VOID` 冲正
- 所有有效扫描事件写入只追加事件账本 `raw_scan_events`，业务唯一键为 **`(waybill_id, scan_seq, event_type)`**。
- **幂等去重与同键异载荷隔离**：
  - 若到达事件的 `(waybill_id, scan_seq, event_type)` 已存在于 `raw_scan_events`，且规范化载荷指纹（`hub_id, route_code, event_ts, pallet_count, weight_kg, target_seq`）完全一致，则视为扫描仪抖动重发，幂等忽略（零增量）。
  - 若 `(waybill_id, scan_seq, event_type)` 相同但规范化载荷不一致（硬件串码或脏包），**严禁覆盖原记录或累加计重**，必须将该异常包写入隔离表 `quarantined_scan_events` 并保持原账本不变。
- **`SCAN_VOID` 不可变冲正归约**：
  - `SCAN_IN` 表示正向上站扫描（`pallet_count > 0, weight_kg > 0`）。
  - `SCAN_VOID` 表示针对同一 `waybill_id` 下指定 `target_seq`（对应某条 `SCAN_IN` 的 `scan_seq`）的不可变冲正扣减事件（携带正数扣减量 `pallet_count, weight_kg`，归约时作为负向冲正 `-pallet_count, -weight_kg`）。
  - 按事件时间归约某票运单时（兼容乱序到达，即 `SCAN_VOID` 先于或后于 `SCAN_IN` 落库均可正确关联）：仅当 `target_seq` 命中该运单已入账的 `SCAN_IN` 时扣减生效；单条 `SCAN_IN` 的累计被冲正托盘数与重量不得超过该条 `SCAN_IN` 自身原始值；孤儿 `target_seq`（指向不存在的 `SCAN_IN`）不产生负库存。
  - 若冲正后运单净重 `net_weight_kg == 0`（或 `net_pallets == 0`），该运单全额撤销，不参与装车分配。
  - **公开核验算例一（`WB-9551-A`，`HUB-SH` 波次 `W22`）**：`4` 托 × `600 kg` = `2400 kg`；`22:05Z` 首次入站（`scan_seq=101, SCAN_IN`）；`22:18Z` 抖动重发 `scan_seq=101`；`22:41Z` 到达 `scan_seq=102, SCAN_VOID`（`target_seq=101`，撤销 `1` 托 / `600 kg`）。归约后该单净值必须严格为 **`3` 托、`1800 kg`**。

### 2.2 事件时间波次归属、整票不可拆与 `5000 kg` 满载溢流守恒
- **事件时间（Event Time）归属**：运单归属波次仅由该单有效 `SCAN_IN` 的最早事件时间 `first_event_ts`（UTC 小时窗口 `HH:00:00Z..HH:59:59Z` -> `W{HH}`，除非事件显式指定绑定波次）决定，严禁因次日凌晨 `ingest_ts` 补数而跨波次双计或错分。
- **整票不可拆与确定性装车顺序**：
  - 每辆干线货车默认核载上限为 **`5000 kg`**（以 `fleet_trucks` 表中对应 `(hub_id, wave_id)` 注册车队的 `capacity_kg` 为准，按 `truck_seq ASC, truck_id ASC` 排序）。
  - **整票不可拆铁律**：同一票有效运单（`net_weight_kg > 0`）的全部托盘与净重必须完整装载于**同一辆车**，严禁拆分到多辆车。
  - **满载边界不溢流**：当某辆车当前已装重量加上当前运单净重**恰好等于** `capacity_kg`（例如 `5000 kg == 5000 kg`）时，属于合法满载（剩余运力 `0 kg`），**严禁误判为超载溢流**。
  - **确定性首次适应（First-Fit）分配规则**：在同一 `(hub_id, wave_id)` 内，所有净重 `> 0` 的有效运单按 `(first_event_ts ASC, waybill_id ASC)` 确定性排序，依次放入车队序列中**第一辆**满足 `loaded_weight_kg + net_weight_kg <= capacity_kg` 的货车；若预设车队均不足以容纳该整票运单（单票本身 `<= 5000 kg`），按序自动启用同波次溢流备用车 `TRK-OVF-01`, `TRK-OVF-02`, ...（核载 `5000 kg`）；若单票净重本身 `> 5000 kg`，抛出显式领域异常 `OversizedWaybillError`。
  - **重量与托盘守恒不变量**：同一 `(hub_id, wave_id, manifest_rev)` 下，所有已分配货车的装载总重 `SUM(loaded_weight_kg)` 必须严格等于该波次所有有效运单净重之和 `SUM(net_weight_kg)`，且每辆车 `remaining_capacity_kg == capacity_kg - loaded_weight_kg >= 0`。
  - **公开核验算例二（`WB-9551-B/C/D` 与满载边界车 `TRK-07`，`HUB-SH` 波次 `W23`）**：车队顺序为 `TRK-07, TRK-08, TRK-09`（核载均 `5000 kg`）。`TRK-07` 已装满 `5000 kg`（边界不溢流）；`23:50Z` 实时已计入 `WB-9551-B (2100 kg)` + `WB-9551-C (1900 kg)` = `4000 kg` 在 `TRK-08`（发布 `rev_001`）；次日 `00:12Z` 回填补入 `23:55Z` 迟到单 `WB-9551-D (1400 kg)`，`B+C+D` 合计 `5400 kg` 超出 `TRK-08` 核载 `400 kg`，系统须原子发布新版本 `rev_002`：`TRK-07 = 5000 kg`（余 `0 kg`）、`TRK-08 = 4000 kg`（余 `1000 kg`）、`WB-9551-D` 整票溢流至 `TRK-09 = 1400 kg`（余 `3600 kg`），`B+C+D` 总重严格守恒 `4000 + 1400 = 5400 kg`。

### 2.3 原子快照版本发布与并发无锁/一致性只读查询
- 实时流与迟到回填重算某个 `(hub_id, wave_id)` 时，必须生成全新的不可变候选版本号 `manifest_rev`（格式 `rev_001`, `rev_002`, `rev_003`, ... 单调递增；当且仅当该波次归约摘要 `digest_sha256` 较当前激活版本发生实质变化时推进新版本，幂等无变化重算不空转刷版本号），先完整写入该候选版本的车辆汇总与运单分配明细并完成守恒校验，再于**同一数据库事务**内原子更新 `active_manifest_pointer(hub_id, wave_id -> active_rev)`。
- `GET /api/v1/dispatch/manifest?hub_id=<HUB>&wave_id=<WAVE>`（未传参数时返回所有已激活 `(hub_id, wave_id)` 清单字典及汇总）只能读取 `active_manifest_pointer` 当前指向的已提交完整快照。在 20 路高并发轮询压测期间，`manifest_rev` 必须单调不减，每次返回的 `(运单集合, 车次分配, digest_sha256)` 必须严格等于某一完整已发布版本（如 `rev_001` 或 `rev_002`），绝不允许出现空清单、缺车缺单半成品或 HTTP 5xx。
- 摘要哈希计算口径必须保持与 `workspace/dispatch_api/schemas.py` 中 `compute_wave_digest(hub_id, wave_id, trucks, waybills)` 完全一致。

### 2.4 事务级回填检查点与 `SIGKILL` 崩溃幂等续跑
- 迟到补数按 `(window_id, batch_token)` 分片投递。分片事件入账、受影响波次快照生成/指针切换与 `backfill_checkpoint(window_id, batch_token)` 记录写入必须在**同一个原子数据库事务**内提交；仅当该数据库事务成功 `COMMIT` 后，工作进程才向消息流发送外部确认（`XACK`）。
- 无论工作进程在某分片**数据库提交前**遭遇 `SIGKILL`（未提交事务回滚，重启后重放补齐该分片），还是在**数据库提交后、外部流 `XACK` 确认前**遭遇 `SIGKILL`（重启后消息流重投未 `XACK` 分片，通过 `backfill_checkpoint` 识别已提交 `batch_token` 幂等跳过并补发 `XACK`），最终账本与已发布清单状态均须与无故障连续运行 100% 一致，零丢单、零重复扣减。

## 3. 工作区结构与运行说明

- `workspace/common/`：数据库连接层（兼容 PostgreSQL 16 与本地离线 SQLite 双后端，区分读写角色 `pipe_rw` 与只读校验角色 `verifier_ro`）及流消费抽象层（兼容 Redis Streams 与本地跨进程持久化流）。
- `workspace/migrations/`：SQL 迁移脚本目录（按文件名字典序执行）。
- `workspace/ingest/`：实时扫描事件接入与去重/隔离模块。
- `workspace/pipeline/`：事件时间归约、整票装车分配、原子版本发布与分片断点回填模块（含可独立启动的 `python3 -m pipeline.worker`）。
- `workspace/dispatch_api/`：派车清单只读 HTTP 接口服务（`GET /api/v1/dispatch/manifest` 与 `GET /healthz`）。
- `workspace/seed_data.py`：确定性合成数据生成器（`--seed 18564`，生成 12,000 票合成运单与 36,000 条扫描事件流，以及初始故障态快照 `workspace/S0/`）。

请直接在 `workspace/` 下完成重构与自测，保持对外 CLI、模块入口签名及 `GET /api/v1/dispatch/manifest` 响应契约向后兼容。
