# 山地果园防霜喷淋推荐特征升版兼容与气象兜底引擎 设计文档

## 1. 项目定位与核心目标
- **应用领域**：AI/ML - 搜索与推荐（在线推荐特征流与微气候契约治理）
- **工程定位**：面向山地果园防霜喷淋推荐场景的纯标准库特征处理与版本台账引擎，通过 SQLite WAL 持久化契约世代与历史坡面基线，保障多代气象传感器契约升版平滑对齐与站网断连时的高可靠特征输出。
- **目标场景**：山地苹果/柑橘/樱桃果园农技员与防霜喷淋调度引擎在夜间辐射降温期间接入多代气象站遥测流，在存在断连、OOD 传感器尖峰与契约切换时持续产出稳定、可回溯的防霜特征帧。

## 2. 系统模块划分与调用入口

| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `slope_stream_guard` | 严格因果时间截断，防止未来观测与黎明后霜冻定损标签泄露 | `POST /api/v1/stream/guard` | `src/orchard_mist_feats/slope_stream_guard/service.py` | `tests/test_slope_stream_guard.py` |
| `dew_schema_bridge` | `v1`/`v2`/`v3` 露点湿球物理算子升版兼容、DAG 环检与 `config_hash` 缓存 | `POST /api/v1/schema/migrate` | `src/orchard_mist_feats/dew_schema_bridge/service.py` | `tests/test_dew_schema_bridge.py` |
| `frost_welford_stat` | 冠层温度与净辐射通道单趟 Welford 方差/Z-Score 归约与零方差防护 | `POST /api/v1/stat/welford` | `src/orchard_mist_feats/frost_welford_stat/service.py` | `tests/test_frost_welford_stat.py` |
| `station_outage_mux` | 三级气象断连兜底（实况塔台 → 等高邻近站 → 坡面历史基线）与 OOD 自由能拒判 | `POST /api/v1/station/resolve` | `src/orchard_mist_feats/station_outage_mux/service.py` | `tests/test_station_outage_mux.py` |
| `mist_batch_pack` | 掩码隔离的批不变特征帧打包（`batch=1` 与混长补齐 `batch=8` 等价） | `POST /api/v1/batch/pack` | `src/orchard_mist_feats/mist_batch_pack/service.py` | `tests/test_mist_batch_pack.py` |
| `orchard_feat_vault` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁契约升版/回滚与下游缓存失效广播 | `CLI contract` / `POST /api/v1/contract/upgrade` | `src/orchard_mist_feats/orchard_feat_vault/service.py` | `tests/test_orchard_feat_vault.py` |
| `frost_feat_audit` | SHA-256 哈希链特征溯源记录、`config_hash` 摘要缓存与原子 `os.replace` 导出 | `GET /api/v1/audit/entries` / `POST /api/v1/audit/export` | `src/orchard_mist_feats/frost_feat_audit/service.py` | `tests/test_frost_feat_audit.py` |
| `orchard_drift_eval` | 离线漂移（PSI）与霜冻预警校准探针（空切片/全负桶安全语义） | `CLI probe` / `POST /api/v1/eval/drift` | `src/orchard_mist_feats/orchard_drift_eval/service.py` | `tests/test_orchard_drift_eval.py` |
| `spray_revision` | 喷淋推荐修订对账台账：原帧即发、异站补报幂等修订、坡面级换判差异、并发只生效一次、调度回读与审计同摘要、契约回滚后原口径查回 | `CLI revision-demo` / `revision` / `backfill` / `POST /api/v1/revision/*` | `src/orchard_mist_feats/spray_revision/service.py` | `tests/test_spray_revision_ledger.py` |

## 3. 关键边界条件与防错设计

| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 混入决策时刻之后的点位或黎明定损标签 | 未来霜冻损失与后验降温趋势提前泄露进历史特征 | 按 UTC 统一截断并校验 `label_settled_ts_utc <= decision_ts_utc`，隔离未来记录 | `src/orchard_mist_feats/slope_stream_guard/service.py` | `tests/test_slope_stream_guard.py::TestSlopeStreamGuard::test_future_records_never_mutate_past_features` |
| 派生微气候算子配置出现循环依赖 | 拓扑计算无限递归或栈溢出 | 在执行前运行三色 DFS 环检测并立刻抛出含环路径的异常 | `src/orchard_mist_feats/dew_schema_bridge/service.py` | `tests/test_dew_schema_bridge.py::TestDewSchemaBridge::test_feature_dag_cycle_detection_returns_path` |
| `1e5` 高偏置通道与全常数传感器通道 | 二阶矩公式灾难性相消产生负方差 `NaN` 或零方差除零 | 单趟 Welford 算法累计 `M2`，`eps` 置于 `sqrt(var + eps)` 内且常量通道输出 `0.0` | `src/orchard_mist_feats/frost_welford_stat/service.py` | `tests/test_frost_welford_stat.py::TestFrostWelfordStat::test_large_offset_and_constant_channel_no_nan` |
| 在线站点输出极端尖峰（OOD）或彻底断连 | 未校准评分对异常尖峰高置信放行导致误喷淋或漏防霜 | 温度缩放校准结合 Helmholtz 自由能拒判异常实况，逐级降级至等高邻站与坡面基线 | `src/orchard_mist_feats/station_outage_mux/service.py` | `tests/test_station_outage_mux.py::TestStationOutageMux::test_ood_spike_rejected_and_falls_back_through_three_tiers` |
| 动态补齐批推理中填充毒化值干扰 | 短坡面序列受同批长坡面或填充哨兵值污染 | 推理期锁定全局统计量并全程沿 `valid_mask` 归约，`batch=1` 与 `batch=8` 误差 `<1e-9` | `src/orchard_mist_feats/mist_batch_pack/service.py` | `tests/test_mist_batch_pack.py::TestMistBatchPack::test_batch_invariance_single_vs_padded_batch8` |
| 契约并发写冲突或存储父路径不可写 | 陈旧版本覆盖当前契约；阻塞文件导致服务启动崩溃 | WAL `BEGIN IMMEDIATE` 校验 `expected_version` 拒旧；不可写路径自动退化到临时库并标记 | `src/orchard_mist_feats/orchard_wal_db.py` | `tests/test_orchard_feat_vault.py::TestOrchardFeatVault::test_stale_version_rejected_and_unwritable_path_fallback` |
| 契约升版或回滚后下游继续命中旧缓存 | 新旧版微气候阈值与算子混合输出 | 版本切换生成新 `config_hash` 并同步清空迁移、兜底与审计三处缓存 | `src/orchard_mist_feats/orchard_feat_vault/service.py` | `tests/test_orchard_feat_vault.py::TestOrchardFeatVault::test_upgrade_and_rollback_invalidate_three_caches` |
| 离线评测分桶出现空切片或全负样本 | `Precision/Recall/F1/PSI` 除零崩溃或精度虚高 | 显式标注 `EMPTY_SLICE` 与 `ALL_NEGATIVE_BUCKET` 并返回安全隔离指标 | `src/orchard_mist_feats/orchard_drift_eval/service.py` | `tests/test_orchard_drift_eval.py::TestOrchardDriftEval::test_empty_slice_and_all_negative_bucket_safe` |
| 防霜生成入口每补跑一次就追加一条审计，调度无法判断哪份喷淋推荐现行有效 | 重复补跑制造多份互相矛盾的推荐，调度可能读到旧帧或重复执行 | 每个 episode 只有一条单调修订指针；原帧签发为 `revision=1`，补报只产生新修订；修订与审计链链接在同一 `BEGIN IMMEDIATE` 事务原子提交，调度回读携带同一 `content_digest/result_digest` 与审计 `seq_no/entry_hash` | `src/orchard_mist_feats/spray_revision/service.py` | `tests/test_spray_revision_ledger.py::TestSprayRevisionReconciliation::test_original_issue_creates_one_revision_and_initial_dispatch` |
| 断档时调度等不起补报，而迟到邻站数据可能推翻原判断；补报与原帧站点集合不同 | 朴素整帧替换会漏掉 `False→True` 的降温坡面，或让站点来源变化但结论不变的无关坡面重复喷淋 | 以 `station_coverage` 合并站点→坡面索引，逐坡面比较新旧推荐布尔与证据分：翻转才生成 `START_SPRAY/STOP_SPRAY`；来源变化但结论稳定记 `SOURCE_CHANGED_RECOMMENDATION_STABLE/NO_DISPATCH`；补报未覆盖坡面原样结转；覆盖到 episode 外坡面只记 `coverage_unmatched` 不产生指令 | `src/orchard_mist_feats/spray_revision/service.py::_build_diffs` | `tests/test_spray_revision_ledger.py::TestSprayRevisionReconciliation::test_different_station_set_pinpoints_exactly_the_slopes_to_switch` |
| 同一补报并发重试或网络重放 | 并发双写导致重复修订、重复审计与重复喷淋指令 | `(episode_id, backfill_id)` 幂等表 + `BEGIN IMMEDIATE` 串行化 + 指纹校验；赢家提交一次，其余线程/重试回放同一修订（含同一审计序号与摘要）；`sqlite3.IntegrityError` 后回读幂等结果兜底 | `src/orchard_mist_feats/spray_revision/service.py::_ingest_tx` | `tests/test_spray_revision_ledger.py::TestBackfillIdempotencyAndConcurrency::test_concurrent_identical_retries_take_effect_once` |
| 陈旧补报请求（基于旧修订号）晚到，试图覆盖现行修订 | 旧请求把已被新证据推翻的判断盖回当前指针 | 提交时校验 `expected_revision_no == 指针当前版本`，不符抛 `STALE_REVISION`（HTTP 409）且不写任何表；幂等键重放优先于版本校验，保证合法重试不被拒 | `src/orchard_mist_feats/spray_revision/contracts.py::RevisionConflictError` | `tests/test_spray_revision_ledger.py::TestStaleRevisionGuardAndPersistence::test_stale_backfill_cannot_overwrite_current_revision` |
| 契约升版/回滚后回看已发帧 | 用现行契约阈值重算历史帧，原口径丢失；回滚生成的新 epoch `config_hash` 与原 epoch 不同 | 每条 `SprayRecommendation` 与 `RevisionSnapshot` 冻结 `contract_version/config_hash/thresholds`；读取修订/已发帧只反序列化存储快照，绝不按现行契约重算；契约回滚只移动契约指针，不改动推荐修订轨迹 | `src/orchard_mist_feats/spray_revision/contracts.py::ContractRef` | `tests/test_spray_revision_ledger.py::TestContractRollbackHistoricalFidelity::test_revisions_freeze_contract_and_rollback_does_not_rewrite_history` |

## 4. 核心一致性与工程不变式
- **因果隔离不变式**：任意 `ts_utc > decision_ts_utc` 的气象观测或未来定损记录变更，不得改变 `decision_ts_utc` 及之前任何历史特征值。
- **批不变性不变量**：同一果园坡面序列在 `batch=1` 独立打包与混合不同长度并填充噪声的 `batch=8` 中打包结果最大绝对误差 `< 1e-9`。
- **版本单调与缓存一致性**：每次契约升版/回滚在 SQLite `BEGIN IMMEDIATE` 事务中递增 `version`，重算 `config_hash` 并强制失效 `dew_schema_bridge`、`station_outage_mux`、`frost_feat_audit` 缓存。
- **溯源链连续性与原子导出**：审计账本满足 `entry_hash[i] = sha256(prev_hash[i] || payload[i] || config_hash[i])`，JSON 导出经同目录临时文件 `fsync + os.replace` 完成。
- **修订单指针与恰好一次生效**：每个 `episode_id` 的 `spray_episode_pointer` 只指向当前最大 `revision_no`；原帧恒为 `revision=1` 且同一 episode 的重复原帧调用按确定性幂等键回放；同一 `(episode_id, backfill_id)` 的并发/重试至多产生一条修订、一条审计链链接与一组指令，所有调用方读到同一 `revision_id`、`audit_seq_no` 与 `result_digest`。
- **坡面差异最小分发不变式**：一次补报的 `dispatch_plan` 只包含推荐布尔发生翻转的坡面（`False→True` 发 `START_SPRAY`，`True→False` 发 `STOP_SPRAY`）以及新纳入且建议喷淋的坡面；结论不变（含站点来源变化）与补报未覆盖的坡面一律 `NO_DISPATCH`，episode 覆盖范围外的站点映射不产生推荐或指令。
- **调度回读—审计同结果不变式**：修订的 `content_digest` 覆盖冻结的契约引用与全部坡面推荐，`result_digest` 覆盖差异/指令/站点集差；审计链中 `frame_id = revision_id` 的载荷携带相同两个摘要，`verify_audit_agreement` 对每个修订重算并比对，且哈希链整体 `chain_valid`。
- **历史口径冻结不变式**：任意修订读取返回其提交时的 `contract_version/config_hash/thresholds`；契约升版或回滚（即使回滚以新单调 epoch 恢复旧参数并产生新 `config_hash`）都不改变已发修订的存储口径与修订指针。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库后端引擎，不依赖外部网络权重、第三方科学计算库或分布式协调服务。
- 面向单机多坡面准在线防霜特征服务与离线回放验证，跨区域多机房分布式共识不在本系统范围内。
