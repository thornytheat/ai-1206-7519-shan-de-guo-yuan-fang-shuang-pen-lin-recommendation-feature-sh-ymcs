# orchard_mist_feats 数据契约与数值规格说明书

## 1. 微气候遥测输入契约 (`v1` / `v2` / `v3`)

| 版本 | 核心字段 | 物理单位与约束 | 迁移目标 (`v3` 规范) |
|---|---|---|---|
| `v1` | `temp_f`, `rel_humidity_pct`, `wind_kmh`, `solar_langley_min` | 华氏度 `°F`、百分比 `[0, 100]`、`km/h`、`langley/min` | 线性/物理换算至 `°C`、`m/s`、`W/m²`，由 Magnus-Tetens 公式反推露点，由 Stull 经验式求湿球温度 |
| `v2` | `canopy_c`, `dewpoint_c` (或 `rh_ratio`), `wind_mps`, `net_rad_wm2` | `°C`、`[0, 1]` 比例、`m/s`、`W/m²` | 对齐字段名并补齐 `wet_bulb_temp_c`、`vapor_pressure_deficit_kpa`、`frost_margin_c` |
| `v3` | `canopy_temp_c`, `dewpoint_temp_c`, `wet_bulb_temp_c`, `net_radiation_wm2`, `wind_speed_mps`, `leaf_wetness_ratio` | 全 SI / 农气标准单位，湿度比例夹紧至 `[0.01, 1.0]` | 原生规范结构，附加派生 DAG 算子特征 |

## 2. 物理与数值公式

1. **Magnus-Tetens 露点温度 ($T_d$, °C)**：
   - 令 $a = 17.625, b = 243.04$，$\gamma(T, RH) = \ln(\max(0.01, RH)) + \frac{a \cdot T}{b + T}$
   - $T_d = \frac{b \cdot \gamma}{a - \gamma}$
2. **Stull 湿球温度近似 ($T_w$, °C)**：
   - 基于摄氏温度 $T$ 与百分比相对湿度 $RH_{\%}$ 计算湿球温度，用于判断果园开启水雾喷淋后蒸发潜热降温是否跌破冻害临界线（`frost_margin_c = wet_bulb_temp_c - critical_bud_temp_c`）。
3. **饱和水汽压差 (VPD, kPa)**：
   - $e_s(T) = 0.6108 \cdot \exp\left(\frac{17.27 T}{T + 237.3}\right)$，$VPD = \max(0.0, e_s(T) - e_s(T_d))$。
4. **单趟 Welford 均值与方差**：
   - $\delta = x_n - \mu_{n-1}$，$\mu_n = \mu_{n-1} + \frac{\delta}{n}$，$M_{2,n} = M_{2,n-1} + \delta (x_n - \mu_n)$。
   - 标准差 $\sigma = \sqrt{\max(0.0, M_2 / n) + \varepsilon}$，其中 $\varepsilon = 10^{-8}$；若通道方差 $\le 10^{-12}$，Z-Score 固定返回 `0.0`。
5. **Helmholtz 自由能 OOD 异常分与温度校准**：
   - 归一化残差能量得分 $E(x) = -T_{ood} \cdot \log \sum_k \exp(-z_k^2 / T_{ood})$（数值采用减局部极大值防溢出）。
   - 霜冻风险 logits 经温度参数 $T_{cal}$ 缩放后输出校准概率 $p = \sigma(s / T_{cal})$。

## 3. 容差与误差上界

- **Welford 方差相对 `Decimal(50)` Oracle 误差**：在大偏移 `1e5` 场景下绝对误差 `< 1e-6`。
- **批不变性误差上界**：`batch=1` 与含毒化填充 `batch=8` 输出逐特征差值 `< 1e-9`。
- **因果截断一致性**：未来点位变动后，决策前历史特征帧差值严格为 `0.0`。
- **OOD 拒判门限**：自由能偏离阈值由激活契约 `ood_energy_threshold` 统一控制，越界即标记 `ood_rejected=True` 并触发降级路由。

## 4. 退化与异常原因码清单

| 原因码 | 触发模块 | 含义与处理动作 |
|---|---|---|
| `FUTURE_OBSERVATION_DROPPED` | `slope_stream_guard` | 观测时间戳晚于 `decision_ts_utc`，已隔离剔除 |
| `FUTURE_LABEL_REDACTED` | `slope_stream_guard` | 黎明定损标签结算晚于决策点，已抹除防止泄露 |
| `CYCLIC_FEATURE_GRAPH` | `dew_schema_bridge` | 派生微气候算子存在环依赖，拒绝执行并返回环路径 |
| `ZERO_VARIANCE_CHANNEL` | `frost_welford_stat` | 传感器读数全常数，Z-Score 安全归零 |
| `LIVE_TOWER_STALE` | `station_outage_mux` | 主辐射站心跳超时，切至等高邻近节点或坡面历史基线 |
| `OOD_ENERGY_REJECTED` | `station_outage_mux` | 实况传感器触发自由能异常拒判，禁止高置信透传并降级 |
| `FALLBACK_SLOPE_BASELINE` | `station_outage_mux` | 主站与邻站均不可用，采用坡面历史基线兜底 |
| `STALE_CONTRACT_VERSION` | `orchard_feat_vault` | 并发提交版本过期，事务回滚拒绝覆盖 |
| `DEGRADED_STORAGE_FALLBACK` | `orchard_wal_db` | 主库路径不可写，切换至可写临时兜底库运行 |
| `EMPTY_SLICE` / `ALL_NEGATIVE_BUCKET` | `orchard_drift_eval` | 切片样本为空或无正例霜冻事件，返回安全隔离指标 |
| `STALE_REVISION` | `spray_revision` | 补报携带的 `expected_revision_no` 落后于 episode 当前修订号，事务回滚拒绝覆盖现行修订（HTTP 409） |
| `REVISION_EPISODE_NOT_FOUND` | `spray_revision` | 对未签发原帧的 episode 读取修订或提交补报，返回 404 |
| `EPISODE_ALREADY_ISSUED` | `spray_revision` | 同一 episode 已存在原帧修订，二次原帧签发被拒绝；更正必须走补报修订 |
| `BACKFILL_IDEMPOTENCY_KEY_MISMATCH` | `spray_revision` | 同一 `(episode_id, backfill_id)` 复用但请求指纹不同，拒绝用新载荷顶替已生效补报 |
| `REVISION_AUDIT_DISAGREEMENT` | `spray_revision` | 调度回读摘要与哈希链审计载荷/链上哈希不一致，`verify_audit_agreement` 返回 `agreed=false` 与失配明细 |

## 5. 喷淋推荐修订对账语义 (`spray_revision`)

1. **修订编号**：每个决策批次 `episode_id` 的原帧签发为 `revision_no=1`（`kind=original`）；每次被接受的补报在同一 WAL `BEGIN IMMEDIATE` 事务中递增为 `2,3,…`（`kind=backfill`），并更新 `spray_episode_pointer` 单指针。修订 ID 稳定为 `{episode_id}:rev{n}`，同时作为审计链 `frame_id`。
2. **推荐判定**：沿用特征流水线同一规则——`wet_bulb_temp_c <= frost_trigger_wet_bulb_c`（默认 `1.2°C`，边界含等号）或校准霜冻概率 `calibrated_frost_prob >= frost_probability_threshold`（默认 `0.55`）即 `recommended=true`；缺湿球/概率信号时由温度/露点/辐射经 Stull 与温度缩放校准算子派生。
3. **坡面差异与分发**：合并补报证据时，补报覆盖坡面以新判定替换，未覆盖坡面原样结转；逐坡面输出 `RECOMMENDATION_ADDED`（`False→True`，`START_SPRAY`）、`RECOMMENDATION_WITHDRAWN`（`True→False`，`STOP_SPRAY`）、`RECOMMENDATION_STABLE_*` / `STATION_SOURCE_CHANGED_*` / `SLOPE_CARRIED_FORWARD`（均 `NO_DISPATCH`）、`SLOPE_SCOPE_ADDED`。分发指令仅来自翻转与新增建议喷淋的坡面，指令 ID 为 `cmd:{episode}:rev{n}:{slope}:{action}`。
4. **幂等并发**：幂等键域为 `(episode_id, backfill_id)`，请求指纹为规范化 JSON 的 SHA-256；相同键+相同指纹的并发/重试返回已提交结果且 `idempotent_replay=true`，不新增修订、审计链接或指令；相同键+不同指纹抛 `BACKFILL_IDEMPOTENCY_KEY_MISMATCH`。
5. **乐观锁**：补报可携带 `expected_revision_no`（别名 `base_revision_no`），与指针当前号不符即抛 `STALE_REVISION`，旧请求不得盖掉现行修订；键命中的合法重试优先回放，不受版本号影响。
6. **审计认同与口径冻结**：`content_digest = SHA256(canonical({episode, revision_no, kind, decision_ts, contract{version,config_hash,thresholds}, recommendations{slope:…}, station_coverage}))`；`result_digest` 再覆盖差异、指令与站点集差。修订与审计链链接同事务原子写入；每条推荐冻结其计算时的 `contract_version/config_hash` 与阈值快照，契约升版/回滚不重算、不改写历史修订。
