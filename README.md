> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# orchard_mist_feats · 山地果园防霜喷淋推荐特征升版兼容与气象兜底引擎

面向山地果园农技员与防霜喷淋调度推荐系统的纯 Python 3.11 标准库特征工程后端引擎。系统围绕辐射冷却夜间的坡面微气候遥测流，解决多代微气候契约（`v1` / `v2` / `v3`）在线升版与回滚对齐、因果防未来霜冻损失穿越、高偏置恒定传感器稳定归约、辐射站断连三级气象兜底（实况塔台 → 等高邻近节点 → 坡面历史基线）、批不变特征打包、SQLite WAL 乐观锁版本台账、SHA-256 哈希链溯源导出以及空分桶安全离线漂移探针。

## 核心子包架构

`src/orchard_mist_feats/` 包含 9 个物理独立的业务子包与顶层编排层：

- `slope_stream_guard`：强制因果时间截断守卫，隔离决策时刻之后的未来气象点位与黎明后霜冻定损标签，确保历史特征帧零穿越。
- `dew_schema_bridge`：跨代微气候契约（`v1` 华氏度/相对湿度、`v2` 摄氏度/露点、`v3` 湿球温度与饱和水汽压差）算子迁移、派生特征图环路检测与 `config_hash` 缓存。
- `frost_welford_stat`：面向冠层温度与净辐射通道的单趟 Welford 在线均值/方差与 Z-Score 归约器，抵抗 `1e5` 大基准偏移相消与全常数零方差通道除零异常。
- `station_outage_mux`：辐射/气象站断连三级气象兜底复用器（实况站 → 同等高带邻近站点海拔递减率修正 → 坡面历史基线），集成自由能分布外（OOD）异常拒判与 `config_hash` 路由缓存。
- `mist_batch_pack`：掩码隔离的坡面序列批不变打包器，锁定推理期统计量并屏蔽无效填充槽位，确保 `batch=1` 与混长短含毒化填充 `batch=8` 输出严格一致。
- `orchard_feat_vault`：基于 SQLite WAL `BEGIN IMMEDIATE` 事务与单调 `expected_version` 乐观锁的契约版本库，支持升版、回滚、不可写路径降级兜底及下游三模块缓存失效广播。
- `frost_feat_audit`：SHA-256 哈希链特征溯源审计台账，支持 `config_hash` 摘要缓存、篡改检测及临时文件 `fsync + os.replace` 原子 JSON 导出。
- `orchard_drift_eval`：离线特征漂移（PSI）与防霜预警校准探针（PR-AUC / F1 / ECE / Brier），对空切片与全负样本分桶提供显式安全状态码。
- `spray_revision`：喷淋推荐修订对账台账。原帧立即签发为 `revision=1` 供调度不等补报直接执行；迟到邻站补报以 `backfill_id` 幂等键与 `expected_revision_no` 乐观锁落为单调新修订，按站点覆盖关系逐坡面比对推荐布尔翻转，只对真正换判的坡面生成 `START_SPRAY/STOP_SPRAY` 指令（漏降温的 `False→True` 必发、站点更换但结论稳定的坡面不重发、未覆盖坡面原样结转、无关覆盖坡面忽略）；并发重试只生效一次且调度回读与审计哈希认同一份结果；每条修订冻结当时的契约版本/`config_hash`/阈值口径，契约回滚后已发帧仍按原口径查回，陈旧请求被 `STALE_REVISION` 拒绝。

## 快速运行与验证

### 1. 运行完整单元测试（Python 3.11 纯标准库）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 结构化命令

```bash
# 正常多代微气候与三级气象兜底端到端演示
PYTHONPATH=src python3 -m orchard_mist_feats.cli demo

# 脏数据、断连兜底、OOD 异常与不可写存储降级演示
PYTHONPATH=src python3 -m orchard_mist_feats.cli degraded

# 对指定输入 JSON 执行防霜特征帧构建
PYTHONPATH=src python3 -m orchard_mist_feats.cli featurize --input sample_data/mixed_microclimate_stream.json

# 查询 / 升版 / 回滚特征契约版本
PYTHONPATH=src python3 -m orchard_mist_feats.cli contract --action status
PYTHONPATH=src python3 -m orchard_mist_feats.cli contract --action upgrade --target-schema v3 --expected-version 1
PYTHONPATH=src python3 -m orchard_mist_feats.cli contract --action rollback --to-version 1 --expected-version 2

# 离线漂移与霜冻校准分桶探针
PYTHONPATH=src python3 -m orchard_mist_feats.cli probe --input sample_data/frost_eval_slices.json

# 喷淋推荐原帧签发 + 异站补报坡面级修订对账演示（含并发幂等与审计认同）
PYTHONPATH=src python3 -m orchard_mist_feats.cli revision-demo
PYTHONPATH=src python3 -m orchard_mist_feats.cli revision --action scenario --input sample_data/spray_revision_scenario.json
PYTHONPATH=src python3 -m orchard_mist_feats.cli revision --action current --episode-id frost-night-2026-04-03
PYTHONPATH=src python3 -m orchard_mist_feats.cli backfill --input /path/to/backfill_request.json
```

### 3. 启动标准库 HTTP API 服务（默认端口 8000，Compose 映射 `20019:8000`）

```bash
PYTHONPATH=src python3 -m orchard_mist_feats.server
```

常用端点：
- `GET /healthz`：服务健康检查与当前契约版本/降级状态
- `GET /routes`：完整路由表与请求说明
- `POST /api/v1/featurize`：执行端到端因果防霜特征帧生成、气象兜底、批打包与审计入链
- `POST /api/v1/stream/guard`：执行单模块因果流截断检查
- `POST /api/v1/schema/migrate`：执行 `v1/v2/v3` 契约对齐与派生特征 DAG 检验
- `POST /api/v1/stat/welford`：执行 Welford 统计拟合与标准化
- `POST /api/v1/station/resolve`：执行三级气象断连兜底与 OOD 自由能拒判
- `POST /api/v1/batch/pack`：执行批不变特征帧打包
- `GET /api/v1/contract/state`、`POST /api/v1/contract/upgrade`、`POST /api/v1/contract/rollback`：契约台账管理
- `GET /api/v1/audit/entries`、`POST /api/v1/audit/export`：哈希链稽核与原子导出
- `POST /api/v1/eval/drift`：离线漂移与校准探针
- `POST /api/v1/revision/issue`：签发原帧喷淋推荐（ episode `revision=1`，重复签发幂等回放）
- `POST /api/v1/revision/backfill`：提交幂等补报修订（`backfill_id` 去重 + `expected_revision_no` 乐观锁 + 坡面差异分发）
- `GET /api/v1/revision/current`、`/history`、`/detail`、`/dispatch`：调度回读现行修订、修订轨迹、原口径冻结帧与指令状态
- `POST /api/v1/revision/agreement`：校验调度回读摘要与审计哈希链认同一致
- 兼容别名：`POST /api/v1/backfill`、`POST /api/v1/recommendations/issue|backfill`、`GET /api/v1/recommendations/current`

### 4. Docker Compose 启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:20019/healthz
docker compose down --remove-orphans
```
