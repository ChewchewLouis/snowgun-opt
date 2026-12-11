> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# snowgun-opt · 高山滑雪造雪枪喷嘴雾化构型优选微批梯度累积与批不变引擎

面向高山雪场多雪道造雪枪喷嘴雾化构型优选场景的 Python 3.11 纯标准库批处理数值对齐服务。引擎基于 `10^12` 缩放定点数整数累加器与二进制指数规范缩放，实现多雪道微批梯度累积、停枪空位掩码、冻堵异常雪道拦截、临界湿球工况保留以及 SQLite WAL 乐观锁快照回滚。

## 快速开始（本机 Python 3.11 直跑）

项目无任何第三方依赖，可在本机 Python 3.11+ 环境直接运行测试与 CLI 诊断命令：

```bash
# 1. 执行 unittest 全量单测
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 2. 执行 pytest 快速回归
PYTHONPATH=src pytest -q

# 3. 执行造雪构型优选演示、吞吐基准与故障回放
PYTHONPATH=src python3 -m snowgun_opt.cli demo --batch-span 3
PYTHONPATH=src python3 -m snowgun_opt.cli bench --items 400 --batches 8
PYTHONPATH=src python3 -m snowgun_opt.cli fault-replay
```

## 七模块物理隔离架构

全部业务模块遵循严格有向无环图（DAG：`resort_store -> slope_intake -> wetbulb_scale -> nozzle_reduce -> spray_accum -> ice_guard -> config_reconcile`）：

- `resort_store`：SQLite WAL 优选策略代次表、定点数权重快照、幂等重放键表、冻堵预警与回滚日志。
- `slope_intake`：多雪道工况遥测接入、停枪空位掩码、截止时间窗裁剪与规范去重。
- `wetbulb_scale`：湿球温度、水气压比、核子喷嘴孔径、雾化射程的版本化定点数缩放与极端指数防上下溢。
- `nozzle_reduce`：多雪道分片精排打分与梯度归约，基于 `10^12` 整数刻度和规范排序归并确保结合律等价。
- `spray_accum`：喷嘴构型权重微批梯度累积、权重衰减步进与策略代次隔离。
- `ice_guard`：冻堵高危雪道降权或阻断，同时对临界湿球区间（`-2.5°C ~ -0.5°C`）的稳定构型实施专项保留。
- `config_reconcile`：护栏前后排序对账、五态等价回放与 `O(N)` 吞吐/P95/内存基准。

## 关键工程特性

- **零漂移五态等价**：单条流、微批切分、整批运行、乱序重排与注入停枪空位五种模式输出完全一致的定点数刻度与排名序列。
- **极端尺度与退化轴保护**：大偏移输入（`1e9 + delta`）、极端量级（`1e120` / `1e-120`）以及恒定零方差维度均在纯整数指数域中安全归一。
- **并发冲突与回滚无脏残留**：乐观锁冲突拒绝时同步还原内存权重；回滚到历史代次时彻底清空未提交梯度缓冲。
- 完整架构演进边界与数据契约请参阅 `docs/DESIGN.md` 与 `docs/SPEC.md`。

## HTTP 诊断服务与接口

本地启动标准库 `ThreadingHTTPServer` 服务：

```bash
PYTHONPATH=src python3 -m snowgun_opt.cli serve --host 127.0.0.1 --port 8000
```

公开端点：`GET /healthz`、`GET /routes`、`GET /api/nozzle/state`、`POST /api/nozzle/rank`、`POST /api/nozzle/rollback`、`POST /api/nozzle/policy`、`POST /api/nozzle/parity`。

并发与分段续跑端点：`POST /api/nozzle/delivery/segment`（支持 `segment_index/segment_total` 与 `chunk_*`、`part_*` 别名及批量 `segments`）、`POST /api/nozzle/delivery/finalize`、`POST /api/nozzle/delivery/resume`、`GET /api/nozzle/delivery/batch`、`GET /api/nozzle/delivery/batches`；发榜闸门与依据链：`POST /api/nozzle/publish/decide`、`GET /api/nozzle/publish/decisions`、`GET /api/nozzle/leaderboard`。完整契约见 `docs/SPEC.md` 第 2~5 节。

### 并发隔离 · 分段持久化 · 发榜留据

- **并发落库互不干扰**：SQLite 单连接由可重入锁串行化（`busy_timeout=30s` + `BEGIN IMMEDIATE` 重试）；引擎按策略代次持有独立累加器与运行时锁，请求在入口钉死 `policy_gen`，多雪道并发提报全部成功且 epoch 线性连续，换策略不串榜。
- **分段送数重启不丢进度**：每个分段原始载荷与哈希在接收时即落 `opt_delivery_segments`（同索引重放幂等、异载荷 409）；重启后新引擎从最新 `ACTIVE` 快照水合权重/epoch，`/delivery/resume` 重组分段并按绑定策略一次性整批计算，排位与权重 tick 与同策略整批逐值一致；finalize 的快照+批次+发榜决策在同一事务提交且按 `delivery-finalize:<batch_id>` 幂等。
- **发榜时机由系统裁决并留依据**：`PublishDecider` 按“齐全即发 / 截止覆盖率法定人数 / 截止部分先发 / 未齐等待 / 后到数据推翻旧榜”输出确定性决策，每次判定（含 HOLD）连同覆盖率、截止时间、榜单摘要与 top_configs 写入 `opt_publish_decisions`，形成可追溯的版本链。
- **零额外开销边界**：全部新增逻辑为 O(N) 增量与常量级锁/台账写入，`bench` 的吞吐、P95 与峰值堆内存与改造前同量级（400 项/8 批约 46 ms、峰值约 235 KB）。

## 可选容器部署

如需通过容器拉起单实例服务（宿主机端口 `18523` 映射至容器 `8000`）：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18523/healthz
docker compose down --remove-orphans
```
