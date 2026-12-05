# 网关慢请求日志查询服务

值班组一次性导出几天的网关慢请求时，所有查询共用一块临时盘。本服务用 FastAPI 接收
「日期范围 + 单次溢写上限」的查询作业，DuckDB 从本地 Parquet 日志取明细、按延迟倒序
返回；每个作业的溢写由 DuckDB 的 `max_temp_directory_size` 硬限制，所有并行作业的
额度合计不超过配置的总量。

## 快速开始（Docker Compose）

```bash
docker compose up --build
```

- `datagen` 服务先跑一次，生成 5 天 × 30 万行样例日志（带 ~1KB 的 payload 列，
  排序时必然溢写）到 `./data/dt=YYYY-MM-DD/logs.parquet`；
- `api` 服务随后在 `http://localhost:8000` 提供 API。

关键配置（compose 的 `environment`，也是 Dockerfile 的 ENV 默认值）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `TOTAL_SPILL_LIMIT` | `512MB` | 所有并行作业共享的溢写总额度 |
| `DUCKDB_MEMORY_LIMIT` | `128MB` | 每条 DuckDB 连接的内存上限，超过即溢写到临时盘 |
| `SPILL_DIR` / `DATA_DIR` | `/spill` / `/data` | 共享临时盘 / Parquet 日志目录 |
| `DUCKDB_THREADS` | `2` | 每条连接的线程数 |
| `MAX_RESULT_ROWS` | `10000` | 单次返回明细的硬上限 |
| `JOB_TTL_SECONDS` | `3600` | 已完成作业保留时长（0=不过期） |
| `RESIDUAL_REAP_INTERVAL_SECONDS` | `5` | 启动残留目录的重新盘点/清理重试间隔（秒） |

跑一遍完整演示（正常查询、超额拒绝、并行排队、取消、溢写超限）：

```bash
./scripts/demo.sh http://localhost:8000
```

再跑重启残留专项演示（自动拉起两个真实 uvicorn 进程、植入残留、走真实 HTTP
请求与权限恢复）：

```bash
# 依赖已按 requirements.txt 安装（含 duckdb/fastapi/uvicorn）
./scripts/demo_restart_recovery.sh
# 或指定解释器 / 工作目录
PYTHON=/path/to/venv/bin/python ./scripts/demo_restart_recovery.sh --workdir /tmp/gw-restart-demo
```

## API

### 提交查询 `POST /jobs`

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H 'content-type: application/json' \
  -d '{"date_from": "2026-12-01", "date_to": "2026-12-05",
       "max_spill": "400MB", "limit": 20}'
# 202 {"job_id":"1f34ab35a781","status":"queued","max_spill_bytes":419430400}
```

- `max_spill` 为该作业的溢写上限，接受字节数或 `"256MB"` 这类字符串；
  **超过 `TOTAL_SPILL_LIMIT` 直接 422 拒绝**（永远排不到）。
- `limit` 为返回明细条数（按延迟倒序取前 N 条），上限 `MAX_RESULT_ROWS`。

### 查进度 `GET /jobs/{job_id}`

```json
{"job_id":"...","status":"running","progress":0.1,"message":"spill quota granted, ...",
 "max_spill_bytes":419430400,"started_at":"...","error":null,"row_count":null}
```

状态机：`queued`（等额度）→ `running` → `succeeded` / `failed` / `cancelled`。

### 取结果 `GET /jobs/{job_id}/result`

仅 `succeeded` 可拿明细（`{"row_count":N,"rows":[...]}`，按 `latency_ms` 倒序）；
排队/运行中返回 409；**取消或失败的作业一律 409，不出明细**。

### 取消 `POST /jobs/{job_id}/cancel`

- 排队中：从额度队列里撤下；
- 运行中：`interrupt()` DuckDB 连接，查询立即中止；
- 两种情况下结果端点都返回 409。

### 额度视图 `GET /quota`

```json
{
  "total_bytes": 134217728,
  "available_bytes": 109051904,
  "leased_bytes": 41943040,
  "leases": [{"job_id": "b8ccedd91b11", "bytes": 41943040}],
  "residual_bytes": 25165824,
  "residuals": [
    {
      "name": "old-crashed-job-aaaa1111bbbb",
      "path": "/spill/old-crashed-job-aaaa1111bbbb",
      "bytes": 25165824,
      "state": "counted",
      "error": null,
      "cleanup_error": "PermissionError: [Errno 13] Permission denied: 'duckdb_temp_sort_0.tmp'"
    },
    {
      "name": "old-crashed-job-locked-eeee3333ffff",
      "path": "/spill/old-crashed-job-locked-eeee3333ffff",
      "bytes": null,
      "state": "unreadable",
      "error": "PermissionError: [Errno 13] Permission denied: '/spill/old-crashed-job-locked-eeee3333ffff'",
      "cleanup_error": "PermissionError: [Errno 13] Permission denied: '/spill/old-crashed-job-locked-eeee3333ffff'"
    }
  ],
  "unreadable_dirs": ["/spill/old-crashed-job-locked-eeee3333ffff"],
  "grant_paused": true,
  "residual_reap_interval_seconds": 5.0
}
```

三类占用分开核算：

- `leases` / `leased_bytes`：**运行中作业**按申报 `max_spill` 持有的租约；
- `residuals` / `residual_bytes`：**上次进程崩溃/重启后留在 `SPILL_DIR` 的旧目录**。
  `state="counted"` 表示已递归盘点出文件字节数（稀疏文件按表观 `st_size` 计），
  这部分字节已从 `available_bytes` 扣减；`cleanup_error` 记录最近一次删除失败原因；
- `unreadable_dirs`：**读不出用量的旧目录**（如目录权限为 `000`、属主不匹配导致
  `EACCES`），其 `bytes=null`。只要存在这类目录，`grant_paused=true`，额度管理器
  暂停发放新租约，所有新提交/排队作业保持 `queued`（作业状态消息会点名问题目录）；
- 恒等式：`available_bytes == total_bytes - leased_bytes - residual_bytes`。

## 额度与溢写语义

1. 每个作业运行前必须按自己申报的 `max_spill` 拿到额度；拿不到就在 `queued` 状态
   等候（FIFO，先申请先得，大额申请不会被后来的小额申请饿死）。
2. 并行作业持有的额度合计 + 已盘点残留占用 ≤ `TOTAL_SPILL_LIMIT`，因此它们的
   DuckDB 溢写总量不会超过共享盘的预算。
3. 作业按申报上限运行仍放不下时，DuckDB 抛出 `OutOfMemoryError`
   （`max_temp_directory_size`），作业标记 `failed`，`error` 含 "spill limit exceeded"。
4. 作业结束（成功/失败/取消）后，**先删除自己的溢写目录，再归还额度**；若本作业的
   目录因权限等原因删不掉，则把它登记为残留（按实际盘点字节扣减，读不出用量则暂停
   发放），由残留回收器继续重试。
5. **单实例重启后的残留核算**（本次修复）：进程重启后内存租约清空，但 `SPILL_DIR`
   里可能仍有上一个实例删不掉的 DuckDB 溢写目录。服务在开始接收流量前执行
   `ResidualReaper.startup_scan()`：
   - 对每个旧目录递归汇总普通文件字节数，能盘点的按字节登记为 `counted` 残留并
     **立即从可用额度扣减**；剩余额度仍按原 FIFO 队列顺序分给新导出；
   - 目录无法遍历/stat（权限不足等）时登记为 `unreadable`，`grant_paused=true`，
     在其恢复可盘点并被删除前不发放任何新额度（已在运行的作业不受影响）；
   - 启动扫描后立即做一次清理尝试；之后后台回收器按
     `RESIDUAL_REAP_INTERVAL_SECONDS`（默认 5s）周期性重新盘点 + 删除。
   - **权限恢复后无需人工干预**：回收器下一轮即可盘点并删除残留，已扣字节自动回到
     可用池、暂停解除并 `notify_all` 唤醒等待队列；排队中的作业用原来的 job_id 继续
     执行，**无需重新提交**。
   - 回收器只处理启动时发现的残留目录（以及作业自身清理失败后移交的同名目录），
     绝不会触碰正在运行的作业目录；文件系统操作全部在线程中执行，不阻塞事件循环。

实现说明：查询故意不在 SQL 里写 `LIMIT`——`ORDER BY + LIMIT` 会被 DuckDB 优化成
流式 top-N 堆，永远不溢写，额度机制就形同虚设。服务执行完整的外部排序
（数据超过 `memory_limit` 即溢写），再从有序游标里取前 N 条交付。

## 本地开发（不用 Docker）

```bash
pip install -r requirements.txt
python scripts/gen_data.py --days 5 --rows-per-day 300000 --out ./data
DATA_DIR=./data SPILL_DIR=/tmp/spill TOTAL_SPILL_LIMIT=512MB \
  DUCKDB_MEMORY_LIMIT=128MB uvicorn app.main:app --port 8000
```

测试：`python -m pytest tests/ -v`（16 个用例：原有的 10 个 API 用例
——成功排序、日期过滤、超额拒绝、溢写超限不出明细、并行不超总额、排队/运行中
取消、空结果、404；以及 `tests/test_residual_quota.py` 的 6 个残留核算用例
——字节盘点/不可读识别、FIFO 顺序与残留扣减、租约→残留原子交接、重启后
可盘点残留扣减且小作业成功、不可读目录暂停队列并在权限恢复后继续、干净 spill
目录契约不变）。

## 重启残留与权限恢复：手工请求样例

下面的序列在本地用非 root 用户即可复现事故：旧实例留下一个「能盘点但删不掉」
的只读目录和一个「连用量都读不出」的 `000` 目录；重启服务后核对 `/quota`，
提交作业观察排队，恢复权限后观察队列自动继续。

```bash
# 1) 准备一个 spill 卷并植入两类旧残留（24MiB 可读但目录只读；8MiB 目录 000）
SPILL=/tmp/spill-restart
rm -rf "$SPILL"; mkdir -p "$SPILL"
mkdir -p "$SPILL/old-job-counted-0001"
truncate -s 24M "$SPILL/old-job-counted-0001/duckdb_temp_sort_0.tmp"
chmod 555 "$SPILL/old-job-counted-0001"
mkdir -p "$SPILL/old-job-locked-0002"
truncate -s 8M  "$SPILL/old-job-locked-0002/duckdb_temp_1.tmp"
chmod 000 "$SPILL/old-job-locked-0002"

# 2) 以单实例启动（等价于事故后重启；DATA_DIR 用已生成的日志目录）
DATA_DIR=./data SPILL_DIR="$SPILL" TOTAL_SPILL_LIMIT=128MB \
  DUCKDB_MEMORY_LIMIT=256MB RESIDUAL_REAP_INTERVAL_SECONDS=1 \
  uvicorn app.main:app --host 127.0.0.1 --port 8000

# 3) 重启后立刻看额度：24MiB 残留已扣减（available=104MiB），
#    000 目录出现在 unreadable_dirs，grant_paused=true
curl -s http://127.0.0.1:8000/quota | python3 -m json.tool

# 4) 提交一个 16MB 的小导出（数据用 scripts/gen_data.py 生成的小数据集即可）
curl -s -X POST http://127.0.0.1:8000/jobs -H 'content-type: application/json' \
  -d '{"date_from":"2026-12-01","date_to":"2026-12-01","max_spill":"16MB","limit":5}'
# -> 202 {"job_id":"...","status":"queued",...}  （暂停发放，保持排队）
curl -s http://127.0.0.1:8000/jobs/<job_id> | python3 -m json.tool
# message 会说明因哪个不可盘点目录而暂停

# 5) 权限恢复（真实事故里通常是 chown 回服务 uid / 修复挂载权限；这里模拟 chmod）
chmod -R u+rwX "$SPILL/old-job-counted-0001" "$SPILL/old-job-locked-0002"

# 6) 最多一个回收间隔后：残留被自动删除、额度恢复、同一 job_id 自动跑完，无需重提
watch -n1 'curl -s http://127.0.0.1:8000/quota'
curl -s http://127.0.0.1:8000/jobs/<job_id> | python3 -m json.tool
curl -s http://127.0.0.1:8000/jobs/<job_id>/result | python3 -m json.tool
```

一键自动化版本（自动建数据集、起两个真实 uvicorn 进程、植入残留、发请求、恢复
权限并断言全部结果）：

```bash
./scripts/demo_restart_recovery.sh
# 输出中包含每一步可复制的 curl 行与 /quota、作业状态、结果；
# 正常结束时打印 "ALL DEMO CHECKS PASSED"，退出码 0。
```

### Docker Compose 下的对应操作

`docker compose up --build` 后，`datagen` 先生成 5 天样例日志，`api` 在
`http://localhost:8000` 提供服务，`/spill` 是命名卷 `spill`，环境变量已包含
`RESIDUAL_REAP_INTERVAL_SECONDS=5`。常用核对：

```bash
docker compose ps
curl -s http://localhost:8000/healthz
curl -s http://localhost:8000/quota | python3 -m json.tool
docker compose logs -f api          # 启动时会打印 "startup residual ..." 盘点日志
docker compose restart api          # 单实例重启：启动扫描 + 残留核算随之执行
```

注意：官方镜像默认以 **root** 运行，root 会绕过目录权限位，因此在 Compose 里用
`chmod 000/555` 无法制造「删不掉」的残留——启动回收器会直接清掉普通崩溃残留
（`/quota` 短暂扣减后随清理恢复，启动日志可见）。要在容器环境复现权限事故，需要
让 `api` 以非 root uid 运行，并让卷里的旧目录属主/权限对该 uid 不可删除
（例如用 root 辅助容器 `chown` 给另一个 uid）。本仓库附带的
`scripts/demo_restart_recovery.sh` 在本机以当前非 root 用户、真实 uvicorn 进程
完整复现了「只读可盘点残留扣减 + `000` 目录暂停发放 + chmod 恢复后队列继续」
两个场景，是推荐的验收方式；其 HTTP 请求序列与上面的手工 curl 完全一致。

> 交付沙箱内没有安装 Docker/daemon（无 `docker`/`podman`/`/var/run/docker.sock`），
> 因此 Compose 未在该沙箱实际构建运行；已校验 `docker-compose.yml` YAML 语法与
> 全部环境变量，并使用与 Dockerfile `CMD` 完全相同的 `uvicorn app.main:app`
> 入口、相同环境变量在本机完成了全部端到端实测（结果见交付说明）。

## 目录结构

```
app/
  config.py     # 环境变量配置、大小解析
  quota.py      # 溢写额度管理（asyncio 条件变量 + FIFO 等待队列 + 残留核算/暂停闸门）
  residuals.py  # 启动残留盘点（文件字节汇总/不可读识别）与周期性清理回收器
  executor.py   # 线程内执行 DuckDB 查询；取消/溢写异常分类；清理溢写目录（返回成败）
  jobs.py       # 作业生命周期：排队等额度→执行→清理→归还额度（清理失败转残留）
  main.py       # FastAPI 路由与生命周期（启动扫描、回收器、/quota 新视图）
scripts/
  gen_data.py                 # 生成可触发溢写的样例 Parquet 日志
  demo.sh                     # 端到端 API 演示（原流程）
  restart_recovery_demo.py    # 重启残留核算 + 权限恢复队列继续的一键实测脚本
  demo_restart_recovery.sh    # 上面脚本的 bash 入口（可用 PYTHON= 指定解释器）
tests/test_api.py             # 原 10 个 API 用例
tests/test_residual_quota.py  # 残留核算/FIFO/暂停/恢复的 6 个用例
Dockerfile / docker-compose.yml
```

## 已知限制

- 作业元数据与结果保存在内存中，进程重启即丢失（结果不落盘）；但 `SPILL_DIR`
  中的残留会在重启时被盘点并纳入额度核算。
- 并发运行中的作业数只受额度约束，没有单独的 worker 数上限。
- 单条查询内部是 DuckDB 自己的并行；没有做跨节点的磁盘隔离（依赖
  `max_temp_directory_size` 的每作业目录核算）。本修复面向**单实例**部署；多实例
  共享同一 `SPILL_DIR` 时需要外部共享盘/隔离策略，残留回收器只登记自己启动时
  看到的目录，不会删除其他实例的活跃目录。
- 存在无法盘点用量的残留目录时，服务按保守策略暂停发放新额度（已运行作业不受
  影响），直到该目录可盘点并被回收器删除；若权限长期不恢复，新作业会一直排队，
  `/quota.grant_paused` 与 `unreadable_dirs` 可用于告警。
