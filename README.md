# 多租户流程差异核验与人工复核平台 V2

将参考流程与实际事件序列对齐，定位缺步、多步和替换。提交方立即拿到任务号，Worker 根据版本化业务代价计算差异，复核员查询待办并决定是否创建工单。工单通过事务性 Outbox 投递到下游 Webhook。项目使用合成业务数据。

```mermaid
flowchart LR
    API["核验与复核 API"] --> DB["PostgreSQL 任务与事件"]
    DB <-->|"领取、续租、写回"| W["多 Worker"]
    DB -->|"审批事务写入"| OB["Outbox"]
    OB -->|"签名投递与重试"| HK["Webhook 接收端"]
    DB -->|"通知与游标续读"| API
```

## 快速验收

需要 Python 3.11 或以上。在解压后的 `process-reconciliation` 目录执行。SQLite 模式自动创建临时库，演示脚本负责启动和收尾。

```bash
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python scripts/demo.py
.venv/bin/python scripts/load_system.py --jobs 32 --workers 2 --worker-concurrency 2
```

Windows PowerShell 将 `.venv/bin/python` 换成 `.\.venv\Scripts\python.exe`。手动启动可分别运行 `python -m app` 和 `python -m app.worker --concurrency 2`，两端默认共用 `data/reconciliation.sqlite3`。启动 API 后可访问 `http://127.0.0.1:8765/docs`。

## PostgreSQL 整栈

[Windows 上传仓库与 Actions 验收步骤](docs/GITHUB_ACCEPTANCE.md)。

```bash
docker compose up -d --build --scale worker=2
docker compose ps
curl -fsS http://127.0.0.1:8765/health/ready
```

Compose 启动 PostgreSQL 16 后执行一次 Alembic 迁移。API、Worker 和 Relay 在迁移成功后启动。Mock 默认在首次持久化收据后返回 503，复投同一事件时返回成功。API 和 Mock 仅映射到本地回环，示例令牌及签名密钥仅用于演示。独立部署 PostgreSQL 模式时，先安装 `requirements-postgres.txt`，为各进程设置 `RECON_DATABASE_URL`，运行 `alembic upgrade head`，再启动服务。非回环 API 要通过 `RECON_IDENTITY_FILE` 提供自己的访问凭据。

以下命令在新启的演示栈上运行集成检查和端到端负载。负载包含有意制造的重复提交、并发审批与收件确认失败。

```bash
docker compose exec -T api sh -c 'RECON_TEST_POSTGRES_URL="$RECON_DATABASE_URL" python -m unittest discover -s tests -p test_postgres.py -v'
docker compose exec -T api sh -c 'python scripts/load_system.py --api-url http://api:8765 --mock-url http://mock:8770 --database-url "$RECON_DATABASE_URL" --submitter compose-local-alice-submit-token --reviewer compose-local-riley-review-token --jobs 32 --workers 2 --worker-concurrency 2 --min-worker-processes 2'
docker compose down
```

`docker compose down` 保留 PostgreSQL 与 Mock 的持久卷。将旧 SQLite 库交给 V2 首次启动时，库内事务升级表结构并保留既有任务、工单、审批和游标。旧版已审批工单保留原关联，Outbox 从 V2 新审批开始。切换到 PostgreSQL 会创建独立数据库，代码中的 Alembic 负责 PostgreSQL 表结构。

## 一笔业务核验

下面用手动启动的 SQLite 栈。Compose 的示例账号在 `config/compose-identities.json`。

```bash
curl -fsS -X POST http://127.0.0.1:8765/v1/jobs \
  -H 'Authorization: Bearer demo-alice' \
  -H 'Idempotency-Key: workflow-demo-001' \
  -H 'Content-Type: application/json' \
  -d '{"policy_version":"workflow-v2","left":["CREATED","VALIDATED","APPROVED"],"right":["CREATED","APPROVED"],"review_threshold":20}'

curl -fsS 'http://127.0.0.1:8765/v1/jobs?status=AWAITING_REVIEW&limit=20' \
  -H 'Authorization: Bearer demo-reviewer'
```

观察侧缺少 `VALIDATED`，该版本的删除代价是 24，因此结果进入待复核。用返回的任务 ID 调用 `POST /v1/jobs/{id}/review`，提交例如 `{"decision":"approve","reason":"已核对日志与流程规则"}`。下方接口表列出了可查看的结果。

| 接口 | 行为 |
| --- | --- |
| `POST /v1/jobs` | 提交人使用幂等键受理。首次 202，原样重试 200，改动输入返回 409。 |
| `GET /v1/jobs?status=AWAITING_REVIEW&limit=20` | 提交人查看自己的任务，复核员查看同租户任务。下一页传返回的 `next_cursor`。 |
| `GET /v1/jobs/{id}` | 查看差异、规则快照、尝试次数、审批和工单结果。跨范围访问返回 404。 |
| `POST /v1/jobs/{id}/cancel` | 提交人撤回自己的排队任务，重复撤回复用已撤销状态。 |
| `POST /v1/jobs/{id}/retry` | 提交人或同租户复核员重启可见的失败任务，恢复尝试预算。 |
| `POST /v1/jobs/{id}/review` | 同租户复核员审批，审批人和提交人分离，相同审批可安全重试。 |
| `GET /v1/jobs/{id}/events?after=0` | 读取持久审计记录。返回 `next_after` 供翻页，包含后续投递重试和死信重放的审计记录。 |
| `GET /v1/jobs/{id}/event-stream` | 用 `Last-Event-ID` 恢复任务状态事件。遇到终态或连接达到 25 秒关闭，后续投递审计可从事件接口查阅。 |
| `GET /v1/jobs/{id}/brief` | 可选草稿，只向同租户复核员开放，逐条标注差异与规则依据。 |
| `GET /v1/rules?q=缺失` 和 `GET /v1/rules/{id}` | 查询当前租户可见的规则目录。业务任务从结果读取提交时对应的规则快照。 |
| `GET /v1/outbox/dlq?tenant=tenant-a` | 运维身份查看指定租户当前待处理的投递死信。 |
| `POST /v1/outbox/dlq/{event_id}/replay?tenant=tenant-a` | 运维身份恢复投递预算，沿用原事件 ID 和幂等键。 |
| `GET /health/live`、`GET /health/ready`、`GET /metrics` | 探活、存储就绪检查和 Prometheus 指标。指标需要运维身份。 |

## 设计与边界

- **领取与恢复。** PostgreSQL 通过连接池和部分索引筛出到期排队项，使用 `FOR UPDATE SKIP LOCKED` 跳过正在被领取的行。存储用数据库时钟生成到期时间并校验令牌。Sweeper 独立扫描过期租约，超限任务进入 `FAILED`。SQLite 保留 WAL 与短写事务，适合单机演示。
- **优雅停机。** Worker 收到 `SIGTERM` 后停止领取并短暂等待已运行任务写回。超过宽限期时结束计算子进程，校验租约后立即重排，退还该次尝试预算。暖子进程按任务数和累计 CPU 预算回收，在 Linux 子进程初始化中设置地址空间与 CPU 上限。
- **审批与副作用。** 在同一事务内保存审批、工单、Outbox 和审计事件。Relay 在事务外发 HTTP，按错误类型决定是否通过指数退避和抖动重试。签名覆盖时间戳、事件 ID 与原始请求体。Mock 接收端持久化幂等记录，确认丢失后的重投复用原收据。投递语义是至少一次，副作用去重依赖下游按稳定键记账。
- **事件推送。** PostgreSQL `LISTEN/NOTIFY` 在提交后唤醒对应任务的 SSE 连接。连接从持久事件表用游标补读，状态与事件来自同一快照。通知中断时低频补读，心跳独立于数据库查询。SQLite 跨进程事件使用低频补读，API 进程内变更可直接唤醒连接。
- **策略与证据。** 默认 `legacy_v1` 保留原课设引擎。使用 `workflow-v2` 时，`CREATED` 到 `VALIDATED` 代价为 12，反向为 24。`orders-v1` 切换为订单词表。设置 `RECON_POLICIES_FILE=config/policies.example.json` 可启用支付词表 `payments-v1`。首次使用将版本和完整规则快照绑定写入，修改代价应发布新版本。任务保存运行时所需的快照，历史结果保存规则摘录、策略摘要与求解器版本。
- **可控复核草稿。** 设置 `RECON_REVIEW_BRIEF=1` 开启规则模板。可选 `RECON_BRIEF_PROVIDER_URL` 接入自己的草稿服务，它接收 `items` 数组中每条差异及规则。返回 `{"items":[{"index":0,"rule_ref":"missing-event-v1","note":"…"}]}`，条数、顺序、索引及引用需逐条匹配。响应异常或引用不匹配时回退模板。审批始终由复核接口完成。
- **可观测性。** 受理的 `request_id` 与 `traceparent` 经任务记录传到 Worker、子进程、投递日志和 Webhook。指标包括 HTTP 响应头延迟直方图、当前状态计数、租约回收和重试死信累计计数，以及最近 1,000 条排队和投递耗时的分位数。多进程追踪使用关联标识。

PostgreSQL 领取语义、通知连接及 Compose 启动依赖见 [PostgreSQL SELECT](https://www.postgresql.org/docs/16/sql-select.html)、[PostgreSQL LISTEN](https://www.postgresql.org/docs/16/sql-listen.html)、[Psycopg 通知](https://www.psycopg.org/psycopg3/docs/advanced/async.html#asynchronous-notifications) 和 [Docker Compose 启动顺序](https://docs.docker.com/compose/how-tos/startup-order/)。

## 可复现的数据

| 本地实验 | 结果 |
| --- | --- |
| SQLite 实栈负载 | 2 个 Worker 共 4 个槽位，12 个并发客户端，96 次提交得到 32 个唯一任务。提交 P50/P95/P99 为 10.601/135.496/271.601 ms。 |
| 模拟下游确认丢失 | 32 张工单、32 条 Outbox 记录，64 次签名投递后得到 32 条独立收据。该轮观察到 0 次额外领取和审批。 |
| 四档算法测量 | 100²、500²、1000²、2000² 的两种算法总代价一致。2000² 求解器跟踪分配峰值从约 153.0 MiB 到 0.347 MiB，时间从约 880 ms 到 1,508 ms。该规模用于算法独立实验，API 上限为 200 万单元。 |

记录见 [接口回归](docs/demo-local.json)、[SQLite 压测](docs/load-local.json) 和 [四档算法测量](docs/benchmark-v2.json)。算法测量使用 Python `tracemalloc`，峰值口径是求解器的 Python 跟踪分配。

<!-- postgres-evidence:start -->

### PostgreSQL 多 Worker 实测

PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1)。 Docker Compose 5.1.3。 GitHub Actions 测试提交 `f413d4650ef3`，第 1 次运行。 [Actions 运行记录](https://github.com/liupeisen-sys/Process_Reconciliation_Backend/actions/runs/52360129947)

12 个并发客户端，配置 2 个 Worker 进程、每进程 2 个槽位。审计事件记录到 2 个进程实际领取任务。合成参考序列长 384–392，观察序列长 383–391。

| 指标 | 实测值 |
| --- | ---: |
| 提交响应／唯一任务 | 96／32 |
| 提交响应吞吐 | 31.05 响应/秒 |
| 提交 P50／P95／P99 | 391.899／583.061／643.979 ms |
| 受理至全部可复核的吞吐 | 6.49 独立任务/秒 |
| 签名投递／唯一收据／唯一工单 | 64／32／32 |
| 额外领取事件／额外批准事件／额外工单 | 0／0／0 |

吞吐和延迟描述这次合成短时负载。提交吞吐包含幂等回读，处理吞吐包含受理与计算。压测逐项核对任务、工单、Outbox 及带请求关联标识的 Mock 收据。

[PostgreSQL 原始压测记录](docs/load-postgres.json)

<!-- postgres-evidence:end -->

CS570 小组原算法保存在 `app/course`。项目贡献按实际分工说明，性能数据以本人复跑记录为准。
