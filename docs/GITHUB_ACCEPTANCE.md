# 上传到 GitHub 并完成整栈验收

Windows 上从 PowerShell 执行。推送之后，由 GitHub 托管的 Ubuntu 运行器运行 Docker Compose。电脑只需安装 Git 来完成上传。

## 1. 创建空的私有仓库

打开 [GitHub 新建仓库](https://github.com/new)，仓库名用 `process-reconciliation`，可见性选 **Private**。初始化选项留空，创建后复制仓库页面的 HTTPS 地址。

把项目 ZIP 解压后进入包含 `README.md`、`Dockerfile` 和 `.github` 的 `process-reconciliation` 子目录。不要把 ZIP 文件本身推到 GitHub。

```powershell
cd "$env:USERPROFILE\Downloads\process-reconciliation"
Get-ChildItem -Force
git init -b main
git add .
git status --short
git ls-files .github/workflows/verify.yml
git commit -m "Add process reconciliation backend and integration checks"
git remote add origin https://github.com/YOUR_ACCOUNT/process-reconciliation.git
git push -u origin main
```

将 `cd` 的路径改为实际解压目录，把 `YOUR_ACCOUNT` 换成你的账号。提交前确认 `git ls-files` 输出 `.github/workflows/verify.yml`。首次提交如果要求设置姓名或邮箱，在本仓库运行 `git config user.name "你的姓名"` 和 `git config user.email "你在 GitHub 设定的提交邮箱"`，然后重跑提交命令。首次推送时按 Git Credential Manager 的窗口登录。若推送提示 OAuth 或令牌缺少 `workflow` 权限，用已安装的 GitHub CLI 执行 `gh auth login --hostname github.com`、`gh auth refresh --hostname github.com --scopes workflow` 和 `gh auth setup-git` 后重试。

如果已经在 GitHub 初始化了 README，先执行 `git clone https://github.com/YOUR_ACCOUNT/process-reconciliation.git`，把解压目录里的**内容**复制到 clone 出来的目录，包含 `.github` 和 `.dockerignore`。在该目录从 `git add .` 开始执行，跳过 `git init` 和 `git remote add origin`。已有提交可以保留，无需强制推送。

## 2. 看清楚这一轮跑了什么

在仓库点 **Actions → Reconciliation V2**，打开与刚才提交对应的运行。第一次向默认分支推送会自动触发。手动重跑时可在该工作流页面点 **Run workflow**，选择默认分支。手动运行需要仓库写权限，且工作流已存在于默认分支。 [GitHub 手动运行文档](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow)

| Job | 验收内容 |
| --- | --- |
| `sqlite` | SQLite 状态机和业务回归、API 演示、原有多 Worker 负载 |
| `postgres` | 启动 PostgreSQL、Alembic、API、两个双槽位 Worker、Relay、Mock。运行 PostgreSQL 集成测试，再压测 32 个任务 |
| `Package verified PostgreSQL results` | 前两项通过后才运行。校验实测报告，更新 README，生成最终项目包和单独的简历实测说明 |

PostgreSQL 负载使用 12 个并发客户端。每个逻辑任务提交三次、审批两次。Mock 首次完成收件落库后返回 503。脚本核对工单、Outbox、收件唯一性及请求关联标识，并要求观察到至少两个独立 Worker 进程领取任务。

## 3. 下载最终包与实测数据

打开成功运行的 **Summary**，下拉到 **Artifacts** 区域。

| 下载项 | 包含内容 |
| --- | --- |
| `process-reconciliation-final` | GitHub 的下载外层是 ZIP。解压后里面的 `Process_Reconciliation_Backend.zip` 是最终项目包，含实测 README 与 PostgreSQL 原始数据 |
| `postgres-resume-evidence` | 独立的 Markdown 文件，含当次实测指标和可写进简历的表述 |
| `load-postgres` | 原始压测 JSON、PostgreSQL 集成测试日志、Compose 版本 |
| `load-sqlite` | 当次 SQLite 压测 JSON |

最终包中的 `docs/load-postgres.json` 还记录了 GitHub Actions 运行链接、运行次数和测试提交 SHA。将最终包中更新后的 `README.md` 和 `docs/load-postgres.json` 复制回你的 clone，即可正常提交到仓库。 [GitHub 下载运行产物](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/download-workflow-artifacts)

有红项时，点击失败的 Job 和步骤，展开最先报错处。若要我接着定位和修复，把该运行链接与失败步骤的日志发来。私有仓库链接若无法访问，可以在运行页右上方下载日志后提供对应文件。修好了代码再推送，新的提交会触发新一轮验收。

## 已有 Docker Desktop 时可本地运行

在单独的演示栈运行，保留同项目其他运行实例和数据。以下验证命令从已经解压的项目根目录执行。

```powershell
docker compose config --quiet
docker compose up -d --build --scale worker=2
docker compose ps
Invoke-RestMethod http://127.0.0.1:8765/health/ready
docker compose exec -T api sh -c 'RECON_TEST_POSTGRES_URL="$RECON_DATABASE_URL" python -m unittest discover -s tests -p test_postgres.py -v'
docker compose exec -T api sh -c 'python scripts/load_system.py --api-url http://api:8765 --mock-url http://mock:8770 --database-url "$RECON_DATABASE_URL" --submitter compose-local-alice-submit-token --reviewer compose-local-riley-review-token --jobs 32 --workers 2 --worker-concurrency 2 --min-worker-processes 2 --output /tmp/load-postgres.json'
docker compose cp api:/tmp/load-postgres.json ./load-postgres.json
$ComposeVersion = docker compose version --short
py -3 scripts/record_postgres_results.py load-postgres.json --compose-version $ComposeVersion --zip Process_Reconciliation_Backend.zip
docker compose down
```

如需同步你单独保存的完整简历说明，将 `--resume-file ../Process_Reconciliation_Resume_Guide.md` 加到上面的报告命令里。该文件放在项目目录外。也可用 `--resume-output ../Process_Reconciliation_Resume_Postgres_Evidence.md` 单独生成当轮简历实测说明。

更改端口需要同时更新本机访问地址。运行完成后的本地项目包会标明实际 PostgreSQL 与 Compose 版本。GitHub Actions 的运行链接及提交 SHA 由对应的 CI 打包阶段补充。 [Docker Compose 启动文档](https://docs.docker.com/reference/cli/docker/compose/up/)
