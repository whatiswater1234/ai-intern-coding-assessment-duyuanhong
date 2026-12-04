# 代码任务执行服务

云想万物「AI 效能研发实习生」笔试实现。服务将预置 Python 项目复制到独立工作目录，异步执行检查、测试或打包。可在运行中查询日志、取消任务，并在完成后下载产物。原始要求见 [题面](docs/ASSESSMENT.md)。

## 启动与验证

在仓库根目录执行。需要 **Python 3.12+**，仅使用标准库，不需要安装依赖。

```shell
# 启动 API；默认只监听 http://127.0.0.1:8000
python -m task_service

# 另开终端：一键演示（启动独立实例、使用随机本地端口，不影响已启动的服务）
python scripts/demo.py

# 运行自动化测试
python -m unittest discover -s tests -v
```

使用 `--port 8001` 切换端口，按 `Ctrl+C` 停止服务。默认在 `tmp/task-service/` 保存 SQLite 数据；可设置 `TASK_DATA_DIR` 指定专用数据目录，使用 `TASK_WORKERS` 调整并发数（默认 2，范围 1–8）。同一数据目录只允许一个服务进程，重启不会重新执行中断的任务。

## 提交任务

`POST /tasks` 接收 JSON，只允许以下字段：

| 字段 | 允许值 |
|---|---|
| `source` | `sample`（正常项目）、`failing`（测试故意失败）、`slow`（测试输出一行后等待 20 秒） |
| `task_type` | `lint`（Python 语法与行尾空白检查）、`test`（`unittest` 并生成报告）、`build`（将工作副本打包成 ZIP） |
| `timeout_seconds` | 可选，1–120 的整数，默认 15；从 worker 领取任务时起算，不包含排队时间 |

```powershell
# Windows PowerShell
$base = 'http://127.0.0.1:8000'
$job = Invoke-RestMethod "$base/tasks" -Method Post -ContentType 'application/json' `
  -Body (@{source='sample'; task_type='test'; timeout_seconds=10} | ConvertTo-Json)
$task = "$base/tasks/$($job.id)"
Invoke-RestMethod $task
Invoke-RestMethod "$task/logs"
# 等任务进入终态，再查看并下载产物：
$files = Invoke-RestMethod "$task/artifacts"
$files.artifacts | ForEach-Object {
  Invoke-WebRequest "$base$($_.download_url)" -OutFile $_.name
}
# 对仍在排队或运行的任务，可以调用：
# Invoke-RestMethod "$task/cancel" -Method Post
```

```bash
# macOS/Linux Shell
curl -i http://127.0.0.1:8000/tasks \
  -H 'Content-Type: application/json' \
  -d '{"source":"sample","task_type":"test","timeout_seconds":10}'
# 将 Location 的路径（如 /tasks/<id>）填入以下变量
task='http://127.0.0.1:8000/tasks/<id>'
curl "$task"
curl "$task/logs"
curl "$task/artifacts"
curl -OJ "$task/artifacts/test-report.json"
# 对仍在排队或运行的任务，可以调用：curl -X POST "$task/cancel"
```

## API 一览

| 方法 | 路径 | 行为 |
|---|---|---|
| `GET` | `/healthz` | 确认 HTTP 服务已启动 |
| `POST` | `/tasks` | 返回 `202`、排队时的状态快照以及 `Location`；队列满返回 `429` |
| `GET` | `/tasks/{id}` | 查询状态、UTC 时间、退出码、错误原因及是否已收到取消 |
| `GET` | `/tasks/{id}/logs` | 读取 stdout/stderr 合并快照；返回 `text`、原始 `size_bytes`、`max_bytes` 和 `truncated` |
| `POST` | `/tasks/{id}/cancel` | 运行中返回 `202`，稍后查询终态；取消排队任务或请求已结束的任务返回 `200` 与当前状态 |
| `GET` | `/tasks/{id}/artifacts` | 返回 `{status, artifacts}`；每项有 `name`、`size_bytes` 和 `download_url` |
| `GET` | `/tasks/{id}/artifacts/{name}` | 下载实际文件；产物尚未发布或不存在返回 `404` |

任务状态为 `queued`、`running`、`succeeded`、`failed`、`timeout`、`cancelled`。等待期间 `started_at` 为 `null`，未结束时 `finished_at` 为 `null`。没有可信任务退出码时（如超时、运行中取消、重启恢复），`exit_code` 为 `null`。合法但不存在的任务 ID 返回 `404`，参数无效返回 `422`，错误响应有 `detail` 字段。

每任务默认保留前 **64 KiB** 日志，超过后继续读管道但丢弃超出部分。每任务至多发布一个 **4 MiB** 的产物：`test-report.json`（失败测试也可下载）、`dist.zip` 或无产物。默认最多同时执行 2 个任务，额外排队 16 个。

**使用边界：** 只接受服务自带的可信预置项目。不接收用户提供的目录、压缩包、Git URL 或命令。独立工作目录和进程清理不是操作系统级安全沙箱，不要把服务对外开放或用来运行不受信任的代码。

[设计决策](docs/DESIGN.md) · [AI 使用与验证](docs/AI_USAGE.md) · [提交与面试演示](docs/SUBMISSION.md)
