# 设计方案

## 需求理解

HTTP 请求只声明「对哪个来源执行哪类任务」，服务异步负责排队、运行、清理以及保留可查询的结果。题目允许三种代码来源示例，本实现选择服务端预置项目 ID：它使安装与演示不依赖网络，也避免在没有安全沙箱的情况下接收任意代码。

## 总体架构

| 模块 | 职责 |
|---|---|
| `task_service/api.py` | 本地 HTTP 路由、输入校验、状态/日志/产物查询 |
| `task_service/service.py` | 有界队列、worker、每任务工作目录、取消协调、日志/产物上限 |
| `task_service/storage.py` | SQLite 事务、任务状态、日志和产物记录 |
| `task_service/processes.py`、`supervisor.py`、`windows_job.py` | 独立进程生命周期、Windows Job Object、POSIX 进程组 |
| `task_service/runner.py` | 三种写死的任务处理函数和产物格式 |

创建请求先落库，再唤醒 worker；worker 根据插入顺序领取，释放调度锁后复制预置项目并运行固定入口。一个专用读线程持续消费合并输出。主 worker 观察退出、取消和截止时间；随后停止进程树、关闭日志读线程、取回受限产物、删除临时目录。终态与对应产物一起提交 SQLite，避免出现任务已成功但产物尚未发布。准备或清理失败会写服务日志并返回 `internal_error`。

## 接口设计

| 接口 | 请求 → 响应 |
|---|---|
| `POST /tasks` | `{source, task_type, timeout_seconds?}` → `202` + 状态快照，`Location` 指向查询接口 |
| `GET /tasks/{id}` | UUID → 状态快照，包含 `created_at`、`started_at`、`finished_at`、`exit_code`、`error`、`cancel_requested` |
| `GET /tasks/{id}/logs` | UUID → `{text, size_bytes, max_bytes, truncated}`，非流式、可轮询 |
| `POST /tasks/{id}/cancel` | UUID，无需请求体 → `202`（运行中，取消已受理）或 `200`（已取消排队任务／已进入终态） |
| `GET /tasks/{id}/artifacts` | UUID → `{status, artifacts: [{name, size_bytes, download_url}]}` |
| `GET /tasks/{id}/artifacts/{name}` | UUID + 固定产物名 → 以附件形式返回字节 |

错误统一用 `{"detail": "..."}` 表示已处理的接口错误。未知 UUID 返回 `404`，校验错误返回 `422`，队列满返回 `429`。HTTP 层另限制请求体和请求线程。

## 任务状态管理

```text
queued  ─→ running ─→ succeeded | failed | timeout | cancelled
   └───────────────→ cancelled（尚未领取） | failed（服务停止或重启）
```

- **超时：** 领取任务时用单调时钟计算截止时间，排队不计时；准备完成和运行中都会检查。到时终止进程树，清理完成后发布 `timeout / deadline_exceeded`，退出码为 `null`。拷贝和清理是同步文件操作，不是可强抢占的硬实时截止。
- **取消：** `queued` 直接变终态；`running` 写入 `cancel_requested` 并通知 worker。最终发布与取消请求共用调度锁：先受理取消就发布 `cancelled_by_user`，已进入终态则保持不变。重复取消不会再次开启工作。
- **失败：** 非零退出为 `failed / process_exit_nonzero`，原退出码保留；如果有小于等于上限的测试报告，仍然发布。缺失或过大的产物和执行组件错误有独立原因。
- **停止与重启：** 正常停止会回收正在运行的进程，仍未完成的任务标为 `service_shutdown`。异常退出后，新实例取得数据目录锁，清理遗留工作目录并将数据库中的 `queued` / `running` 标为 `failed / service_restarted`。既有日志和已发布产物不删除；不自动重放任务，避免重复执行副作用。

## 安全与可靠性

- **缩小输入面：** 项目和任务类型均是 allowlist，不接受文件上传、目录、仓库 URL、命令、参数或环境变量。Python 子进程用固定参数数组，无 shell；环境仅保留必要系统变量与专用临时目录。复制拒绝符号链接、目录联接和特殊文件，下载仅通过 UUID 和固定产物名查库。
- **限制资源：** 固定 worker 数，待执行队列默认 16；日志按字节保留前 64 KiB，超限继续读而不继续累积，避免任务因管道写满阻塞。产物入库前最多读取 4 MiB + 1 字节。HTTP 仅绑定 IPv4 回环，限制 Host、请求体和并发连接。
- **回收进程树：** Windows 先把等待启动信号的 supervisor 加入启用 `KILL_ON_JOB_CLOSE` 的 Job Object，再允许执行；正常、超时、取消或服务被杀死时都能随句柄关闭回收同一 Job 内的进程。POSIX 创建独立进程组，正常退出和中断都向整组发送信号，父进程异常退出则由 supervisor 监听控制管道 EOF 执行回收。
- **持久化边界：** 一个 SQLite 连接与短事务锁串行写入，不把数据库锁持有到子进程执行期间。数据目录锁拒绝多个实例同时调度或清理同一批工作目录。运行中的日志可在任务更新终态前读到。

## 测试方案

运行 `python -m unittest discover -s tests -v`。HTTP 集成测试使用真实回环连接、临时 SQLite 和真实子进程，覆盖所有核心接口、三种任务、日志截断/实时读取、大小上限、排队/并发、取消幂等、超时、请求校验、强制结束服务后的恢复。进程测试让派生子进程持有输出管道，核对正常退出和主动中断后管道都关闭。`python scripts/demo.py` 通过服务 CLI 再做一次端到端验证。

未覆盖断电、磁盘写满、故意逃出 POSIX 进程组、持续网络压力和大规模任务历史。CI 已配置 Windows/Ubuntu；请以实际运行结果为准。

## 已知限制与改进方向

- 工作目录是工程隔离，不是沙箱。代码仍以服务账号运行，没有 CPU/内存/磁盘配额、网络隔离、用户认证或多租户权限。不能用于运行不可信代码。
- stdout/stderr 刻意合并以简化读取并减少管道死锁；不保留来源标签。日志是快照，截断可能切在 UTF-8 字符中间，响应会替换无法解码的部分。
- 默认每任务有上限，但整个 SQLite 历史没有自动保留期；不支持任务列表、跨节点执行、重试或恢复运行中的任务。
- 服务针对本地演示，`build` 是打包，不是通用构建系统；没有实现可上传来源和前端。

## 如果再给一天，你会优先做什么？

先补上任务数据的全局保留策略：按时间或总字节数清理终态任务，单独验证清理与并发下载不冲突。这样可以先消除本地长期运行的磁盘风险。若产品确实需要非预置来源，再引入容器或沙箱和颗粒度更细的资源配额；在这之前不开放上传。
