# Fleet Go SDK

独立模块 `github.com/luminyra/fleet/sdk/go`，包名 `fleet`，仅依赖 Go 1.27 标准库。

```sh
go get github.com/luminyra/fleet/sdk/go@v0.2.0
```

正式发布使用目录前缀 tag `sdk/go/vX.Y.Z`。服务仓库根模块的版本和 SDK
版本独立维护。

两个客户端都接受服务根地址，保留反向代理前缀。跨机使用 HTTPS，本地也允许回环 HTTP。最后一个参数可传入自定义 `*http.Client`，传 `nil` 时超时为 30 秒。SDK 禁用重定向，每次调用接受 `context.Context`，请求上限为 64 KiB，响应上限为 16 MiB。异常 HTTP 状态可用 `errors.As` 提取 `*fleet.Error`，检查 `StatusCode` 和可选的 `Message`。

## 业务后端

`NewJobs` 使用 [Fleet 单独签发的作业授权](../../docs/jobs.md)。由业务后端按应用和主体取对应令牌，禁止把令牌交给浏览器。只传请求键和提示词，模型和模板由协调端决定。需要按终端用户计量时改用 `CreateFor`，附上用户的不透明标识。

```go
import (
    "context"
    "github.com/luminyra/fleet/sdk/go"
)

func submit(ctx context.Context, server, grant, requestKey, prompt string) (fleet.Job, bool, error) {
    jobs, err := fleet.NewJobs(server, grant, nil)
    if err != nil {
        return fleet.Job{}, false, err
    }
    return jobs.Create(ctx, requestKey, prompt)
}
```

- `Create` 第二个返回值为 true 表示新建，false 且无错误表示命中已有作业。使用持久化的业务请求键，超时或 429 后用原键和原提示词重试。409 表示输入、模型或模板与原键冲突。SDK 不主动重试写操作。
- `Get(ctx, id)` 读取状态、版本与结果。用 `Events(ctx, id, 0)` 读取全量状态事件，后续传入最近的 `Seq` 获取增量。404 也可能表示作业不属于当前主体。
- `Cancel(ctx, id)` 第二个返回值为 true 时仍需查询，直到 `job.Terminal()`。取消可能晚于完成，最终结果以服务端为准。遇到终态 `unknown` 须先核实外部影响。

### 等待和跟踪作业

只需要结果时可以调用 `jobs.CreateAndWait(ctx, requestKey, prompt, time.Second)`，或对已有作业调用 `jobs.Wait(ctx, id, time.Second)`。提交成功后即使查询失败，仍返回最近一次读取的作业和原始 `created` 标志。若同键重试命中已完成的作业，直接返回结果。

需要观察进度时，先调用 `Create` 并保存作业 ID。以下函数接收已处理的序号，首次传 0。由 `save` 在处理状态变更后持久化该事件的 `Seq`。恢复时应传最后成功保存的序号，作业快照的 `Version` 可能领先于已处理的事件。

```go
func track(ctx context.Context, jobs *fleet.Jobs, id string, after int,
    save func(fleet.JobEvent) error) (fleet.Job, error) {
    ctx, cancel := context.WithTimeout(ctx, 16*time.Minute)
    defer cancel()
    return jobs.Watch(ctx, id, after, time.Second, save)
}
```

- 上例额外导入 `time`。轮询间隔传 0 时默认一秒，负数在发请求前被拒绝。首轮立即查询，版本不变时省去事件请求。回调同步执行，回调报错、请求出错或上下文取消会停止观察，返回最近的快照和错误。回调本身若要支持中断，需自行响应上下文。
- 取消本地等待不会中止远端任务。如需中止，使用仍然有效的上下文调用 `jobs.CancelAndWait(ctx, id, time.Second)`。服务可能在取消前已经完成作业。
- 返回的 `err == nil` 表示观察到了终态。只有 `job.Status == "succeeded"` 代表作业成功。`failed`、`cancelled` 和 `unknown` 同样会正常结束等待。

## 实例管理

`NewAdmin` 持有整个实例的访问权限。只在受信后端传入本地管理令牌或具有 `fleet_admin` 角色的 Ward 用户令牌，浏览器管理入口使用 Deck。

```go
func running(ctx context.Context, server, token string) (fleet.AgentPage, error) {
    admin, err := fleet.NewAdmin(server, token, nil)
    if err != nil {
        return fleet.AgentPage{}, err
    }
    return admin.ListAgents(ctx, fleet.AgentQuery{Status: "running", Limit: 20})
}
```

| 用途 | 方法 |
| --- | --- |
| 能力、调度与指标 | `Info`、`Crew`、`Tide`、`Tug`、`Metrics`、`Telemetry`。Tug 和 Telemetry 由部署配置按需开放 |
| Agent 目录 | `ListAgents` 从偏移量 0 开始，默认 20 条，每页最多 100 条。旧版全量列表可用 `AllAgents`。详情和配置使用 `GetAgent`、`CreateAgent`、`UpdateAgent`、`DeleteAgent` |
| 进程和任务 | `StartAgent`、`StopAgent`、`RestartAgent`、`SubmitPrompt`、`AbortAgent`。用 `GetAgent` 读取对话事件 |
| 历史 | `ListTasks`、`ListAudit`。保留原筛选条件，将上一页的 `NextCursor` 填入 `Cursor` |
| 节点调度 | `PauseNode`、`ResumeNode`、`LimitNode`、`ResetNodeLimit` |
| 批量启停 | 当 `Info.Batches` 为真时，先 `PreviewBatch` 核对数量，再由同一操作者用一次性令牌 `SubmitBatch`。用 `ListBatches`、`GetBatch` 跟踪结果，`CancelBatch` 仅停止后续派发 |

完整管理语义见 [Fleet API](../README.md#api-与观测) 和 [Worker 调度](../docs/worker-control.md)。
