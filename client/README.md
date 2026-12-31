# client 的工作原理

client 是嵌在业务进程里的 SDK，像一个**外卖骑手**：不停问平台“有单吗”，接到就去送，路上定时报平安，送完汇报，然后接着问。

它不是独立进程。`cmd/worker` 启动后，client 和业务代码 `export` 运行在同一个进程里。

整体架构见[根目录 README](../README.md)，服务端一侧见 [cmd/server/README.md](../cmd/server/README.md)。

## 整体流程

```text
Start：占名额 ──▶ 发 /poll 要任务 ──▶ 每个任务开一个协程 ──▶ 回到开头继续要
                                              │
                                              ▼
                                          dispatch
                                              │
                        ┌─────────────────────┴─────────────────────┐
                        ▼                                           ▼
          execute：调用业务的 Run 或 Post             beat：每 1 秒发一次 /beat
                        │
                        ▼
              发 /feedback 汇报结果
                        │
                        ▼
                停止心跳，归还名额
```

所有代码都在 [client.go](client.go)，以下片段略有删减。

## 使用方要写什么

**1. 实现执行器**，说明活怎么干。例子见 [export.go](../export/export.go)：

```go
type Executor interface {
    // 执行器名字，server 只认识这个名字
    Name() string
    // 做自己的事，也可以用 t.AddChild 添加子任务
    Run(ctx context.Context, t *Task) error
    // 所有子任务结束后收尾
    Post(ctx context.Context, t *Task, existSubFail bool) error
}
```

返回 `nil` 表示成功，返回 `error` 表示失败。

**2. 登记并启动**，见 [cmd/worker/main.go](../cmd/worker/main.go)：

```go
c := client.New(options, export.Root{...}, export.Part{...})
c.Start(ctx)
```

**3. 创建任务**，见 [cmd/submit/main.go](../cmd/submit/main.go)。只传名字和参数，不传代码：

```go
c.Push(ctx, "export_root", export.RootParams{Total: 10})
```

## 内部怎么工作

### New：登记“我会干什么”

[`New`](client.go#L64) 把执行器放进 map，不联网，也不执行任务：

```go
c.executors[e.Name()] = e
```

| 名字 | 对象 |
|---|---|
| `export_root` | `Root{}` |
| `export_part` | `Part{}` |

### Start：循环要任务

[`Start`](client.go#L89) 用 `slots` 控制同时执行的数量，相当于固定数量的工位：

```go
// 工位满了就在这里等，不再要新任务
slots <- struct{}{}
// 还能接几个
free := cap(slots) - len(slots) + 1
// 告诉 server：我是谁、会干什么、还能接几个
c.call(ctx, "/poll", api.PollReq{Worker: ..., Executors: names, Size: free}, &resp)
// 归还刚才试探用的工位
<-slots

for _, t := range resp.Tasks {
    slots <- struct{}{}
    go func() {
        // 做完归还工位
        defer func() { <-slots }()
        c.dispatch(context.WithoutCancel(ctx), t)
    }()
}
```

主循环不等任务做完就继续要，所以多个任务可以并行。没有任务时，server 会让请求最多等 5 秒，这叫**长轮询**，避免不停地空问。

### dispatch：处理一个任务

[`dispatch`](client.go#L135) **是最重要的函数**：

```go
// 函数结束时停止心跳
defer stopBeat()
// 另开协程报平安，因为下一行可能执行很久
go c.beat(beatCtx, t)

// 执行业务代码
err := c.execute(ctx, t)

// 汇报结果
req := api.FeedbackReq{ID: t.ID, Attempt: t.Attempt, Success: err == nil, ...}
c.call(ctx, "/feedback", req, nil)
```

### execute：找到业务代码并调用

[`execute`](client.go#L167)：

```go
// 用名字从 map 里取出对象
executor := c.executors[t.Executor]
if t.Step == api.StepPost {
    return executor.Post(ctx, task, t.ExistSubFail)
}
return executor.Run(ctx, task)
```

server 只说“执行 `export_part` 的 `run`”，代码本来就在当前进程里，所以这里是**普通函数调用，不走网络**。

业务代码发生 panic 时，这里会用 `recover` 接住，当成一次失败来汇报，不会让整个进程崩溃。但业务自己另开的协程发生 panic，这里接不住。

### AddChild：添加子任务

[`AddChild`](client.go#L42) 只是向 server 发一次 `/push`，编号是“父任务编号/key”，例如 `task-1/part-1`。编号固定，所以父任务重跑也不会重复创建。

## 哪些操作会走网络

| 函数 | 请求 | 什么时候发 |
|---|---|---|
| `Push`、`AddChild` | `/push` | 创建任务或子任务 |
| `Start` | `/poll` | 有空位时 |
| `beat` | `/beat` | 执行期间每 1 秒 |
| `dispatch` | `/feedback` | 业务执行完 |
| `Tree` | `/tree` | 查询状态 |

全部由 client 主动发起，server 从不反过来调用 client。

## 出问题时怎么办

| 情况 | client 做什么 | 之后 |
|---|---|---|
| 业务返回 `error` | 汇报失败 | 由 server 决定重试还是最终失败 |
| 要任务时网络断了 | 等 1 秒再问 | 恢复后自动继续 |
| 汇报时网络断了 | 最多尝试 3 次 | 仍失败就放弃，server 等心跳超时后重派 |
| 汇报被拒绝（HTTP 409） | 不再重试 | 任务通常已被重派，旧结果作废 |
| 进程宕机 | 心跳自然停止 | server 超过 3 秒没收到心跳就重派 |
| 按 `Ctrl+C` 停机 | 不再要新任务，做完手上的再退出 | 平稳退出 |

因为任务可能被重派，同一个任务**可能执行多次**，所以 `Run` 和 `Post` 必须幂等。

## 配置

这些值在 [cmd/worker/main.go](../cmd/worker/main.go) 里设置：

| 配置 | 当前值 | 含义 |
|---|---|---|
| `Concurrency` | 2，可用 `-concurrency` 修改 | 同时执行几个任务 |
| `BeatInterval` | 1 秒 | 多久发一次心跳，必须明显小于 server 的心跳超时 |
| `MaxRetry` | 3 | 每一步最多重试几次 |
| `RetryDelay` | 1 秒 | 失败后隔多久重试 |

## 动手观察

先编译并启动服务端：

```bash
go build -o bin/ ./cmd/... && bin/server
```

另开一个终端，启动只有 1 个工位的 worker：

```bash
bin/worker -name 机器A -concurrency 1
```

再开一个终端，创建任务：

```bash
bin/submit
```

worker 的日志会显示 3 片一个接一个地执行。停掉 worker，改成 `-concurrency 3` 再试一次，3 片会同时开始。

打断点跟代码的方法见[根目录 README](../README.md#方式五打断点跟代码)。

## 建议的阅读顺序

`New` → `Start` → `dispatch` → `execute` → `beat`
