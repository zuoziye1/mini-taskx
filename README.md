# mini-taskx

一个最简单的任务树引擎，用来理解 taskx 的原理。只用 Go 标准库，不需要数据库和 Redis。

- 想先看效果：直接跳到[自己动手运行](#自己动手运行)
- 想深入服务端：[cmd/server/README.md](cmd/server/README.md)
- 想深入客户端：[client/README.md](client/README.md)

## 它解决什么问题

假设要导出 10 万个联系人。如果用一个线程从头跑到尾，会有两个问题：

1. **慢**：同一时间只有一个线程在干活。
2. **怕中断**：跑到 90% 时机器重启，就要从头再来。

解决办法是把大任务拆成很多小任务，分给多台机器做，并且记下每个小任务的进度。中断后只重做没完成的部分。mini-taskx 做的就是“拆分之后的管理工作”。

## 架构图

![mini-taskx 架构图](docs/architecture.svg)

蓝色箭头走网络，灰色箭头是进程内部的调用或数据流向。

| 角色 | 比喻 | 负责什么 | 不负责什么 |
|---|---|---|---|
| server | 调度台 | 记状态、排队、控制先后顺序、安排重试和重派 | 不执行业务代码 |
| client | 骑手 | 要任务、调用业务代码、发心跳、汇报结果 | 不决定下一步做什么 |
| 业务代码 | 送餐这件事本身 | 拆分、导出、合并 | 不关心排队、心跳、重派 |

client 和业务代码在**同一个 worker 进程**里，server 是**另一个独立进程**。

## 工作原理

### 1. 一个任务分两步：Run 和 Post

- **Run**：做自己的事，也可以在这里添加子任务。
- **Post**：所有子任务都结束后才执行，用来收尾。

导出 10 个联系人，每片 4 个，得到这样一棵树：

```text
task-1                Run：拆成 3 片     Post：合并成一个文件
├── task-1/part-1     Run：导出 1~4
├── task-1/part-2     Run：导出 5~8
└── task-1/part-3     Run：导出 9~10
```

执行顺序固定：**父 Run → 所有子任务（可并行）→ 父 Post**。

### 2. 完整过程

| 步 | 谁 | 做什么 | server 里的变化 |
|---|---|---|---|
| 1 | submit | 发 `/push` 创建 `task-1` | 记账，放进队列 |
| 2 | 机器A | 发 `/poll` 要任务 | 交出 `task-1`，标记“执行中” |
| 3 | 机器A | 执行 `Root.Run`，发 3 次 `/push` 添加子任务 | 3 片都记账，但**先不放行** |
| 4 | 机器A | 发 `/feedback`：Run 成功 | `task-1` 改为“等子任务”，3 片进队列 |
| 5 | 机器A、机器B | 各自 `/poll`，并行执行 `Part.Run` | 谁先来谁拿走 |
| 6 | 机器A、机器B | 执行期间每 1 秒发 `/beat` | 刷新最后心跳时间 |
| 7 | 机器A、机器B | 每片完成后发 `/feedback` | 该片再走一次自己的 Post，然后成功 |
| 8 | server | 发现 3 片都结束了 | `task-1` 以 Post 步骤再次进队列 |
| 9 | 某台机器 | 领到后执行 `Root.Post`，合并文件 | `task-1` 成功 |

第 3 步先不放行，是为了避免父任务还没拆完，子任务就已经开始执行。

### 3. 任务状态

正常路线：

```text
init ──▶ ready ──▶ in_process ──▶ success
已记账    在排队      执行中         成功
```

执行中（`in_process`）的任务，接下来去哪里取决于发生了什么：

| 发生了什么 | 接下来 |
|---|---|
| Run 成功，没有子任务 | 回到 `ready`，准备执行 Post |
| Run 成功，有子任务 | 变成 `wait_signal`，子任务都结束后回到 `ready`，准备执行 Post |
| Post 成功 | 变成 `success`，结束 |
| 失败，还有重试次数 | 变成 `fail_retry`，到时间后回到 `ready`，重做当前这一步 |
| 失败，重试次数用完 | 变成 `fail`，结束 |
| 心跳超时 | 回到 `ready`，重做当前这一步 |

### 4. 四个关键问题

**任务怎么分给机器？** 不分配。机器有空就自己来要，谁先来谁拿走。满负荷的机器不会来要，所以不会被压垮。

**失败了怎么办？** 业务返回 `error`，client 汇报失败，server 等 1 秒后重新放进队列，最多重试 3 次。只重试失败的那一片。

**机器宕机了怎么办？** 宕机后心跳就停了。server 超过 3 秒没收到心跳，就把任务重新放进队列，由别的机器接手。

**旧机器其实没死，只是卡住了呢？** 任务每被领取一次，领取编号 `Attempt` 就加 1。旧机器拿着旧编号来汇报，server 会拒绝。

所以同一个任务**可能执行多次**，业务代码必须幂等，也就是重复执行的结果相同。本例每片写入固定的文件名，重做只是覆盖。

## 自己动手运行

需要 Go 1.23 或更高版本。以下命令都在项目根目录执行，服务端默认使用 `18080` 端口。

### 方式一：一条命令看效果

```bash
./demo.sh normal
```

两台机器并行导出 3 片，第 3 片第一次失败后自动重试，最后合并文件。

```bash
./demo.sh crash
```

机器B 执行第 2 片时宕机，机器A 接手。第 1、3 片不会重跑。

### 方式二：手动启动，看清每一步（推荐）

先编译：

```bash
go build -o bin/ ./cmd/...
```

**终端 1**，启动服务端：

```bash
bin/server
```

**终端 2**，创建任务。这时还没有 worker，任务会停在队列里：

```bash
bin/submit -timeout 5m
```

**终端 3**，查询任务，可以看到 `"status":"ready"`，说明 server 只排队、不干活：

```bash
curl -s localhost:18080/tree -d '{"id":"task-1"}'
```

然后在终端 3 启动 worker，任务马上开始执行。`-fail-once 3` 表示第 3 片第一次执行时故意报错：

```bash
bin/worker -name 机器A -fail-once 3
```

结果在 `out/task-1.csv`。重点看终端 1 的日志，格式是 `任务编号：步骤.旧状态 → 步骤.新状态（原因）`：

| 日志 | 说明的原理 |
|---|---|
| `创建 task-1/part-1，状态 init`，但没有立刻变成 `ready` | 父 Run 没完成，子任务不放行 |
| `task-1：run.in_process → run.wait_signal` 之后，3 片才变成 `ready` | 父 Run 完成后统一放行 |
| 两片先被领取，有一片做完后，剩下那片才被领取 | worker 默认同时只做 2 个 |
| `task-1/part-3：run.in_process → run.fail_retry` | 失败后只重试这一片 |
| `task-1：run.wait_signal → post.ready（子任务全部完结）` | 子任务都结束，才执行父 Post |

结束后，先在终端 3 按 `Ctrl+C` 停掉 worker，再停终端 1 的服务端。

### 方式三：观察宕机接手

每次实验前重启服务端，任务编号才会重新从 `task-1` 开始。

**终端 1**：

```bash
bin/server
```

**终端 2**，启动机器B，让它在执行第 2 片时直接退出：

```bash
bin/worker -name 机器B -concurrency 3 -crash-on 2
```

**终端 3**，创建任务：

```bash
bin/submit -timeout 5m
```

机器B 退出后，在**终端 2** 启动机器A：

```bash
bin/worker -name 机器A
```

终端 1 会出现下面两行，说明任务换了机器：

```text
task-1/part-2：run.in_process → run.ready（机器B 心跳超时，重新入队）
task-1/part-2：run.ready → run.in_process（机器A 领取）
```

### 方式四：用 curl 扮演 worker

不启动 worker，自己发请求推进任务，最能看清 server 的行为。步骤见 [cmd/server/README.md](cmd/server/README.md#用-curl-亲手推进一个任务)。

### 方式五：打断点跟代码

停在断点时，心跳也会停。先把心跳超时调大，否则 server 会以为机器宕机：

```bash
go run ./cmd/server -beat-timeout 1h
```

然后在 GoLand 里用 Debug 启动 `cmd/worker/main.go`，程序参数填 `-concurrency 1`，工作目录设为项目根目录。最后创建任务：

```bash
go run ./cmd/submit -timeout 1h
```

按这个顺序打断点：

| 顺序 | 函数 | 看什么 |
|---|---|---|
| 1 | [client.go `Start`](client/client.go#L89) | 领到了什么任务 |
| 2 | [client.go `dispatch`](client/client.go#L135) | 一个任务的完整处理过程 |
| 3 | [client.go `execute`](client/client.go#L167) | 怎么找到业务代码 |
| 4 | [export.go `Root.Run`](export/export.go#L44) | 父任务怎么拆分 |
| 5 | [export.go `Part.Run`](export/export.go#L98) | 子任务怎么导出 |
| 6 | [export.go `Root.Post`](export/export.go#L60) | 最后怎么合并 |

`Start` 是一个循环，断点要打在循环里面，比如 `for _, t := range resp.Tasks` 的下一行。

想在 server 里打断点，建议配合方式四的 curl。worker 的请求 10 秒就会超时，在 server 里停太久会让它报错。

### 运行测试

```bash
go test -race ./...
```

### 常见问题

| 现象 | 原因和处理 |
|---|---|
| 服务端提示 `address already in use` | 18080 已被占用。先停掉旧的服务端，或换端口：`bin/server -addr 127.0.0.1:18081`，worker 和 submit 都加 `-server http://127.0.0.1:18081` |
| submit 提示 `context deadline exceeded` | 超过了 `-timeout`（默认 30 秒）。只是不再等待，任务仍在 server 里 |
| worker 提示“要任务失败” | 服务端没启动，或先被停掉了。服务端启动后，worker 会自动恢复 |
| 任务刚完成时，worker 偶尔提示“心跳失败：任务已不属于这次领取” | 正常现象。最后一次心跳和结果汇报几乎同时发出，汇报先到，心跳就作废了，不影响结果 |
| 查询提示“任务不存在” | 编号写错，或服务端重启过。任务只存在内存里，重启就丢失 |

## 目录

| 目录 | 作用 | 对应真实项目 |
|---|---|---|
| `api` | 两端之间的协议 | `taskx/api` |
| `server` | 记账和排活 | `taskx/server` |
| `client` | 要任务、执行、心跳、汇报 | `taskx/client` |
| `export` | 业务代码：分片导出再合并 | `sp-market` 的导出任务 |
| `cmd` | 三个进程的启动入口：`server`、`worker`、`submit` | |
| `docs` | 架构图 | |

## 和真实 taskx 的区别

| | mini-taskx | taskx |
|---|---|---|
| 状态存储 | 内存，**服务端重启后任务丢失** | 数据库 |
| 队列 | 内存切片，先进先出 | Redis，带优先级和容量限制 |
| 通信 | HTTP + JSON | gRPC |
| 服务端 | 只能单实例 | 可多实例 |
| 延迟重试 | 只靠定时扫描 | 延时队列 + 定时扫描 |

另外，宕机不计入重试次数：如果某个任务每次都让进程崩溃，它会被一直重新派发。
