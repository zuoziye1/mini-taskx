# server 的工作原理

server 是一个独立进程，像外卖平台的**调度台**：记住每个任务的状态，决定现在谁可以执行。它不包含业务代码，也从不主动联系 worker，只回应别人发来的请求。

整体架构见[根目录 README](../../README.md)，worker 一侧见 [client/README.md](../../client/README.md)。

## 代码在哪

| 文件 | 作用 |
|---|---|
| [cmd/server/main.go](main.go) | 启动入口 |
| [server/http.go](../../server/http.go) | 接收 HTTP 请求，实现长轮询和定时扫描 |
| [server/server.go](../../server/server.go) | 调度核心，**重点看它** |

## 启动时做了什么

```go
// 创建账本和队列
s := server.New(*beatTimeout)
// 后台协程：每 0.5 秒扫描一次
go s.RunScanner(context.Background(), 500*time.Millisecond)
// 等待别人发请求
http.ListenAndServe(*addr, s.Handler())
```

所以 server 只在两种情况下干活：**收到请求**，或者**到了扫描时间**。

## 核心数据：一个账本，一个队列

```go
// 账本：保存全部任务的状态，相当于数据库
nodes map[string]*node
// 待领队列：只放现在就能执行的任务编号，相当于 Redis
queue []string
```

任务一定先进账本，但不一定在队列里。比如子任务刚创建时，父任务的 Run 还没完成，它就只在账本里。

## 五个接口

| 接口 | 谁来调用 | server 做什么 | 函数 |
|---|---|---|---|
| `/push` | submit、父任务的 Run | 记账，能执行就入队 | [`Push`](../../server/server.go#L43) |
| `/poll` | worker | 从队列里交出任务 | [`Poll`](../../server/server.go#L84) |
| `/beat` | worker | 刷新最后心跳时间 | [`Beat`](../../server/server.go#L110) |
| `/feedback` | worker | 根据结果决定下一步 | [`Feedback`](../../server/server.go#L123) |
| `/tree` | submit | 返回任务树的当前状态 | [`Tree`](../../server/server.go#L272) |

以下代码略有删减。

### Push：先记账，再试着入队

```go
// 编号相同就忽略，父任务重跑时不会重复创建子任务
if _, exists := s.nodes[req.ID]; exists {
    return api.PushResp{ID: req.ID}, nil
}
// 记账，初始状态是 init
s.nodes[n.ID] = n
// 试着入队，依赖不满足就什么都不做
s.enqueue(n, api.StepRun, "可以执行")
```

### Poll：谁先来，谁拿走

```go
for _, id := range s.queue {
    n := s.nodes[id]
    // 已经给够了，或者这台机器不会干，就留在队列里
    if len(tasks) >= req.Size || !slices.Contains(req.Executors, n.Executor) {
        rest = append(rest, id)
        continue
    }
    // ready → in_process
    s.swap(n, api.Ready, api.InProcess, n.Step, req.Worker+" 领取")
    // 领取编号加 1，旧的领取从此作废
    n.Attempt++
    n.lastBeat = time.Now()
    tasks = append(tasks, n.Task)
}
```

队列为空时，[`longPoll`](../../server/http.go#L39) 会让请求最多等 5 秒，期间每 0.1 秒看一次队列，有任务就立刻返回。

### Feedback：决定下一步

**这是调度的核心。**

```go
switch {
case !req.Success:
    // 失败：重试，或者最终失败
    s.nack(n, req)
case n.Step == api.StepRun:
    // Run 成功：放行子任务；没有子任务就准备执行 Post
    s.ackRun(n)
default:
    // Post 成功：任务结束，并看看父任务能不能执行 Post
    s.finish(n, api.Success, "Post 成功")
}
```

## 父子顺序靠两道门

所有任务入队前都要经过 [`enqueue`](../../server/server.go#L183)，它检查两道门：

| 门 | 拦住谁 | 什么时候打开 |
|---|---|---|
| [`runLatch`](../../server/server.go#L196) | 子任务的 Run | 父任务的 Run 已完成 |
| [`postLatch`](../../server/server.go#L202) | 父任务的 Post | 所有子任务都已结束，成功或最终失败都算 |

门没打开时，`enqueue` 直接返回，任务留在账本里。等 `ackRun` 或 `finish` 触发时，再检查一次。

如果有子任务最终失败，父任务的 Post 仍会执行，但会收到 `existSubFail = true`，由业务决定怎么处理。

## 重试和宕机靠 Scan

[`Scan`](../../server/server.go#L212) 每 0.5 秒检查一遍账本：

```go
switch {
// 执行中，但太久没有心跳：认为机器宕机
case n.status == api.InProcess && now.Sub(n.lastBeat) > s.beatTimeout:
    s.enqueue(n, n.Step, n.worker+" 心跳超时，重新入队")
// 等待重试，而且时间到了
case n.status == api.FailRetry && !now.Before(n.nextRetry):
    s.enqueue(n, n.Step, "到了重试时间")
}
```

server 分不清机器是宕机还是卡住，只知道“没消息了”。如果旧机器后来恢复，[`leased`](../../server/server.go#L244) 会发现它的 `Attempt` 已过期，拒绝它的心跳和汇报。

## 状态只在一个地方修改

[`swap`](../../server/server.go#L233) 要求“当前状态和我以为的一样”才会修改，相当于：

```sql
UPDATE node SET status = '新状态' WHERE id = ? AND status = '旧状态'
```

本示例用一把锁保护全部数据，所以不会真的冲突。换成数据库和多个 server 实例后，就靠这个条件保证只有一方修改成功。

每次修改都会打印一行日志，**看懂日志就看懂了调度过程**。

## 启动参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| `-addr` | `127.0.0.1:18080` | 监听地址 |
| `-beat-timeout` | `3s` | 多久没心跳算宕机，打断点时改成 `1h` |

## 用 curl 亲手推进一个任务

不启动 worker，由你来扮演它。先启动服务端，心跳超时调大，这样可以慢慢操作：

```bash
go run ./cmd/server -beat-timeout 1h
```

另开一个终端，依次执行下面的命令，每执行一条，就看一眼服务端的日志。

**1. 创建父任务**，它没有父任务，所以立刻入队：

```bash
curl -s localhost:18080/push -d '{"executor":"demo_root","params":{}}'
```

**2. 领取父任务**，返回 `"step":"run","attempt":1`：

```bash
curl -s localhost:18080/poll -d '{"worker":"我","executors":["demo_root"],"size":1}'
```

**3. 添加子任务**：

```bash
curl -s localhost:18080/push -d '{"id":"task-1/a","parentId":"task-1","executor":"demo_part","params":{}}'
```

**4. 试着领取子任务**，等 5 秒后返回 `{"tasks":null}`。父 Run 没完成，`runLatch` 拦住了它：

```bash
curl -s localhost:18080/poll -d '{"worker":"我","executors":["demo_part"],"size":1}'
```

**5. 汇报父任务 Run 成功**，日志显示子任务被放行：

```bash
curl -s localhost:18080/feedback -d '{"id":"task-1","attempt":1,"success":true}'
```

**6. 再次领取子任务**，这次立刻拿到：

```bash
curl -s localhost:18080/poll -d '{"worker":"我","executors":["demo_part"],"size":1}'
```

**7. 用错误的领取编号发心跳**，返回“任务已不属于这次领取”：

```bash
curl -s localhost:18080/beat -d '{"id":"task-1/a","attempt":99}'
```

**8. 汇报子任务 Run 成功**，它进入自己的 Post：

```bash
curl -s localhost:18080/feedback -d '{"id":"task-1/a","attempt":1,"success":true}'
```

**9. 领取子任务的 Post**，注意 `attempt` 变成了 2：

```bash
curl -s localhost:18080/poll -d '{"worker":"我","executors":["demo_part"],"size":1}'
```

**10. 汇报子任务 Post 成功**，日志显示父任务的 Post 入队：

```bash
curl -s localhost:18080/feedback -d '{"id":"task-1/a","attempt":2,"success":true}'
```

**11. 领取父任务的 Post**：

```bash
curl -s localhost:18080/poll -d '{"worker":"我","executors":["demo_root"],"size":1}'
```

**12. 汇报父任务 Post 成功**，整棵树完成：

```bash
curl -s localhost:18080/feedback -d '{"id":"task-1","attempt":2,"success":true}'
```

**13. 查看任务树**，两个任务都是 `success`：

```bash
curl -s localhost:18080/tree -d '{"id":"task-1"}'
```

想看重试，把第 5 步换成下面这条，1 秒后日志会显示重新入队。之后重新领取时，`attempt` 会变成 2，后面汇报要用新编号：

```bash
curl -s localhost:18080/feedback -d '{"id":"task-1","attempt":1,"success":false,"message":"我故意失败","maxRetry":3,"retryDelayMs":1000}'
```

## 建议的阅读顺序

`Push` → `enqueue` → `Poll` → `Feedback` → `ackRun` → `finish` → `nack` → `Scan`
