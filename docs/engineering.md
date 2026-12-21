# 手机停止读消息，电脑还能继续工作吗

同一用户从手机和电脑进入自己的云电脑。两台设备共享一条 Connector 隧道。如果手机退到后台，服务端还在向它发送事件，某个写入可能长时间无法完成。直接等待这个写入会影响其他设备，持续缓存又会耗尽内存。

这个问题可以从[慢读端集成测试](../internal/relay/backpressure_test.go)开始看。它只在本地测试服务器里制造有限数据，验证另一台设备仍能工作，并检查慢设备恢复后能否再次连接。

## 先确定目的地，再隔离流量

```mermaid
flowchart LR
    A["电脑"] <-->|WSS| X["电脑的逻辑流"]
    B["手机"] <-->|WSS| Y["手机的逻辑流"]
    X <--> L["账号对应的活跃连接"]
    Y <--> L
    L <-->|"双向 gRPC"| C["Connector"]
    C <--> W["用户的工作区"]
```

[设备目录](../internal/access/mysql.sql)保存用户与云电脑的绑定。[连接注册表](../internal/pipe/registry.go)保存当前进程里该账号可用的连接。设备换网络时可以替换连接，不能把请求发到别人的空闲云电脑。网关定位工作区之后，选择会话的工作由[产品调度器](https://github.com/kingcrimson6666/xiaotuan/blob/main/engine.py)完成。

[隧道实现](../internal/pipe/link.go)在一条连接上区分普通调用和长连接流。每条流有自己的状态。排队使用[有界队列](../internal/pipe/queue.go)，通过非阻塞尝试反馈是否允许入队。一个消费停滞的逻辑流不能无限占用其他流赖以工作的队列空间。

| 需要控制的资源 | 约束 | 怎样验证 |
| --- | --- | --- |
| 单条流的待发消息 | 同时限制队列项数和字节数，入队失败交由上层处理 | [慢消费者与预算回收测试](../internal/pipe/link_test.go) |
| 单台云电脑和整个进程的排队数据 | 在两层预算中预留字节，取走、丢弃或入队失败时释放相应额度 | [预算实现](../internal/pipe/queue.go) |
| 活跃流和在途请求 | 独立限制并发，取消请求后忽略迟到的回复 | [并发测试](../internal/relay/stream_limit_test.go)与[取消测试](../internal/relay/cancellation_test.go) |

这些预算只覆盖受管队列。Go 运行时、TLS、gRPC 和内核缓冲仍要单独观测。慢端隔离也有边界，若整条隧道失效，共用它的设备都需要等待恢复。

## 为什么旧连接不能直接按账号删除

连接替换时，旧连接和新连接可能在短时间内同时存在。如果旧连接在清理时只做一次按账号删除，刚建立的新连接也会被移除。

1. `Registry.Put` 在对应分片内发布新连接，释放锁后再停止旧连接。注册表使用 64 个分片，减少无关账号之间的锁竞争。
2. `Registry.Remove` 在锁内比较当前实例和准备移除的实例。只有两者相同才删除映射并减少计数。
3. 双节点实验将同样的问题扩展到进程之间。[Redis 租约](../internal/cluster/node.go)标记连接归属，过期持有者不得续租或删除新归属。[节点测试](../internal/cluster/node_test.go)覆盖这一点。

双节点实验还会中断 Redis，核对已有通道关闭、新请求被阻断，以及恢复后可以重新发现目标。这是连接归属与故障恢复测试。它没有测量水平扩容比例。

## 从单元测试到两仓联验

在 Linux 下使用普通用户，从本仓库根目录运行。前两个命令可分别检查并发行为和慢读端，不需要私人云机。

```sh
go test -count=1 -race ./internal/pipe
go test -count=1 -race ./internal/relay -run '^TestSlowWSSReaderIsolatedAndCanRejoin$'
python3 -B -S tools/check_capacity.py
```

第三个命令只复算[历史回环实验](performance.md#历史容量实验)。历史实验中的消息合并选项处于关闭状态。[合并协议](../internal/relay/batch.go)需要显式协商，不能把那组吞吐数字归因于合并写入。

接下来的[隔离联验](integration.md)会启动临时 MySQL、Redis 和两个网关进程。要理解重连时为什么不能自动重发写请求，可继续阅读[产品端如何找回未确认的提交](https://github.com/kingcrimson6666/xiaotuan/blob/main/docs/engineering.md)。
