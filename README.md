# Xiaotuan Gateway

**小团的 Go 接入网关与云端 Connector。** 电脑和手机可以同时访问同一个工作区。网关负责找到账号绑定的云电脑，云电脑中的 Personal Agent 负责把消息分配给会话。

[English](README.en.md) · [本地验证](#本地验证) · [协议与故障处理](docs/design.md) · [性能记录](docs/performance.md) · [跨仓联验](docs/integration.md)

```mermaid
flowchart LR
    Win["Windows · Web"] -->|HTTPS / WSS| G["Go Gateway"]
    Phone["Android"] -->|私网 HTTPS / WSS| G
    G --> D[("MySQL<br/>账号 · 设备 · 绑定")]
    C["Connector"] -->|主动建连<br/>双向 gRPC / mTLS| G
    C -->|本机受限接口| P["Personal Agent<br/>Hermes 工作区"]
```

**项目状态**　单用户内测。单节点支持独立运行，Redis 租约和双节点转发属于实验功能。网关内有 Hermes 适配逻辑。回显实验可以脱离产品、模型账号和云服务器独立运行。

## 本地验证

使用 Go 1.26 或更新版本。在仓库根目录执行下列命令。首次安装依赖需要访问 Go 模块源。

```sh
go mod download
go mod verify
go build ./...
go vet ./...
go test -count=1 ./...
```

MySQL 和 Redis 用例在缺少隔离环境时会跳过。Windows 也可以执行上述命令，`cmd/scale` 是 Linux 专用程序。

在普通用户的 Linux 环境中，使用 Bash、Python 3.10+ 和 Git 执行以下脚本。

```sh
bash tools/verify.sh
```

脚本在临时目录构建二进制、创建短期测试身份、启动回环网关与 Connector，并核对 HTTPS、WSS、合并写入和空闲连接。看到 `S0: PASS` 表示本轮回显内容、顺序及投递计数符合预期。

完整的隔离数据库、竞态检测及跨节点验证需要 MySQL 8.0、Redis、C 编译器及 Python 虚拟环境。具体步骤见[联验说明](docs/integration.md)。

## 三个工程问题

| 场景 | 设计 | 阅读入口 |
| --- | --- | --- |
| 一台设备停止读消息，如何保护另一台设备 | 按连接分流，队列同时计入单台云电脑与进程级字节预算，超限后终止受影响的流 | [队列](internal/pipe/queue.go) · [慢连接测试](internal/relay/backpressure_test.go) |
| Connector 重连时旧响应迟到 | 请求标识归属一次 Connector 注册，替换旧连接，取消后拒收迟到结果 | [连接](internal/pipe/link.go) · [回归测试](internal/pipe/link_test.go) |
| 桌面端撤销手机权限后，旧连接何时关闭 | 核对产品确认回执，按当前账号和目标设备更新登记，关闭对应连接，允许安全重试 | [实现](internal/relay/mobile.go) · [重复操作及失败重试](internal/relay/mobile_test.go) |

## 性能记录

历史回显实验中，网关独享 **2 核、2 GiB** 配额。在保持 10,000 条 WSS、2,500 条 mTLS 隧道，300 个设备主动收发 1 KiB 消息时，三轮最低 14,999.73 条/秒，最差往返 P99 为 29.951 ms。

这是历史压测版本在本机 Linux 子系统的回环成绩。实际同机争用、网络、模型推理和工作负载都会影响体验。当前拆仓版本复查了协议、故障恢复及票据签发开销，未重跑该容量实验。详见[测试条件与未通过项](docs/performance.md)。

## 目录

| 路径 | 内容 |
| --- | --- |
| [cmd](cmd) | gateway、connector、device-login、control 以及 lab、bench、scale |
| [internal/access](internal/access) | 设备身份、令牌、绑定、配对与 MySQL 表结构 |
| [internal/relay](internal/relay) · [internal/pipe](internal/pipe) | 接入、取消、背压、心跳与队列 |
| [internal/routes](internal/routes) · [internal/hermes](internal/hermes) | 双端路径检查与云端受限适配 |
| [proto/gateway.proto](proto/gateway.proto) · [wire](wire) | 网关与 Connector 的协议定义和 Go 生成文件 |
| [tools](tools) | 隔离联验、回显、性能分析及报告生成 |

配套产品仓库名为 `xiaotuan`。单独运行上述回显流程不需要下载它。依赖及使用范围见[第三方说明](THIRD_PARTY.md)。
