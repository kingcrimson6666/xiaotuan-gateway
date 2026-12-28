<h1 align="center">Xiaotuan Gateway</h1>

<p align="center">为<a href="https://github.com/kingcrimson6666/xiaotuan">小团</a>构建的 Go 接入网关，连接客户端与用户专属的云电脑</p>

<p align="center">
  <a href="README.en.md">English</a> ·
  <a href="docs/design.md">设计与协议</a> ·
  <a href="docs/engineering.md">慢连接案例</a> ·
  <a href="docs/integration.md">集成验证</a> ·
  <a href="docs/performance.md">性能测试</a> ·
  <a href="docs/rollout.md">上线记录</a>
</p>

## 为什么需要有状态路由

小团采用一人一台云电脑的架构。即使两台云电脑运行着相同的程序，它们保存的对话和工作资料也属于不同的人。同一用户从电脑和手机发出的请求，必须送到同一个工作区。

网关先根据设备身份和账号绑定关系确定**目标云电脑**，再查找这台云电脑的**当前连接**。断线重连时，转发路径可以改变，工作区的归属保持不变。

## 连接如何建立

```mermaid
flowchart LR
    D["客户端"] <--> G["接入网关"]
    G <--> C["Connector"]
    subgraph VM["用户专属云电脑"]
        C <--> A["云端助理"]
    end
```

客户端连接网关，云电脑上的 Connector 也主动向网关建立双向隧道。请求和结果通过这条隧道往返，助理服务无需直接暴露在公网。

## 两个仓库的分工

- **xiaotuan-gateway** 负责将请求送到正确的工作区。网关与 Connector 之间的通信约定见[隧道协议](proto/gateway.proto)。
- **[xiaotuan](https://github.com/kingcrimson6666/xiaotuan)** 负责在工作区内决定消息属于哪段会话，以及助理可以执行哪些操作。

如需本地验证，可从[单机回环](docs/integration.md#先跑单机回环)开始。测试会创建临时身份，无需接入私人云电脑。

[展示用途与授权边界](LICENSE.md) · [安全说明](SECURITY.md) · [第三方声明](THIRD_PARTY.md)
