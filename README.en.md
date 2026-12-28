<h1 align="center">Xiaotuan Gateway</h1>

<p align="center">A Go gateway connecting <a href="https://github.com/kingcrimson6666/xiaotuan/blob/main/README.en.md">Xiaotuan</a> clients to each user’s dedicated cloud computer</p>

<p align="center">
  <a href="README.md">简体中文</a> ·
  <a href="docs/design.md">Design and protocol</a> ·
  <a href="docs/engineering.md">Slow reader case (Chinese)</a> ·
  <a href="docs/integration.md">Integration</a> ·
  <a href="docs/performance.md">Benchmarks</a> ·
  <a href="docs/rollout.md">Deployment record (Chinese)</a>
</p>

## Why routing is stateful

Each Xiaotuan user has a dedicated cloud workspace. Two computers can run identical software and still hold different working contexts. When someone signs in from a laptop and a phone, both devices need to reach that person’s workspace.

The gateway verifies the device identity and looks up the **cloud computer** assigned to the account. It then finds the **active connection** to that computer. A reconnect can change the route while the workspace stays the same.

## How connections are established

```mermaid
flowchart LR
    D["Client"] <--> G["Gateway"]
    G <--> C["Connector"]
    subgraph VM["Dedicated cloud computer"]
        C <--> A["Assistant"]
    end
```

The client connects to the gateway. The Connector on the cloud computer initiates a bidirectional tunnel to the same gateway. Requests and responses travel through that tunnel, so the assistant service needs no public endpoint.

## Where the two projects meet

- **xiaotuan-gateway** routes requests to the correct workspace. The [tunnel protocol](proto/gateway.proto) defines how the gateway and Connector communicate.
- **[xiaotuan](https://github.com/kingcrimson6666/xiaotuan/blob/main/README.en.md)** determines which conversation a message belongs to and which actions the assistant may take within that workspace.

The [local loopback check](docs/integration.md#先跑单机回环) creates temporary identities and runs independently of any private workspace.

[Portfolio use and rights](LICENSE.md) · [Security](SECURITY.md) · [Third-party notices](THIRD_PARTY.md)
