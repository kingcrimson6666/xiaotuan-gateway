# Xiaotuan Gateway

[简体中文](README.md) · [Design](docs/design.md) · [Benchmarks](docs/performance.md) · [Integration](docs/integration.md)

A Go access gateway for a cloud personal assistant. Desktop and mobile clients connect over HTTPS and WebSocket. A Connector on the user's cloud computer initiates an authenticated, bidirectional gRPC stream. The gateway checks account, device and workspace bindings before forwarding an allowed request.

## Run locally

Use Go 1.26+ from the repository root.

```sh
go mod download
go mod verify
go vet ./...
go build ./...
go test -count=1 ./...
```

On Linux, run `bash tools/verify.sh` as an unprivileged user with Git and Python 3.10+. This builds a temporary gateway and Connector, creates short-lived identities, and checks HTTPS and WSS echo traffic over loopback. It does not require Hermes, a cloud account or a model key.

MySQL and Redis tests are skipped without isolated instances. With the required local binaries and the dependencies from `tools/requirements-test.txt`, run `bash tools/verify-isolated.sh` for race detection and the two-node exercise.

## Start reading here

- [Tunnel protocol](proto/gateway.proto) and [connection replacement](internal/pipe/registry.go).
- [Queue accounting](internal/pipe/queue.go) and [slow-consumer isolation](internal/relay/backpressure_test.go).
- [Confirmed device revocation](internal/relay/mobile.go) and [retry scenarios](internal/relay/mobile_test.go).
- [MySQL directory](internal/access/mysql.sql), [route allowlist](internal/routes/routes.go) and [experimental cluster support](internal/cluster).

A historical loopback run dedicated 2 CPU cores and 2 GiB to the gateway. It held 10,000 WSS connections and 2,500 mTLS tunnels, with 300 active devices sending 1 KiB messages. The lowest throughput over three 180-second runs was 14,999.73 messages/s and the worst round-trip P99 was 29.951 ms. This measured synthetic echo, without model inference. Four strict performance checks remained open. The split version has separate [ticket microbenchmark data](docs/ticket-samples.json).

The companion product repository is named `xiaotuan`. See [security notes](SECURITY.md) and [third-party information](THIRD_PARTY.md).
