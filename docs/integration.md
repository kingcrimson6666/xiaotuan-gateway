# 如何复现联验

## 先跑单机回环

在 Linux 上用普通用户从仓库根目录执行。准备 Go 1.26.4、Python 3.10+、Git 和 Python 虚拟环境支持。这一步无需启动 MySQL、Redis 或云端助理。

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r tools/requirements-test.txt
bash tools/verify.sh
python -B -m unittest discover -s identity -p 'test_*.py'
```

第一组检查覆盖格式、依赖校验、静态检查、Go 测试、构建、工具测试和本机回显。第二组检查用临时身份验证[账号绑定及设备签发](../identity/README.md)。回显结果用于确认消息可以往返，吞吐量请参考[性能记录](performance.md)。

## Linux 故障测试

在同一虚拟环境中另行准备 C 编译器、MySQL 8.0 的 `mysqld` 和 `mysql`，以及 `redis-server`。脚本默认从 `/usr` 找数据库二进制。可以通过 `DB_PREFIX` 指定含有 `bin/` 和 `sbin/` 的独立工具目录。

```sh
bash tools/verify-isolated.sh
```

脚本分别为 Go 竞态测试与双网关演练新建临时 MySQL 数据目录。MySQL 与 Redis 测试使用本机 Unix 套接字。无需提供工作数据库凭据。请保留脚本的普通用户和临时目录检查。

| 要核对的行为 | 对应入口 |
| --- | --- |
| 设备登记、配对与撤销 | [access_test.go](../internal/access/access_test.go) |
| 慢连接隔离后可以重连 | [backpressure_test.go](../internal/relay/backpressure_test.go) |
| 原生事件和普通调用都能使用相同隧道 | [e2e_test.go](../internal/relay/e2e_test.go) |
| 迁移时拒绝重放、Redis 中断时关闭旧通路 | [cluster_e2e.py](../tools/cluster_e2e.py) |

## 与 Personal Agent 联验

将产品和网关放在同一父目录下，目录名分别为 `xiaotuan` 和 `xiaotuan-gateway`。在网关目录运行。以下命令假定上面的虚拟环境已启用。

```sh
bin=$(mktemp -d)
go build -o "$bin/" ./cmd/...
cd ../xiaotuan
python -m pip install -r requirements-test.txt
python -B platform/tools/reliability.py "$bin"
```

该测试运行真实产品 HTTP 服务、SQLite、网关、Connector 和脚本工作线程，验证提交后断线、相同请求重试、同话题排序、跨设备已读、审批过期、摘要变化与重复审批。外发目标为进程内测试接收端。测试完成后可以清理本次创建的二进制目录。

## 配置与运维

[配置结构](../internal/config/config.go)和 [lab 生成器](../cmd/lab/main.go)说明了各进程依赖的文件类型。临时身份仅限本机演示。连接真实工作区前，需另行配置可信证书、签发服务、设备目录、网络边界、产品授权与生命周期管理。不要将实验私钥、配对码、真实服务参数或整份诊断日志提交到仓库。
