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
| 并发恢复探测只放行一笔，迟到回包不能重置熔断 | [breaker_test.go](../internal/pipe/breaker_test.go) |
| 熔断按工作区和服务隔离，连接替换后恢复 | [circuit_test.go](../internal/relay/circuit_test.go) |
| HTTP 槽耗尽仍能撤权，排空时拒绝新写入 | [lifecycle_test.go](../internal/relay/lifecycle_test.go) |
| 进程收到 SIGTERM 后先完成已受理的 POST | [drain_e2e.py](../tools/drain_e2e.py) |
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

## 候选版工程联验

Go 1.26.4 下执行仓库检查和全包竞态测试。转发、连接与退出逻辑额外乱序运行八轮竞态检查。在临时 MySQL、Redis 和两个网关进程间，关键依赖中断时两台网关的存活探针均保持 200，就绪探针由 200 变为 503，恢复后回到 200。跨节点转发和单设备撤权一并验证。

使用 Go 1.27.5 编译的 Linux 候选程序另跑回环、真实退出信号、双节点及产品服务联验。产品端采用提交 `9e2d4f7`，验证同键重试、两台设备重放、已读确认、进程重启和审批去重。审批演练使用模拟邮箱。

上述功能检查不衡量吞吐或公网容量。完整回环工作负载见[发布验收方法](qualification.md)。

## 历史本地验证记录

2026-12-21，网关 [697c423](https://github.com/kingcrimson6666/xiaotuan-gateway/commit/697c42343480d7e7ea843b4c908f897dff3a1c17) 与产品 [cac0b95](https://github.com/kingcrimson6666/xiaotuan/commit/cac0b956b3866204934e5c49522ad56e4a5ee728)。环境为 WSL 中的 Ubuntu 22.04、Go 1.26.4、Python 3.10.12、MySQL 8.0.46 和 Redis 6.0.16。以下结果来自开发机上的独立副本，GitHub Actions 状态见[对应工作流](https://github.com/kingcrimson6666/xiaotuan-gateway/actions/workflows/ci.yml)。

| 入口 | 结果 |
| --- | --- |
| [基础验证](../tools/verify.sh) | 格式、模块校验、Go 静态检查、单元测试、命令构建、28 条 Python 工具测试和回环冒烟均通过 |
| [账号与设备](../identity/README.md) | 18 条 Python 测试通过，覆盖首次绑定、设备证明、授权配置、桌面会话与改密 |
| [隔离验证](../tools/verify-isolated.sh) | Go 竞态检查与双网关演练通过。独立验证跨节点票据、竞争注册、迁移、Redis 中断恢复及单设备撤权 |
| [产品联验](https://github.com/kingcrimson6666/xiaotuan/blob/main/platform/tools/reliability.py) | 服务提交后断线、重连查证、重复提交、跨端已读与审批去重通过 |

测试使用本地临时身份和数据库。回显服务与脚本工作线程不调用外部模型。此次只复算了历史性能样本，没有重新测量公网或生产容量。
