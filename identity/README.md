# 账号绑定和设备登记

这个目录展示单人工作区如何认出新设备。手机号和邮箱是同一个账号的两个登录名。首次绑定由已获授权的管理端完成，不开放自助注册，也没有短信和邮箱验证。账号数据与设备目录分别管理。

## 在本地验证

在 Linux 上从网关根目录运行。测试会临时生成设备、签名密钥和证书，并以回调模拟操作系统内的设备登记。无需管理员权限、工作数据库和公网端口。

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r tools/requirements-test.txt
python -B -m unittest discover -s identity -p 'test_*.py' -v
go test -count=1 ./cmd/owner-login ./cmd/device-login
```

## 沿着请求读代码

| 环节 | 信任依据 | 实现 |
| --- | --- | --- |
| 初次绑定 | 管理员预先指定工作区。绑定程序只从标准输入读一次资料，已存在的账号不会被覆盖 | [account.py](account.py) |
| 手机登记 | TLS 登录入口限制请求大小、速率和并发。口令核对通过后，仅设备请求与持有证明进入签发端 | [owner-login](../cmd/owner-login/main.go)、[account.py](account.py) |
| 授权下发 | 核对请求签名、设备状态、工作区、请求摘要与证书公钥。只从允许的字段生成有时限的签名配置 | [enrollment.py](enrollment.py)、[签发测试](test_enrollment.py) |
| 桌面访问 | 预先登记的设备使用双向 TLS。私有登录端按账号、设备、权限版本和客户端证书绑定桌面会话 | [设备登录端](../cmd/device-login/desktop.go)、[desktop.py](desktop.py) |

磁盘上的账号记录含手机号、邮箱、随机盐和 Argon2id 校验值。桌面会话单独存摘要与期限，退出或改密后旧会话不能再换取新令牌。现有短期令牌和已建立的连接还有自己的有效期与撤权机制。登录名及账号状态都属于私有数据。

## 实际部署还需要什么

- 管理员负责建立独立的进程身份、受限目录和 Unix 套接字。通过 `XT_OWNER_ID` 指定所有者，通过 `XT_IDENTITY_DIR` 和 `XT_IDENTITY_GROUP` 管理状态文件。Windows 首次绑定命令 `xt-owner-bind` 由操作者配置到受信任的 SSH 主机，对接 `account.py bind`。不要把密码放进命令行。
- 公网入口使用套接字激活和独立的 TLS 证书。私有核对端和签发端分别使用 `XT_CHECK_SOCKET` 与 `XT_ISSUE_SOCKET`。桌面端使用独立的 `XT_DESKTOP_SOCKET`，需在设备登录服务的 `desktop` 配置中明确指定账号和设备。
- 每个本地请求使用一条连接。核对端和签发端读取一份 JSON 后返回三位状态码、换行和可选响应体。桌面端使用自己的 JSON 请求与响应。宿主机负责限制可连接的进程并提供标准输入、输出与套接字之间的衔接。
- 签发函数 `issue` 接受宿主机的 `register` 实现。宿主机根据已验签的请求执行幂等登记、设备撤权复核、私网配置和失败回退。仅在权限与网络均就绪后才能返回 `ready=True`。公开仓库保留接口与可执行测试，不分发私人环境的运维脚本、密钥或账号库。

参见[桌面构建](https://github.com/kingcrimson6666/xiaotuan/blob/main/desktop/README.md)与 [Android 登记](https://github.com/kingcrimson6666/xiaotuan/blob/main/android/README.md)。
