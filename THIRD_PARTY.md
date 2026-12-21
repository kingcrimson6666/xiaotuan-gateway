# 依赖与来源

这是小团项目的接入网关、Connector 和测试工具。服务接口针对 Hermes 工作区做了适配。[Hermes Agent](https://github.com/NousResearch/hermes-agent) 运行在产品侧。

- [go.mod](go.mod) 与 [go.sum](go.sum) 记录 Go 依赖及模块校验值。可用 `go list -m all` 查看完整依赖图。
- [wire](wire) 中的 Go 文件由项目的 [Protobuf 定义](proto/gateway.proto)生成。修改协议后需重新生成并验证两端兼容性。
- [tools/requirements-test.txt](tools/requirements-test.txt) 列出联验工具与单人账号模块的 Python 依赖。MySQL、Redis 与 Go 工具链由运行环境提供。

各第三方组件按其随附的许可使用。本目录未将这些许可扩展到项目原创代码。

原创部分的使用范围见[作品展示与权利声明](LICENSE.md)。
