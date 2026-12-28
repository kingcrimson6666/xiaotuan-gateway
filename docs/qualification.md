# 单网关发布验收

[运行与故障处置](operations.md)说明故障域和回退步骤。[历史性能记录](performance.md)与当前发布样本分开保存。单网关资格仅涵盖回环传输，线上还需要跨机器、实际网络、依赖容量和灰度观察。

## 先跑工程检查

在一次性 Linux 测试环境使用普通账号，按[集成说明](integration.md)准备依赖。临时 MySQL 只监听本次的 Unix 套接字。双节点场景另启临时 Redis，使用独立身份。产品审批联验属于相邻项目的测试，不会发出真实邮件。

```sh
python3 -B -m unittest discover -s identity -p 'test_*.py'
bash tools/verify.sh
bash tools/verify-isolated.sh
go test -race -shuffle=on -count=8 ./cmd/gateway ./internal/pipe ./internal/relay
```

检查覆盖 HTTP 和 WSS 回显、队列饱和、超时与取消、熔断探测、撤权、真实进程 SIGTERM、双节点切换、就绪和共享依赖恢复。管理监听只接受本机流量。

## 冻结程序与样本

保持发压器不变。构建基线和候选两个目录，每个包含名为 `gateway` 的对应程序和同一份 `scale`。两者都使用 Linux amd64 同一编译器、相同构建选项。每个新版本建立独立的结果目录。若只具备当前源码，可以与自己先前保留的版本配对。核对历史成绩时必须具备该批次相同的构建摘要，不能把其他基线的统计当成原结论。

```sh
mkdir -p candidate baseline
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -buildvcs=false -ldflags='-s -w' -o candidate/ ./cmd/...
# 将此前独立构建并验证过的旧版放在 baseline/gateway
cp candidate/scale baseline/scale
python3 -B tools/production_matrix.py run --tag bench \
  --baseline baseline/gateway --candidate candidate/gateway --driver candidate/scale
mkdir run/evidence
```

`plan.json` 固定程序摘要、每项判定器与门槛。`jobs.json` 按执行顺序列出程序目录、场景和参数。记录两份文件的 SHA-256。不得按结果重排配对，不能用单轮替换表现较差的一轮。失效批次保留原始样本、失败原因和对应构建，修复后另建批次。

## 运行条件

- 使用空闲的 Linux amd64 测试宿主机，具备 cgroup v2、CPU 和内存控制器、systemd、Go、Python、iproute2、taskset、MySQL 8。现有场景按 16 个逻辑处理器规划亲和性，网关用逻辑 CPU 0 和 2，4 CPU 校准组用 0 到 3。发压、数据库和采样开销在网关限额之外。
- 每个样本使用一次性普通用户服务，独立回环网络、临时目录和委托控制组。外层只运行一个样本。子控制组的网关限额 2 CPU、2 GiB、无交换。驱动校准只用于证明供压余量。不得把 4 CPU 的结果计入 2 CPU 容量。
- 下面只演示清单第一条。在有相应权限的独立测试机上，从仓库根目录以普通账号执行。systemd 创建资源隔离环境，测试程序仍以该普通账号运行。每一轮都使用全新的作用域。优先保留标准错误以便定位失败，只有测试完成后才将完整行纳入证据目录。

```sh
test "$(id -u)" -ne 0 || exit 1
sudo systemd-run --quiet --pipe --wait --collect --uid="$(id -u)" \
  -p PrivateNetwork=yes -p PrivateTmp=yes -p Delegate=yes \
  -p MemorySwapMax=0 -p LimitNOFILE=131072 -p NoNewPrivileges=yes \
  -p "WorkingDirectory=$PWD" -E "BIN=$PWD/baseline" \
  -E "RUN_LABEL=bench-00-short_pairs" \
  /bin/bash tools/perf_isolated.sh custom \
  -accounts 2500 -active 160 -seconds 40 -warm 9 -tunnel-basis 5 \
  >run/bench-00-short_pairs.partial &&
  mv run/bench-00-short_pairs.partial run/evidence/bench-00-short_pairs.jsonl
```

### 发压器的内存配置

默认配置保持原样。在内存与其他应用共享的机器上，可在启动临时服务时设置 `AG_PERF_DRIVER_PROFILE=compact`。该值对 `large-mixed` 与 `large-reference` 生效。发压器使用 12 个逻辑处理器、`GOMEMLIMIT=1750MiB`、`GOGC=160` 和 `GODEBUG=gcshrinkstackoff=1`。这组参数降低发压端的内存峰值，代价是更频繁的垃圾回收。应检查实际迟发与单独校准结果。

同一批次需要统一选择发压配置，并记录在批次说明中。网关子进程使用独立的运行时变量，网关配额、`GOGC=100`、计时方式、目标、校准门槛与判定器不随上述选项改变。驱动器和数据库均在网关配额之外。比较不同主机的结果时，请同时说明这些差异。

## 21 项门槛

| 负载 | 样本数 | 判定 |
| --- | ---: | --- |
| 8,000 条/秒，短、长两组 | 20 | 各五对，交替执行顺序。每对 SELECT 有改善，中位降幅至少 10%。P99、RSS 与有效吞吐的配对中位退化各不超过 5% |
| 逐条与合并发送 | 12 | 每种三对，每秒 25,000 个片段，5 台设备停读。每对健康端 P99 退化 ≤20%，控制 P99 ≤500 ms，全部恢复 |
| 驱动校准 | 6 | 联合组、两种包长及三次混合流。每项有效回显达到对应基准的 130% |
| 联合、256 B、1 KiB | 9 | 30 秒预热加 180 秒测量。目标每秒分别为 10,100、22,000、19,000 条。三轮全部满足对应吞吐门槛、往返 P99 ≤30 ms 及双向内部 P99 <10 ms。万连接联合组峰值占限额 ≤85% |
| 设备、隧道、过期、目录阻塞和撤权 | 15 | 每种三轮，按受影响集合核对关闭、恢复、过期与撤销身份的拒绝数量。恢复 P99 ≤30 秒且全部 ≤60 秒 |
| 空闲及准入 | 6 | 万连接空闲每条增量小于 64 KiB，另一组按默认上限 16,384 条测准入，每秒至少 500 条。两组均三轮 |
| 连续轮换 | 1 | 同一进程连续 12 个五分钟窗口，60,000 次轮换，36,360,000 条回显。首尾各十分钟合并直方图后 P99 增幅 ≤10%，堆、协程和句柄的中位增长各 ≤5% |

## 复核

每次运行生成一份以标签命名的 JSONL 文件，每份只含一个原始结果。完整放行要求所有样本通过。前缀检查仅对已经完成的样本验证配置和资源边界。禁止把部分运行、事先声明的期望值或 `perf_audit.py` 的成功退出当作发布结论。

```sh
python3 -B tools/verify_matrix.py run --prefix
python3 -B tools/perf_audit.py run/evidence run/plan.json run/analysis
python3 -B tools/qualify_perf.py run/evidence run/plan.json --out run/qualification.json --require-pass
python3 -B tools/verify_matrix.py run
python3 -B -S tools/release_summary.py run
```

`verify_matrix.py` 重新生成整份清单，核对所有标签、样本顺序、每一轮的实际参数、构建、时钟、内存及 CPU 限额，再调用原资格判定器。用途为发现配置漂移与缺失样本。SHA-256 用于内容一致性核对，独立复跑仍需要相同条件。

`release_summary.py` 仅在完整验收通过后输出公开摘要。输出限于程序摘要、固定的角色名和数值指标，不含运行标签、时间、机器路径、逐秒记录或配置。公开摘要用于查阅各组结果，原始样本及直方图留在隔离的验收环境中。
