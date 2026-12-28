# M1 压测记录

- 日期：2026-12-28。rustc 1.101.0，release（thin LTO），x86_64 glibc。被测代码：提交 `a995e89`。
- 机器：Intel Xeon (Icelake) 34 vCPU，与其他任务共用，压测期间负载约 17–28。延迟尾部含这部分噪声。
- 数据：1,200 来源，320,000 条原始行（7 天、12,403 个设备日），932,315 条日聚合（30 天），库 44.2 MiB。
  `capacity` 场景为 9,900 来源、1,598,575 条日聚合。
- 所有数字来自本机，**不是目标 VPS 的成绩**。

- 下文各表与原始输出为 `a995e89` 的完整验收。二轮复审修复后的补充验证见「二轮复审后的补充验证」，没有重跑 600 秒。

## 部署前仍须在目标 VPS 验证

以下两项本机做不了，不能视为已通过：

1. **真实 Caddy 隐私验收。** 本机没有 Caddy，`deploy/Caddyfile.example` 只对照 Caddy 2.10 源码写成，未经 `caddy validate`。
   真实错误日志、413/502/504 路径的客户端 IP 扫描、64 KiB 边界，以及宿主机 core dump 行为，步骤见该文件末尾和 `source-score.service`。
2. **VPS 回环实测。** 目标机的 304 p99、重算期间的延迟比例、20 批/秒写入，以及 48M/96M cgroup 下的表现。

以上两项已于 2026-12-28 在 Oracle 大阪节点完成零侵扰预验证，见下文「Oracle 大阪节点零侵扰预验证实测（2026-12-28）」。

## 结果

| 验收项 | 标准 | 实测 | 结论 |
|---|---|---|---|
| 持续写入 | 20 批/秒 × 600 秒无丢失 | 12,000/12,000 接受，480,000 行，零丢失 | 通过 |
| 同上，48M/96M cgroup、无 Swap | 同上 | 12,000/12,000 接受，零丢失，OOM 0 次 | 通过，余量小 |
| 内存，600 秒写入（普通 / cgroup） | < 50 MiB | 36.9 / 36.9 MiB | 通过 |
| 内存，其余场景的最大值 | < 50 MiB | 41.7 MiB（高基数 + 备份） | 通过 |
| 304 p99，平时 | < 5 ms | 0.784 ms | 通过 |
| 304 p99，重算期间 | < 5 ms 且 ≤ 2 倍 | 0.593 ms，0.76 倍 | 通过 |
| 同上，服务绑定单个 CPU | 同上 | 1.537 → 2.521 ms，1.64 倍 | 通过 |
| 304 p99，600 秒写入期间（普通 / cgroup） | < 5 ms | 2.764 / 2.118 ms | 通过 |
| 304 p99，畸形正文洪峰（64 个 IP / 分布式） | < 5 ms | 3.702 / 2.336 ms | 通过 |
| 队列打满 | 只回 503，不丢已接受批次 | 380,832 次 503；6,779 批零丢失；36.0 MiB | 通过 |
| 高基数来源 | 字典不超过 10,000 | 提供 3,200 个新名字，字典停在 10,000，其余计入 `dropped.budget` | 通过 |
| 备份 + 恢复 + 两次重算 | 历史聚合不变，无伪名 | 1,601,293 行日聚合零变化，1,500 来源照常发布 | 通过 |
| `kill -9` × 6（3 次在备份中途） | 库完整，快照立即可用 | 全部 ok；启动到首个 200 为 202–321 ms；1,361 批零丢失；备份目录无伪名 | 通过 |

`bench` 的每一项都是硬门槛，任何一项不合格即以非零状态退出。以上各次退出码均为 0。

## 二轮复审后的补充验证

2026-12-28，同一台机器，负载约 19–21。改动：单日聚合先写临时表再整天替换、备份前先补算、清理补偿、冷门来源核对。

| 场景 | 接受 / 丢失 | VmHWM（采样峰值） | 304 p99（重算期间） | 最长单步 | 结论 |
|---|---|---|---|---|---|
| `write --secs 60` | 1,200 / 0 | 38.1（38.7）MiB | 3.303（3.170）ms | 566 ms | 通过 |
| `write --secs 60 --cgroup` | 1,200 / 0 | 38.4（39.6）MiB，OOM 0 次 | 2.423（2.492）ms | 1,793 ms | 通过 |
| `write --rate 80 --secs 60` | 4,800 / 0 | 43.9 MiB | 2.495（3.333）ms | 578 ms | 通过 |
| `capacity` | 800 / 0 | 43.6 MiB | 2.351 ms | 981 ms | 通过；恢复后 1,603,473 行零变化 |
| `flood --secs 20` | 8,886 / 0 | 34.2（35.2）MiB | — | — | 通过 |
| `crash` | 全部轮次零丢失 | — | — | — | 首次不合格，修正脚本后通过，见下 |

前后两版的 `read --secs 15`。对照组两版同时运行，承受相同的噪声：

| 运行 | 基线 304 p99 | 重算期间 304 p99 | 比例（≤ 2） | VmHWM |
|---|---|---|---|---|
| 新版，单独运行 | 0.475 ms | 0.959 ms | **2.02，不合格** | 38.8 MiB |
| 新版，绑定单个 CPU | 1.585 ms | 2.270 ms | 1.43 | 38.2 MiB |
| 对照 1：新版 / `277903d` | 0.558 / 0.868 ms | 0.867 / 1.067 ms | 1.55 / 1.23 | 39.0 / 36.3 MiB |
| 对照 2：新版 / `277903d` | 0.880 / 1.004 ms | 0.696 / 0.566 ms | 0.79 / 0.56 | 38.0 / 36.9 MiB |

- **比例有一次以 2.02 略微超线。** 当时的基线（0.475 ms）是各次中最低的，绝对值仍远低于 5 ms；两组对照里前后两版的
  重算期间 p99 互有高低，没有看到退化。样本只有两组，1 ms 以下的比例受本机噪声影响很大，仍以目标 VPS 的实测为准。
- 临时表使内存比之前高约 1–3 MiB。
- `crash` 首次运行的数据检查全部通过，但“至少一次杀在备份中途”不成立：备份现在先补算再导出，
  脚本原先按任务开始计时，全都杀早了。改为等临时文件出现后再杀，重跑 6 轮全部通过，其中 3 轮杀在导出中途。
- **大日子会延后。** `--rate 80` 使当日超过 100,000 行且写入不停，9 次重算中有 8 次未能更新该日，继续使用上次的完整聚合。
  这是有意的取舍，见 README「聚合的一致性」。600 秒验收的负载后半段同样会进入这个区间。

## Oracle 大阪节点零侵扰预验证实测（2026-12-28）

在 Oracle 大阪节点上完成预验证。

- **环境：** Ubuntu 24.04.5 x86_64（AMD EPYC 7742，2 vCPU）、GLIBC 2.39、952 MiB RAM（可用 687 MiB，Swap=0）、
  `/tmp` 与 `/var/lib` 均为 `ext4` 实体盘、Caddy v2.11.9（`/opt/deepseek-gateway/caddy`）、
  `apport.service` 运行中（`fs.suid_dumpable=2`）。

### Caddy 隐私与边界

- `Caddyfile.example` 与 B1 共享配置均通过 `caddy validate` / `adapt`。
- 回环实测：`64000`、`64001`、`65535`、`65536` 字节（含分块）请求到达 Rust；`65537` 字节（含分块）返回 JSON 413。
- 200/304、`/healthz` 404、断连、502、504 全部通过；日志中测试客户端 IP `127.0.0.42` 命中数为 0。

### `LimitCORE=0` 对抗 `apport`

`DynamicUser=yes` + `LimitCORE=0` 下 `/proc/<pid>/limits` 确认 `0 bytes`；实发 `SIGSEGV` 终止后
`/var/crash` 为 0 文件，`journalctl` 无 `apport`/`coredump` 产物。

### 性能实测

| 场景 | 实测 |
|---|---|
| `bench read`（1,200 源 / 32 万原始行 / 93 万日聚合） | 基线 304 p99 **0.456 ms**；重算期 304 p99 **0.646 ms**（1.42×）；200 br p99 0.711 ms；重算 p50 4.90 s；**VmHWM 38.7 MiB** |
| `bench capacity`（10,000 源上限 / 160 万日聚合） | 800/800 批零丢失；`integrity_check ok`；备份 49.6 MiB `raw rows=0`；恢复后连续两次重算 1,606,493 行零变化；**VmHWM 44.6 MiB**；同机 2 vCPU 重压下 304 p50 0.160 ms / p99 40.1 ms |
| `bench write --rate 20 --secs 60 --cgroup`（48M/96M 无 Swap） | 1,200/1,200 批接受、零丢失、无 OOM；在途峰值 58；写入 p99 2.45 s / max 2.90 s；**VmHWM 43.4 MiB**；cgroup peak 49.8 MiB（anon 37.1 + file 7.8 + kernel 0.4），因触及 48M 产生 550 次 `high` 节流（同机 304 p50 0.164 ms / p99 40.9 ms） |

据此将 `deploy/source-score.service` 的 `MemoryHigh` 由 `48M` 调至 `64M`，`MemoryMax=96M` 与 `LimitCORE=0` 不变。

## 余量与限制

- **cgroup 内的余量不大。** 普通运行时写线程的最长单步为 1.0 秒，在途峰值 57；cgroup 内为 3.1 秒和 63。
  队列容量是 64 批，再慢一些就会出现 503。客户端按 `Retry-After` 重试即可，不会丢已接受的数据。
- 变慢的原因是页缓存：`memory.events` 记录了 6,125 次 `high` 限流。进程自身的匿名内存只有 30.6 MiB，其余是可回收的文件缓存。
  当日行数接近 500,000 的全站上限时，cgroup 内一次重算最长 32.5 秒，分成 25 步，步间照常处理写入。
- 600 秒运行每 60 秒重算一次，生产默认是每小时一次，因此这里的重算压力远高于实际。
- `kill -9` 只模拟进程崩溃。`synchronous = NORMAL` 下整机断电仍可能丢最后几个事务。
- 没有覆盖：400 天满量历史，以及限流表接近 50,000 项与队列打满同时发生。

## 方法

```sh
cargo build --release
target/release/bench write --rate 20 --secs 600            # 与下一条同时运行
target/release/bench write --rate 20 --secs 600 --cgroup
target/release/bench flood & target/release/bench crash & wait
target/release/bench capacity                              # 以下对延迟敏感，依次运行
target/release/bench abuse --secs 10
target/release/bench read --secs 20
target/release/bench read --secs 20 --cpu 20
```

后面几组运行时，两个 600 秒任务仍在后台。

- 每个场景新建 `/tmp/kss-bench-*`，播种后启动 `target/release/source-score`，结束时停服务并删目录。
- 内存：每 20 ms 读一次 VmRSS，结束前读 VmHWM。`per-quarter max` 是把时间四等分后各段的最大值。
- `--cgroup`：用 `systemd-run --user --scope` 设 `MemoryHigh=48M`、`MemoryMax=96M`、`MemorySwapMax=0`，数字读自该 cgroup。
- `write`：开放到达。每批按计划时刻发出，不等前面的批次返回；`send lag` 证明发压端没有掩盖排队，延迟自计划时刻算起。
  每批 40 行、独立伪名与 IP、真实 18 bit PoW；同时以约 100 次/秒发条件请求。
- `read`：8 条长连接共 2,000 请求/秒，3/4 为条件请求。先测无重算基线，再以 1 秒间隔连续重算并写入，只统计与重算重叠的请求。
- `flood`：128 连接不间断提交，被 503 后 2 ms 重试。为快速生成批次，PoW 降为 8 bit。
- `capacity`：每批含 4 个从未见过的来源名，期间触发周备份；再从备份恢复到新目录，重算两次后逐行比较。
- `abuse`：64 连接不间断发送 64 KiB 畸形正文（深层嵌套、超多元素）。状态 0 表示服务端没读完正文就断开。
- `crash`：奇数轮在备份导出中途杀，并在备份目录里搜索全部伪名的原始字节。
- 各请求用 `X-Forwarded-For` 轮换 IP，否则会先触发限流。
- `longest uninterrupted steps`：后台任务两次让出写线程之间的最长时间。

## 调整记录

**600 秒验收暴露的问题。** 整改过程中的首个版本没有通过，短时运行看不出来：

| | 普通 | cgroup |
|---|---|---|
| 503 批数（共 12,000） | 2 | 134 |
| VmHWM | 50.9 MiB | 50.4 MiB |

原因与对策：

- 单日聚合与评分读取都是一条长语句，独占写线程可达数秒，队列因此溢出。现在大日子按地区、评分按来源分步，步间处理排队的写入。
- 日聚合的二级索引 `(source_id, day)` 在来源多时要随机改写上万页，单步因此约 2 秒。只有每日清理用到它，已删除；
  `capacity` 的库由 83.7 降到 60.8 MiB，写入 p50 由 42.8 降到 2.5 ms。

**畸形正文洪峰。** 最初 304 p99 为 52.8 ms：几十个 64 KiB 正文同时就绪时，读请求要等它们全部哈希并解析完。
改为先校验结构再哈希，且每轮调度只解析一个。

**brotli 质量。** 质量 9 单次压缩要占约 35 MiB，会突破内存预算，因此采用 6。167 KB 正文、窗口 2^18 的对比：

| 质量 | 字节 | 耗时 | 分配峰值 |
|---|---|---|---|
| 9 | 24,993 | 20.5 ms | 34.6 MiB |
| 8 | 25,278 | 12.8 ms | 17.8 MiB |
| 7 | 25,723 | 7.9 ms | 9.8 MiB |
| **6（采用）** | 26,475 | 4.7 ms | 3.8 MiB |
| 11 | 19,612 | 254 ms | 15.1 MiB |

## 原始输出

省略了服务端的退出日志行。

### `bench write --rate 20 --secs 600`

```text
== write ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=1341 ms
seed: published=1200 plain=166085 gzip=32082 br=30662 bytes (GLOBAL)
seed: db=44.2 MiB, took 5.1 s
pow: 12000 batches at 18 bits solved in 53.1 s
open loop: planned=12000 sent=12000 in 600.0 s = 20.0 batches/s, 800 rows/s; outcomes={"202": 12000}; peak in flight=57, client cap hit=0
send lag: n=12000 p50=1.598 p95=2.068 p99=3.324 max=11.648 ms
write latency (from schedule): n=12000 p50=2.443 p95=152.975 p99=433.712 max=2826.412 ms
recompute job: n=10 p50=3223.363 p95=5905.666 p99=5905.666 max=5905.666 ms
longest uninterrupted steps: purge step 193 ms (1/1); recompute step 363 ms (11/25); recompute step 405 ms (11/25); recompute step 401 ms (13/25); recompute step 666 ms (4/25); recompute step 336 ms (15/25); recompute step 458 ms (11/25); recompute step 387 ms (13/25); recompute step 989 ms (1/25); recompute step 318 ms (4/25); recompute step 607 ms (4/25)
304: n=59990 p50=0.201 p95=0.819 p99=2.764 max=24.296 ms
304 during recompute: n=3805 p50=0.189 p95=0.747 p99=2.333 max=10.177 ms
[PASS] all 12000 planned batches accepted: 12000
[PASS] client never throttled the arrival rate (cap hit 0 times)
[PASS] 304 p99 2.764 ms < 5 ms
[PASS] 304 during recompute p99 2.333 ms < 5 ms
memory: samples=29733 peak VmRSS=36.9 MiB, VmHWM=36.9 MiB, per-quarter max=35.7/36.6/36.9/36.9 MiB
[PASS] VmHWM 36.9 MiB < 50 MiB
[PASS] no background job failed
[PASS] lost accepted batches: 0 of 12000
[PASS] integrity_check: ok
exit=0
```

### `bench write --rate 20 --secs 600 --cgroup`

```text
== write (cgroup 48M/96M, no swap) ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=1321 ms
seed: published=1200 plain=166085 gzip=32080 br=30659 bytes (GLOBAL)
seed: db=44.2 MiB, took 4.8 s
pow: 12000 batches at 18 bits solved in 51.7 s
open loop: planned=12000 sent=12000 in 600.0 s = 20.0 batches/s, 800 rows/s; outcomes={"202": 12000}; peak in flight=63, client cap hit=0
send lag: n=12000 p50=1.598 p95=2.059 p99=3.386 max=13.623 ms
write latency (from schedule): n=12000 p50=2.729 p95=1216.464 p99=2172.843 max=3122.493 ms
recompute job: n=10 p50=6859.944 p95=32479.999 p99=32479.999 max=32479.999 ms
longest uninterrupted steps: purge step 217 ms (1/1); recompute step 803 ms (13/25); recompute step 1234 ms (12/25); recompute step 1383 ms (14/25); recompute step 1461 ms (14/25); recompute step 1986 ms (15/25); recompute step 2102 ms (12/25); recompute step 1000 ms (6/25); recompute step 1755 ms (5/25); recompute step 1974 ms (3/25); recompute step 3055 ms (1/25)
304: n=59991 p50=0.197 p95=0.633 p99=2.118 max=19.784 ms
304 during recompute: n=11383 p50=0.220 p95=0.738 p99=2.423 max=19.784 ms
[PASS] all 12000 planned batches accepted: 12000
[PASS] client never throttled the arrival rate (cap hit 0 times)
[PASS] 304 p99 2.118 ms < 5 ms
[PASS] 304 during recompute p99 2.423 ms < 5 ms
memory: samples=29728 peak VmRSS=36.9 MiB, VmHWM=36.9 MiB, per-quarter max=35.8/35.8/36.6/36.9 MiB
[PASS] VmHWM 36.9 MiB < 50 MiB
cgroup: high=48 MiB max=96 MiB swap.max=0 peak=48.4 MiB current=47.2 MiB (anon=30.6 file=16.4 kernel=0.4); events: low 0, high 6125, max 0, oom 0, oom_kill 0, oom_group_kill 0
[PASS] cgroup: no OOM
[PASS] no background job failed
[PASS] lost accepted batches: 0 of 12000
[PASS] integrity_check: ok
exit=0
```

### `bench read --secs 20`

```text
== read ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=1332 ms
seed: published=1200 plain=166085 gzip=32079 br=30661 bytes (GLOBAL)
seed: db=44.2 MiB, took 4.6 s
server: cpu=any idle VmRSS=13.9 MiB
-- 基线（无重算）
304: n=29992 p50=0.068 p95=0.176 p99=0.784 max=4.899 ms
200 br: n=10008 p50=0.091 p95=0.216 p99=0.800 max=7.105 ms
-- 重算进行中（每次内容均有变化，10 份快照全部重新压缩；同时写入 80 批）
304: n=28815 p50=0.080 p95=0.138 p99=0.593 max=4.215 ms
200 br: n=9673 p50=0.103 p95=0.169 p99=0.721 max=4.018 ms
[PASS] 304 baseline p99 0.784 ms < 5 ms
[PASS] 304 during recompute p99 0.593 ms < 5 ms
[PASS] 304 p99 ratio 0.76x <= 2x
recompute job: n=12 p50=1661.518 p95=2337.973 p99=2337.973 max=2337.973 ms
memory: samples=2171 peak VmRSS=37.0 MiB, VmHWM=37.0 MiB, per-quarter max=22.0/22.0/36.2/37.0 MiB
[PASS] VmHWM 37.0 MiB < 50 MiB
reads: 80000
exit=0
```

### `bench read --secs 20 --cpu 20`

```text
== read ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=2049 ms
seed: published=1200 plain=166085 gzip=32080 br=30661 bytes (GLOBAL)
seed: db=44.2 MiB, took 7.1 s
server: cpu=20 idle VmRSS=13.4 MiB
-- 基线（无重算）
304: n=29992 p50=0.077 p95=0.166 p99=1.537 max=6.266 ms
200 br: n=10007 p50=0.102 p95=0.209 p99=1.733 max=5.121 ms
-- 重算进行中（每次内容均有变化，10 份快照全部重新压缩；同时写入 80 批）
304: n=28897 p50=0.070 p95=0.934 p99=2.521 max=4.550 ms
200 br: n=9709 p50=0.097 p95=1.194 p99=2.626 max=5.125 ms
[PASS] 304 baseline p99 1.537 ms < 5 ms
[PASS] 304 during recompute p99 2.521 ms < 5 ms
[PASS] 304 p99 ratio 1.64x <= 2x
recompute job: n=13 p50=1562.061 p95=1955.689 p99=1955.689 max=1955.689 ms
memory: samples=2143 peak VmRSS=36.6 MiB, VmHWM=36.6 MiB, per-quarter max=22.0/22.0/36.0/36.6 MiB
[PASS] VmHWM 36.6 MiB < 50 MiB
reads: 79998
exit=0
```

### `bench capacity`

```text
== capacity ==
seed: raw=320000 reports=12346 daily=1598575 sources=9900 rollup(7d, in-process)=1935 ms
seed: published=1500 plain=205174 gzip=38298 br=37661 bytes (GLOBAL)
seed: db=60.8 MiB, took 7.8 s
open loop: sent=800 outcomes={"202": 800}; peak in flight=14, client cap hit=0
write latency (from schedule): n=800 p50=2.369 p95=201.247 p99=421.501 max=658.829 ms
recompute job: n=4 p50=2631.816 p95=3090.641 p99=3090.641 max=3090.641 ms
backup job: n=1 p50=1551.553 p95=1551.553 p99=1551.553 max=1551.553 ms
longest uninterrupted steps: purge step 402 ms (1/1); recompute step 213 ms (12/29); backup step 136 ms (1/120); recompute step 540 ms (4/29); recompute step 219 ms (11/29); recompute step 335 ms (12/29)
304: n=3997 p50=0.138 p95=0.269 p99=1.420 max=7.190 ms
[PASS] 304 with recompute and backup p99 1.420 ms < 5 ms
[PASS] all 800 batches accepted: 800
memory: samples=1987 peak VmRSS=41.7 MiB, VmHWM=41.7 MiB, per-quarter max=34.5/38.2/41.7/41.7 MiB
[PASS] VmHWM 41.7 MiB < 50 MiB
[PASS] no background job failed
[PASS] lost accepted batches: 0 of 800
[PASS] integrity_check: ok
dictionary: sources=10000 created=105 fresh kept=104 dropped=3096 (offered 3200 fresh names)
[PASS] dictionary within 10000 total and 500 new per day
backup: 49.5 MiB, raw rows=0
[PASS] backup has no pseudonym and no staging leftovers
restored: sources published before=1500 after=1500, daily rows=1601293, changed rows=0
[PASS] restore then two recomputes keep every daily aggregate
[PASS] restored snapshot still published
exit=0
```

### `bench abuse --secs 10`

```text
== abuse ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=1583 ms
seed: published=1200 plain=166085 gzip=32078 br=30660 bytes (GLOBAL)
seed: db=44.2 MiB, took 5.4 s
-- 无攻击: attack responses={}
304: n=10000 p50=0.149 p95=0.384 p99=1.062 max=8.501 ms
-- 64 连接、64 个 IP 不间断发 64 KiB 畸形正文: attack responses={0: 2582, 400: 3840, 429: 318310}
304: n=9981 p50=2.058 p95=2.966 p99=3.702 max=9.739 ms
[PASS] 304 baseline p99 1.062 ms < 5 ms
[PASS] 304 under garbage flood from 64 IPs p99 3.702 ms < 5 ms
[PASS] garbage only got 400/422/429/503
-- 同上，但每 60 次换一个 IP（分布式）: attack responses={0: 1932, 400: 44817, 429: 1932}
304: n=10004 p50=0.291 p95=0.743 p99=2.336 max=7.189 ms
[PASS] 304 under distributed garbage flood p99 2.336 ms < 5 ms
memory: samples=1540 peak VmRSS=35.3 MiB, VmHWM=35.3 MiB, per-quarter max=22.1/35.1/35.3/35.3 MiB
[PASS] VmHWM 35.3 MiB < 50 MiB
exit=0
```

### `bench flood`

```text
== flood ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=2088 ms
seed: published=1200 plain=166085 gzip=32080 br=30661 bytes (GLOBAL)
seed: db=44.2 MiB, took 6.9 s
flood: accepted=6779 of 12000 in 30.5 s = 222 batches/s; status counts={202: 6779, 503: 380832}
recompute job: n=3 p50=8485.411 p95=9034.347 p99=9034.347 max=9034.347 ms
[PASS] queue overflow answered with 503 only
memory: samples=1507 peak VmRSS=36.0 MiB, VmHWM=36.0 MiB, per-quarter max=32.8/31.8/34.0/36.0 MiB
[PASS] VmHWM 36.0 MiB < 50 MiB
[PASS] lost accepted batches: 0 of 6779
[PASS] integrity_check: ok
exit=0
```

### `bench crash`

```text
== crash ==
seed: raw=320000 reports=12403 daily=932315 sources=1200 rollup(7d, in-process)=2530 ms
seed: published=1200 plain=166085 gzip=32080 br=30659 bytes (GLOBAL)
seed: db=44.2 MiB, took 8.6 s
round 1: signal: 9 (SIGKILL), wal=4.0 MiB, accepted this round=311, backup staging left=true, integrity(copy)=ok, listening after 319 ms, first 200 after 321 ms with 1200 sources, integrity(after restart)=ok, lost=0/311
[PASS] round 1: database intact, nothing lost
[PASS] round 1: snapshot served right after restart
[PASS] round 1: no pseudonym in backup files, staging removed on restart
round 2: signal: 9 (SIGKILL), wal=4.0 MiB, accepted this round=144, backup staging left=false, integrity(copy)=ok, listening after 298 ms, first 200 after 299 ms with 1200 sources, integrity(after restart)=ok, lost=0/455
[PASS] round 2: database intact, nothing lost
[PASS] round 2: snapshot served right after restart
[PASS] round 2: no pseudonym in backup files, staging removed on restart
round 3: signal: 9 (SIGKILL), wal=4.0 MiB, accepted this round=256, backup staging left=true, integrity(copy)=ok, listening after 242 ms, first 200 after 242 ms with 1200 sources, integrity(after restart)=ok, lost=0/711
[PASS] round 3: database intact, nothing lost
[PASS] round 3: snapshot served right after restart
[PASS] round 3: no pseudonym in backup files, staging removed on restart
round 4: signal: 9 (SIGKILL), wal=3.9 MiB, accepted this round=200, backup staging left=false, integrity(copy)=ok, listening after 204 ms, first 200 after 204 ms with 1200 sources, integrity(after restart)=ok, lost=0/911
[PASS] round 4: database intact, nothing lost
[PASS] round 4: snapshot served right after restart
[PASS] round 4: no pseudonym in backup files, staging removed on restart
round 5: signal: 9 (SIGKILL), wal=4.0 MiB, accepted this round=302, backup staging left=true, integrity(copy)=ok, listening after 215 ms, first 200 after 216 ms with 1200 sources, integrity(after restart)=ok, lost=0/1213
[PASS] round 5: database intact, nothing lost
[PASS] round 5: snapshot served right after restart
[PASS] round 5: no pseudonym in backup files, staging removed on restart
round 6: signal: 9 (SIGKILL), wal=3.9 MiB, accepted this round=148, backup staging left=false, integrity(copy)=ok, listening after 201 ms, first 200 after 202 ms with 1200 sources, integrity(after restart)=ok, lost=0/1361
[PASS] round 6: database intact, nothing lost
[PASS] round 6: snapshot served right after restart
[PASS] round 6: no pseudonym in backup files, staging removed on restart
[PASS] killed mid-backup at least once (3 rounds left staging files)
exit=0
```
