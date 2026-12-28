# M1 压测记录

- 日期：2026-12-28。rustc 1.101.0，release（thin LTO），x86_64 glibc。
- 机器：Intel Xeon (Icelake) 34 vCPU，与其他任务共用，压测时负载约 24–26。延迟尾部含这部分噪声。
- 数据：1,200 来源，320,000 条原始行（7 天、12,403 个设备日），932,954 条日聚合（30 天），库 56.5 MiB。
- 所有数字来自本机，**不是目标 VPS 的成绩**。

## 结果

| 验收项 | 标准 | 实测 | 结论 |
|---|---|---|---|
| 内存，重算 + 读 | < 50 MiB | 37.6 MiB | 通过 |
| 内存，写入 / 打满队列 | < 50 MiB | 39.7 / 42.3 MiB | 通过 |
| 304 p99，平时 | < 5 ms | 1.157 ms | 通过 |
| 304 p99，重算期间 | < 5 ms 且 ≤ 2 倍 | 1.912 ms，1.65 倍 | 通过 |
| 同上，服务绑定单个 CPU | 同上 | 2.237 → 2.388 ms，1.07 倍 | 通过 |
| 持续写入 | ≥ 20 批/秒，≥ 60 秒 | 30.0 批/秒 × 60 秒，1,800/1,800 接受 | 通过 |
| 队列打满 | 503，内存不增长，不丢已接受批次 | 276,846 次 503；后三个四分段均为 42.3 MiB；4,315 批零丢失 | 通过 |
| `kill -9` × 5 | `integrity_check` ok，快照立即可用 | 全部 ok；启动到首个 200 为 215–276 ms，1,200 来源；774 批零丢失 | 通过 |

重算耗时（聚合 3 天 + 读 30 天评分 + 10 份快照重新压缩）：p50 约 2.7 秒，三项压测并行时最长 4.4 秒。
重算期间写入排队，因此写延迟 p50 为 1.75 ms，而 p99 为 3.8 秒。

## 方法

```sh
cargo build --release
target/release/bench read --secs 20            # 单独运行
target/release/bench write & target/release/bench flood & target/release/bench crash & wait
target/release/bench read --secs 20 --cpu 20   # 服务绑定单个 CPU，单独运行
```

- 每个场景新建 `/tmp/kss-bench-*`，播种后启动 `target/release/source-score`，结束时停服务并删目录。
- 内存：每 20 ms 读一次 `/proc/<pid>/status` 的 VmRSS，结束前读 VmHWM。`per-quarter max` 是把时间四等分后各段的最大值。
- `read`：8 条长连接共 2,000 请求/秒，3/4 为条件请求。先测无重算基线，再以 1 秒间隔连续重算，同时写入让每次内容都变化。“重算期间”只统计与某次重算时间重叠的请求。
- `write`：30 批/秒，每批 40 行、独立伪名与 IP、真实 18 bit PoW；延迟自计划发送时刻算起。
- `flood`：128 连接不间断提交，被 503 后 2 ms 重试同一批。为快速生成批次，PoW 降为 8 bit。
- `crash`：写入与重算中 `kill -9`，先在副本上查完整性，再重启查快照、完整性，并核对历轮全部 202 批次的行数。
- `kill -9` 只模拟进程崩溃。`synchronous = NORMAL` 下整机断电仍可能丢最后几个事务。
- 各请求用 `X-Forwarded-For` 轮换 IP，否则会先触发限流。

## 调整记录

首轮 `read` 的峰值为 56.1 MiB，未达标。原因是 brotli 质量 9 单次压缩要占约 35 MiB。167 KB 正文、窗口 2^18 的对比：

| 质量 | 字节 | 耗时 | 分配峰值 |
|---|---|---|---|
| 9 | 24,993 | 20.5 ms | 34.6 MiB |
| 8 | 25,278 | 12.8 ms | 17.8 MiB |
| 7 | 25,723 | 7.9 ms | 9.8 MiB |
| **6（采用）** | 26,475 | 4.7 ms | 3.8 MiB |
| 11 | 19,612 | 254 ms | 15.1 MiB |

## 原始输出

### `bench read`

```text
== read ==
seed: raw=320000 reports=12403 daily=932954 sources=1200 rollup(7d, in-process)=1633 ms
seed: published=1200 plain=166120 gzip=32075 br=30607 bytes (GLOBAL)
seed: db=56.5 MiB, took 12.3 s
server: cpu=any idle VmRSS=13.5 MiB
-- 基线（无重算）
304: n=29992 p50=0.070 p95=0.217 p99=1.157 max=10.712 ms
200 br: n=10007 p50=0.092 p95=0.207 p99=1.066 max=11.407 ms
-- 重算进行中（每次内容均有变化，10 份快照全部重新压缩；同时写入 8 批）
304: n=29970 p50=0.066 p95=0.534 p99=1.912 max=5.797 ms
200 br: n=10020 p50=0.089 p95=0.575 p99=1.872 max=6.054 ms
304 p99 ratio: 1.65x
recompute job: n=9 p50=2737.790 p95=3317.818 p99=3317.818 max=3317.818 ms
memory: samples=2354 peak VmRSS=37.6 MiB, VmHWM=37.6 MiB, per-quarter max=21.9/31.4/35.9/37.6 MiB
reads: 79999
```

### `bench read --cpu 20`

```text
== read ==
seed: raw=320000 reports=12403 daily=932954 sources=1200 rollup(7d, in-process)=1475 ms
seed: published=1200 plain=166120 gzip=32078 br=30606 bytes (GLOBAL)
seed: db=56.5 MiB, took 13.7 s
server: cpu=20 idle VmRSS=13.4 MiB
-- 基线（无重算）
304: n=29992 p50=0.069 p95=0.510 p99=2.237 max=12.500 ms
200 br: n=10007 p50=0.093 p95=0.657 p99=2.412 max=4.941 ms
-- 重算进行中（每次内容均有变化，10 份快照全部重新压缩；同时写入 8 批）
304: n=29957 p50=0.065 p95=0.599 p99=2.388 max=4.291 ms
200 br: n=10041 p50=0.090 p95=0.941 p99=2.611 max=6.018 ms
304 p99 ratio: 1.07x
recompute job: n=9 p50=2638.378 p95=3454.988 p99=3454.988 max=3454.988 ms
memory: samples=2333 peak VmRSS=37.3 MiB, VmHWM=37.3 MiB, per-quarter max=21.9/31.3/35.8/37.3 MiB
reads: 79998
```

### `bench write`

```text
== write ==
seed: raw=320000 reports=12403 daily=932954 sources=1200 rollup(7d, in-process)=1368 ms
seed: published=1200 plain=166120 gzip=32080 br=30606 bytes (GLOBAL)
seed: db=56.5 MiB, took 15.5 s
pow: 1800 batches at 18 bits solved in 14.8 s
sustained: sent=1800 accepted=1800 in 60.0 s = 30.0 batches/s, 1201 rows/s
write latency: n=1800 p50=1.750 p95=2926.115 p99=3762.688 max=4359.400 ms
recompute job: n=6 p50=3224.099 p95=4391.418 p99=4391.418 max=4391.418 ms
memory: samples=2965 peak VmRSS=39.7 MiB, VmHWM=39.7 MiB, per-quarter max=31.3/38.3/38.3/39.7 MiB
lost accepted batches: 0; integrity_check: ok
```

### `bench flood`

```text
== flood ==
seed: raw=320000 reports=12403 daily=932954 sources=1200 rollup(7d, in-process)=1436 ms
seed: published=1200 plain=166120 gzip=32076 br=30607 bytes (GLOBAL)
seed: db=56.5 MiB, took 14.0 s
flood: accepted=4315 of 12000 in 31.5 s = 137 batches/s; status counts={503: 276846, 202: 4315}
recompute job: n=6 p50=3375.635 p95=4411.484 p99=4411.484 max=4411.484 ms
memory: samples=1561 peak VmRSS=42.3 MiB, VmHWM=42.3 MiB, per-quarter max=33.4/42.3/42.3/42.3 MiB
lost accepted batches: 0; integrity_check: ok
```

### `bench crash`

```text
== crash ==
seed: raw=320000 reports=12403 daily=932954 sources=1200 rollup(7d, in-process)=1596 ms
seed: published=1200 plain=166120 gzip=32076 br=30607 bytes (GLOBAL)
seed: db=56.5 MiB, took 15.5 s
round 1: signal: 9 (SIGKILL), wal=10.9 MiB, accepted this round=153, integrity(copy)=ok, listening after 268 ms, first 200 after 268 ms with 1200 sources, integrity(after restart)=ok, lost=0/153
round 2: signal: 9 (SIGKILL), wal=10.8 MiB, accepted this round=156, integrity(copy)=ok, listening after 248 ms, first 200 after 249 ms with 1200 sources, integrity(after restart)=ok, lost=0/309
round 3: signal: 9 (SIGKILL), wal=10.5 MiB, accepted this round=154, integrity(copy)=ok, listening after 215 ms, first 200 after 215 ms with 1200 sources, integrity(after restart)=ok, lost=0/463
round 4: signal: 9 (SIGKILL), wal=10.5 MiB, accepted this round=148, integrity(copy)=ok, listening after 276 ms, first 200 after 276 ms with 1200 sources, integrity(after restart)=ok, lost=0/611
round 5: signal: 9 (SIGKILL), wal=10.5 MiB, accepted this round=163, integrity(copy)=ok, listening after 230 ms, first 200 after 233 ms with 1200 sources, integrity(after restart)=ok, lost=0/774
```
