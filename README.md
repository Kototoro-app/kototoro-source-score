# source-score

Kototoro 来源质量评分服务（路线 A，M1）。单进程 Rust，一个线程独占 SQLite；读请求只读内存快照。

## 运行

```sh
cargo build --release
target/release/source-score --db /path/score.db
```

| 参数 | 默认 | 说明 |
|---|---|---|
| `--db` | 必填 | 不存在时自动建库 |
| `--listen` | `127.0.0.1:8787` | 只接受回环地址，因为服务信任 `X-Forwarded-For` |
| `--backup-dir` | 库同级 `backups/` | 每周去敏备份，保留 4 份 |
| `--pow-bits` | `18` | 0–22，0 为关闭 |
| `--recompute-delay-secs` | `30` | 启动后首次重算 |
| `--recompute-interval-secs` | `3600` | 重算间隔 |
| `--max-sources` | `10000` | 来源字典总量上限，最大 100000 |
| `--max-new-sources-per-day` | `500` | 每个 UTC 日最多接纳的新来源 |

不要把数据库或备份交给别的进程长期打开：读事务会挡住 WAL 截断，过期伪名就抹不干净。

## 接口

| 路径 | 说明 |
|---|---|
| `GET /v1/sources/scores?region=CN` | 快照；弱 ETag、304、br/gzip 预压缩；三种表示都被 `q=0` 拒绝时为 406 |
| `POST /v1/sources/probes` | 上传一天的统计；`probes: []` 为撤回。需要 `X-Kss-Pow` |
| `GET /v1/meta` | PoW 难度、日期范围、限额 |
| `GET /healthz` | 存活检查，不对外转发。`degraded` 时 `issues` 列出待处理问题；关闭中为 503 |

上传答复的 `dropped` 里可能多出两项，为 0 时省略：

- `budget`：新来源超出每日预算或字典上限。已有来源的写入与撤回不受影响。
- `frozen`：该日聚合已冻结，见下文“备份与恢复”。

## 隐私

- IP 只以每日随机盐哈希的形式留在内存，不写库、不写日志。UTC 换日时由定时器主动换盐清表。
- 原始伪名行最多保留 7 个完整日，在 UTC 00:20 清理，因此跨日后的前 20 分钟内仍可能有第 8 天的行。
- 删除时清零页内容，并截断 WAL。逻辑删除与物理截断分别记在 `job_state` 的 `purge_logical` 和 `purge_physical`；
  任一步失败都按 5 秒至 5 分钟退避重试，期间日志有 `ALERT purge`，`/healthz` 为 `degraded`，
  `issues` 为 `purge_logical_pending`（行没删掉）或 `purge_physical_pending`（WAL 没截断）。重启后状态仍在。
- 撤回立即删除原始行，日聚合在下次重算时扣除。备份前会先补算；补算不了的日子整天不进备份，日志有 `ALERT backup`。
- 备份按表白名单导出到全新的库，从不读取 `probe_raw` 与 `report_day`，备份目录里任何时刻都没有伪名。
- 空库返回空 `sources`，没有任何种子数据。
- **尚未验证：** 本机没有 Caddy。真实 Caddy 的错误日志、413/502 路径与宿主机 core dump 的隐私扫描，
  须在部署前于 VPS 完成，步骤见 `deploy/Caddyfile.example` 末尾。

## 容量上界

- 来源字典最多 `--max-sources` 条。首见超过 14 天仍从未达到公开门槛的来源会连同数据删除；
  按默认值，达不到门槛的假来源最多约 7,000 至 8,000 条，占不满字典。
- 能凑够公开门槛的假来源（例如同一出口伪造多个设备）不在此列，它们仍可能占满字典，直到 400 天后过期。
  PoW 和限流只提高批量成本，不能证明真实设备。
- 评分先验数组随来源数增长，默认不超过 1 MiB。
- 并发：256 条连接、128 个在途上传、64 个在读正文、64 批排队；每网段每分钟 60 次上传尝试。

## 聚合的一致性

- 一天的聚合整天替换。超过 25,000 行的日子按地区分步计算，步间处理写入；期间该日有任何变更，已算的部分就作废重来。
- 不超过 100,000 行的日子，第三次会一口气算完。更大的日子若一直有写入，则保留上次的完整聚合，等下次重算。
  补报只收最近 3 天，该日不再收补报后写入会停下来，通常那时就能算完；在此之前，该日的新数据与撤回都不会体现在评分里。

## 备份与恢复

恢复：停服务，用备份文件替换数据库（同时删掉旧的 `-wal`、`-shm`），再启动。

备份里没有原始行，所以备份日之前的聚合全部冻结（`job_state.raw_complete_from`）：

- 重算不会改动它们，已有历史与快照完整保留。
- 这些日期的补报会得到 202，但计入 `dropped.frozen`，不保存、不并入。
- 这些日期的撤回也得到 202，但旧贡献已无法识别，扣不掉。
- 备份日起的数据照常上传与聚合。

## 开发

```sh
cargo test
target/release/bench read|write|flood|crash|capacity|abuse [--cpu N] [--secs N] [--rate N] [--cgroup]
target/release/bench write --rate 20 --secs 600   # M1 写入验收：12,000 批
```

`bench` 只写自己新建的 `/tmp/kss-bench-*`，结束即删除。任何丢批、完整性失败或指标超标都会以非零状态退出。
`--cgroup` 用 `systemd-run --user` 把服务放进 48M/96M、无 Swap 的 cgroup；生产 unit 已按 Oracle 大阪实测把
`MemoryHigh` 调至 64M（`MemoryMax=96M` 不变）。结果见 [docs/m1-benchmark.md](docs/m1-benchmark.md)。
部署示例在 `deploy/`；目标机内存小，请在别处编译后上传二进制。
