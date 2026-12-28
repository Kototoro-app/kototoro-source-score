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

## 接口

| 路径 | 说明 |
|---|---|
| `GET /v1/sources/scores?region=CN` | 快照；弱 ETag、304、br/gzip 预压缩 |
| `POST /v1/sources/probes` | 上传一天的统计；`probes: []` 为撤回。需要 `X-Kss-Pow` |
| `GET /v1/meta` | PoW 难度、日期范围、限额 |
| `GET /healthz` | 存活检查，不对外转发 |

## 隐私

- IP 只以每日随机盐哈希的形式留在内存，不写库、不写日志。
- 原始伪名行最多保留 7 个完整日，删除时清零页内容并截断 WAL。
- 备份发布前清空 `probe_raw` 与 `report_day` 并重写文件。
- 空库返回空 `sources`，没有任何种子数据。

## 开发

```sh
cargo test
target/release/bench read|write|flood|crash [--cpu N] [--secs N]
```

`bench` 只写自己新建的 `/tmp/kss-bench-*`，结束即删除。结果见 [docs/m1-benchmark.md](docs/m1-benchmark.md)。
部署示例在 `deploy/`；目标机内存小，请在别处编译后上传二进制。
