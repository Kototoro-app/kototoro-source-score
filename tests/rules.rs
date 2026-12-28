//! 纯函数规则：协议校验、PoW、限流、评分公式。
use serde_json::{json, Value};
use source_score::client;
use source_score::limit::Limiter;
use source_score::model::*;
use source_score::pow;
use source_score::score::*;
use std::net::IpAddr;

const TODAY: i64 = 20_815; // 2026-12-28
const RID: &str = "5efd4d807409546f360b6be5223ee5cb";
const VECTOR: &str = r#"{"v":1,"day":"2026-12-27","rid":"5efd4d807409546f360b6be5223ee5cb","region":"APAC","probes":[]}"#;

fn parse(v: &Value) -> Result<Batch, Reject> {
    let body = v.to_string();
    parse_batch(body.as_bytes(), pow::sha256(body.as_bytes()), TODAY)
}
fn row() -> Value {
    json!({"source":"MANGADEX","medium":"manga","op":"details","ok":14,"fail":1,"empty":0,"challenge":0,"p50_ms":900,"p90_ms":2400})
}
fn batch(rows: Vec<Value>) -> Value {
    json!({"v":1,"day":"2026-12-27","rid":RID,"region":"APAC","probes":rows})
}
fn with(key: &str, v: Value) -> Value {
    let mut r = row();
    r[key] = v;
    batch(vec![r])
}
fn top(key: &str, v: Value) -> Value {
    let mut b = batch(vec![row()]);
    b[key] = v;
    b
}
fn first(v: Value) -> Row {
    parse(&v).unwrap().rows.remove(0)
}

#[test]
fn whitelist() {
    let long = |p: &str, n: usize| format!("{p}{}", "1".repeat(n));
    for s in ["MANGADEX", "ab", "MIHON_2499283573021220255", "MIHON_-5", "ANIYOMI_6967", "IREADER_42",
              "TSUNDOKU_1001", "CLOUDSTREAM_com.example_Foo", "TESTING", "MIHON", &"a".repeat(64),
              &long("CLOUDSTREAM_", 80), &long("MIHON_", 19)] {
        assert!(source_allowed(s), "{s}");
    }
    for s in ["", "a", "UNKNOWN", "TEST", "JSON_x", "JSON_123", "LOCAL", "LOCAL_NOVEL", "TRACKING_MAL",
              "content:com.x/y", "MIHON_", "MIHON_abc", "MIHON_-", "MIHON_1-2", "ANIYOMI_x", "IREADER_ 1",
              "TSUNDOKU_", "CLOUDSTREAM_", "CLOUDSTREAM_a b", "CLOUDSTREAM_中文", "漫画源", "a.b", "a-b",
              "MANGADEX ", &"a".repeat(65), &long("CLOUDSTREAM_", 81), &long("MIHON_", 20)] {
        assert!(!source_allowed(s), "{s}");
    }
}

#[test]
fn dates() {
    assert_eq!(parse_day("2026-12-27"), Some(20_814));
    assert_eq!(format_day(20_814), "2026-12-27");
    assert_eq!(parse_day("1970-01-01"), Some(0));
    assert_eq!(parse_day("2024-02-29"), Some(19_782));
    for s in ["2026-02-29", "2026-13-01", "2026-00-10", "2026-1-01", "2026/12/27", "", "+026-12-27", "2026-12-271"] {
        assert_eq!(parse_day(s), None, "{s}");
    }
    for d in 0..40_000 {
        assert_eq!(parse_day(&format_day(d)), Some(d));
    }
}

#[test]
fn batch_level_rejections() {
    assert_eq!(parse(&json!([])), Err(Reject::BadJson));
    assert_eq!(parse_batch(b"{", [0; 32], TODAY), Err(Reject::BadJson));
    for v in [json!(2), json!("1"), Value::Null] {
        assert_eq!(parse(&top("v", v)), Err(Reject::UnsupportedVersion));
    }
    for r in [json!(RID.to_uppercase()), json!(&RID[1..]), json!(format!("{RID}0")), json!("g".repeat(32)), json!(1)] {
        assert_eq!(parse(&top("rid", r)), Err(Reject::BadRid));
    }
    for d in ["2026-12-28", "2026-12-24", "2026-12-29", "2026-12-32", "x"] {
        assert_eq!(parse(&top("day", json!(d))), Err(Reject::DayOutOfRange), "{d}");
    }
    for d in ["2026-12-25", "2026-12-26", "2026-12-27"] {
        assert!(parse(&top("day", json!(d))).is_ok(), "{d}");
    }
    let mut missing = batch(vec![]);
    missing.as_object_mut().unwrap().remove("probes");
    assert_eq!(parse(&missing), Err(Reject::BadJson), "缺字段不能当成撤回");
}

#[test]
fn withdraw_window_is_seven_days() {
    let on = |d: &str| {
        let mut b = batch(vec![]);
        b["day"] = json!(d);
        parse(&b)
    };
    assert!(on("2026-12-21").unwrap().withdraw);
    assert!(on("2026-12-27").unwrap().withdraw);
    assert_eq!(on("2026-12-20"), Err(Reject::DayOutOfRange));
    assert_eq!(on("2026-12-28"), Err(Reject::DayOutOfRange));
    // 行全被丢弃不等于撤回
    assert!(!parse(&with("source", json!("JSON_x"))).unwrap().withdraw);
}

#[test]
fn region_mapping() {
    for (i, r) in REGIONS.iter().enumerate().skip(1) {
        assert_eq!(parse(&top("region", json!(r))).unwrap().region, i as u8);
        assert_eq!(query_region(Some(r)), i);
    }
    for r in [json!("GLOBAL"), json!("MARS"), json!(3), Value::Null] {
        assert_eq!(parse(&top("region", r)).unwrap().region, REGION_OTHER);
    }
    assert_eq!(query_region(None), 0);
    assert_eq!(query_region(Some("cn")), 0);
}

#[test]
fn row_limits() {
    let many = |rows: usize, sources: usize| {
        batch((0..rows).map(|i| {
            let mut r = row();
            r["source"] = json!(format!("SRC_{}", i % sources));
            r["op"] = json!(OPS[i / sources % 4]);
            r
        }).collect())
    };
    assert_eq!(parse(&many(256, 128)).unwrap().rows.len(), 256);
    assert_eq!(parse(&many(257, 100)), Err(Reject::TooManyRows));
    assert_eq!(parse(&many(129, 129)), Err(Reject::TooManyRows));
}

#[test]
fn bad_probe() {
    for (k, v) in [
        ("medium", json!("comic")), ("medium", Value::Null), ("op", json!("pages")), ("source", json!(1)),
        ("ok", json!(-1)), ("ok", json!(1.5)), ("fail", json!("3")), ("empty", Value::Null),
        ("challenge", json!(-9)), ("p50_ms", json!("fast")), ("p90_ms", json!(1.5)), ("adult", json!(1)),
    ] {
        assert_eq!(parse(&with(k, v.clone())), Err(Reject::BadProbe), "{k}={v}");
    }
    assert_eq!(parse(&batch(vec![json!("x")])), Err(Reject::BadProbe));
}

#[test]
fn clamping() {
    let r = first(with("ok", json!(10_000)));
    assert_eq!(r.ok, 500);
    assert_eq!(first(with("fail", json!(u64::MAX))).fail, 500);
    assert_eq!(first(with("challenge", json!(501))).challenge, 500);
    assert_eq!(first(with("empty", json!(99))).empty, 14, "empty 不超过 ok");
    assert_eq!(first(with("p50_ms", json!(1))).p50, Some(50));
    assert_eq!(first(with("p50_ms", json!(-7))).p50, Some(50));
    let slow = first(with("p50_ms", json!(999_999)));
    assert_eq!((slow.p50, slow.p90), (Some(120_000), Some(120_000)));
    assert_eq!(first(with("p90_ms", json!(100))).p90, Some(900), "p90 < p50 取 p50");
    let none = first(with("ok", json!(0)));
    assert_eq!((none.p50, none.p90), (None, None), "ok = 0 时延迟无意义");
    let no50 = first(with("p50_ms", Value::Null));
    assert_eq!((no50.p50, no50.p90), (None, None));
    assert_eq!(first(with("adult", json!(true))).adult, Some(true));
    assert_eq!(first(with("adult", json!(false))).adult, Some(false));
    assert_eq!((first(with("adult", Value::Null)).adult, first(batch(vec![row()])).adult), (None, None));
}

#[test]
fn dropped_rows() {
    let mk = |s: &str, ok: i64| {
        let mut r = row();
        r["source"] = json!(s);
        r["ok"] = json!(ok);
        r["fail"] = json!(0);
        r
    };
    let b = parse(&batch(vec![mk("A1", 5), mk("A1", 9), mk("LOCAL", 1), mk("JSON_q", 1), mk("B1", 0)])).unwrap();
    assert_eq!(b.dropped, Dropped { source: 2, duplicate: 1, zero: 1, ..Default::default() });
    assert_eq!(b.rows.len(), 1);
    assert_eq!(b.rows[0].ok, 5, "保留第一行");
    assert_eq!(b.submitted, 5);
}

#[test]
fn rid_and_pow_vectors() {
    let secret: [u8; 32] = std::array::from_fn(|i| i as u8);
    assert_eq!(client::rid(&secret, "2026-12-27"), RID);
    assert_ne!(client::rid(&secret, "2026-12-26"), RID);
    assert_eq!(client::solve("2026-12-27", RID, VECTOR.as_bytes(), 18), 25_659);
    let h = pow::sha256(VECTOR.as_bytes());
    let ok = |day: &str, rid: &str, h: &[u8; 32], n: &str, bits| pow::verify(day, rid, h, n, bits);
    assert!(ok("2026-12-27", RID, &h, "25659", 18));
    assert!(!ok("2026-12-27", RID, &h, "25658", 18));
    assert!(!ok("2026-12-26", RID, &h, "25659", 18), "绑定日期");
    assert!(!ok("2026-12-27", &RID.replace('5', "6"), &h, "25659", 18), "绑定伪名");
    assert!(!ok("2026-12-27", RID, &pow::sha256(b"other"), "25659", 18), "绑定正文");
    for n in ["", "-1", " 25659", "0x1", "123456789012345678901"] {
        assert!(!ok("2026-12-27", RID, &h, n, 0), "{n}");
    }
}

// ---------- 限流 ----------

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}
fn rid_no(i: u32) -> [u8; 16] {
    let mut r = [7; 16];
    r[12..].copy_from_slice(&i.to_be_bytes()); // 前缀相同，确认不是按前缀去重
    r
}
const T0: i64 = TODAY * 86_400 + 3_600;

#[test]
fn one_ip_gets_32_pseudonyms() {
    let mut l = Limiter::new(T0).unwrap();
    let n = (0..1000).filter(|i| l.write(ip("198.51.100.7"), &rid_no(*i), 1, T0).is_ok()).count();
    assert_eq!(n, 32);
    // 已见过的 rid 仍可写；别的 IP 不受影响
    assert!(l.write(ip("198.51.100.7"), &rid_no(3), 1, T0).is_ok());
    assert!(l.write(ip("198.51.100.8"), &rid_no(999), 1, T0).is_ok());
    // IPv4 映射地址与 IPv4 是同一个桶
    assert_eq!(l.write(ip("::ffff:198.51.100.7"), &rid_no(999), 1, T0), Err(86_400 - 3_600));
    // 换日清零
    assert!(l.write(ip("198.51.100.7"), &rid_no(999), 1, T0 + 86_400).is_ok());
}

#[test]
fn network_and_row_limits() {
    let mut l = Limiter::new(T0).unwrap();
    let n = (0..1000u32).filter(|i| l.write(ip(&format!("198.51.100.{}", i % 250)), &rid_no(*i), 1, T0).is_ok()).count();
    assert_eq!(n, 320, "/24");
    let mut l = Limiter::new(T0).unwrap();
    let n = (0..1000u32).filter(|i| l.write(ip(&format!("2001:db8:1:2::{i:x}")), &rid_no(*i), 1, T0).is_ok()).count();
    assert_eq!(n, 32, "/64");
    let n = (0..1000u32).filter(|i| l.write(ip(&format!("2001:db8:2:{i:x}::1")), &rid_no(*i), 1, T0).is_ok()).count();
    assert_eq!(n, 320, "/48");

    let mut l = Limiter::new(T0).unwrap();
    let n = (0..100).filter(|_| l.write(ip("192.0.2.1"), &rid_no(0), 256, T0).is_ok()).count();
    assert_eq!(n * 256, 4_096);
    assert!(Limiter::new(T0).unwrap().write(ip("192.0.2.1"), &rid_no(0), 0, T0).is_ok(), "空批按 1 行");

    // 全站 50 万行：1,953 批 × 256
    let mut l = Limiter::new(T0).unwrap();
    let n = (0..3000u32).filter(|i| l.write(ip(&format!("10.{}.{}.1", i / 250, i % 250)), &rid_no(*i), 256, T0).is_ok()).count();
    assert_eq!(n, 500_000 / 256);
}

#[test]
fn table_cap_blocks_writes_not_reads() {
    let mut l = Limiter::new(T0).unwrap();
    let addr = |i: u32| ip(&format!("{}.{}.{}.1", 11 + i / 62_500, i / 250 % 250, i % 250));
    let n = (0..60_000).filter(|i| l.write(addr(*i), &rid_no(*i), 1, T0).is_ok()).count();
    assert_eq!(n, 50_000);
    assert!((0..60_000).all(|i| l.read(addr(i), T0).is_ok()));
}

#[test]
fn read_limit() {
    let mut l = Limiter::new(T0).unwrap();
    assert_eq!((0..100).filter(|_| l.read(ip("192.0.2.1"), T0 + 10).is_ok()).count(), 60);
    assert_eq!(l.read(ip("192.0.2.1"), T0 + 10), Err(50));
    assert!(l.read(ip("192.0.2.1"), T0 + 60).is_ok());
}

// ---------- 评分 ----------

fn close(a: f64, b: f64) {
    assert!((a - b).abs() <= 0.001, "{a} != {b}");
}

/// 设计稿 3.4 样例表，prior = 0.72
#[test]
fn design_sample_table() {
    let table: [(&str, [f64; 4], Option<i64>, f64, f64); 6] = [
        ("健康", [96., 4., 0., 0.], Some(1200), 0.905, 0.874),
        ("新来源", [5., 0., 0., 0.], Some(900), 0.648, 0.706),
        ("半坏", [50., 50., 0., 0.], Some(2000), 0.475, 0.516),
        ("常遇验证", [20., 2., 0., 18.], Some(1500), 0.547, 0.605),
        ("大量空结果", [100., 0., 80., 0.], Some(1000), 0.654, 0.665),
        ("全挂", [0., 40., 0., 0.], None, 0.000, 0.240),
    ];
    for (name, [ok, fail, empty, challenge], p50, raw, shrunk) in table {
        let mut acc = [OpAcc::default(); 4];
        acc[1].add(&DailyRow { ok, fail, empty, challenge, p50, ..Default::default() }, 1.0);
        let s = summarize(&acc, 0.0, 1);
        println!("{name}: raw {:.4} shrunk {:.4}", s.raw, shrink(s.n, s.raw, 0.72));
        close(s.raw, raw);
        close(shrink(s.n, s.raw, 0.72), shrunk);
    }
    let none = summarize(&[OpAcc::default(); 4], 0.0, 1);
    assert_eq!(none.ops, [None; 4]);
    close(shrink(none.n, none.raw, 0.72), 0.720);
}

#[test]
fn latency_ranges_decay_and_weights() {
    let a = |p50| {
        let mut a = OpAcc::default();
        a.add(&DailyRow { ok: 1e9, p50: Some(p50), ..Default::default() }, 1.0);
        a
    };
    close(op_score(&a(800), 1, 3).unwrap(), 1.0);
    close(op_score(&a(3300), 1, 3).unwrap(), 0.9);
    close(op_score(&a(5800), 1, 3).unwrap(), 0.8);
    close(op_score(&a(20000), 1, 3).unwrap(), 0.8);
    close(op_score(&a(2000), 3, 3).unwrap(), 1.0); // 视频 content
    close(op_score(&a(7000), 3, 3).unwrap(), 0.9);
    close(op_score(&a(3300), 3, 1).unwrap(), 0.9); // 视频 details 用普通区间
    close(decay(7), 0.5);
    close(decay(14), 0.25);
    assert_eq!(wilson_lower(0.0, 0.0), 0.0);
}

fn day(day: i64, region: u8, op: u8, reporters: i64, ok: f64, fail: f64) -> DailyRow {
    DailyRow { day, region, op, reporters, ok, fail, ..Default::default() }
}

#[test]
fn publication_gate() {
    // op = 0 行的 devices 才是门槛依据
    let seen = |d: i64, region: u8, devices: i64| DailyRow { devices, ..day(d, region, 0, 0, 0., 0.) };
    assert!(!passes_gate(&[]));
    assert!(!passes_gate(&[seen(1, 1, 2)]), "只有 2 个设备日");
    assert!(!passes_gate(&[seen(1, 1, 1), seen(2, 1, 1), seen(3, 1, 1)]), "单日从未到 2");
    assert!(passes_gate(&[seen(1, 1, 2), seen(2, 1, 1)]));
    assert!(passes_gate(&[seen(1, 1, 1), seen(1, 2, 2)]), "跨区相加");
    assert!(!passes_gate(&[day(1, 1, 0, 9, 0., 0.), day(1, 1, 2, 9, 1., 0.)]), "不看 reporters");
}

#[test]
fn regions_priors_and_popularity() {
    let meta = |n: &str, medium| SourceMeta { name: n.into(), medium, adult: false };
    let mut b = Builder::default();
    // 12 个样本充足的来源决定先验
    for i in 0..12 {
        b.add_source(meta(&format!("S{i:02}"), 1), &[day(99, 1, 0, 10, 0., 0.), day(99, 1, 2, 10, 100., 0.)], 100);
    }
    b.add_source(meta("BIG", 1), &[day(99, 2, 0, 100, 0., 0.), day(99, 2, 2, 100, 50., 50.)], 100);
    b.add_source(meta("NOVEL", 2), &[day(99, 2, 0, 3, 0., 0.), day(99, 2, 2, 3, 5., 0.)], 100);
    let s = b.finish();
    let full = wilson_lower(100.0 * decay(1), 100.0 * decay(1));
    close(s.priors[0].st, full);
    assert_eq!(s.priors[1].st, 0.70, "不足 10 个来源取默认");

    let get = |g: usize, name: &str| s.region(g).find(|e| e.meta.name == name).map(|e| (e.st, e.pop, e.n, e.nr)).unwrap();
    let (st0, pop0, n0, nr0) = get(0, "BIG");
    assert_eq!((pop0, nr0), (1.0, n0));
    let (st1, _, n1, nr1) = get(1, "BIG");
    assert_eq!((st1, n1, nr1), (st0, n0, 0.0), "本区无数据时等于全球分");
    let (st2, pop2, ..) = get(2, "BIG");
    assert!(st2 < st0, "本区数据继续把分值拉向 raw");
    assert_eq!(pop2, 1.0);
    assert_eq!(get(0, "NOVEL").1, 1.0, "热度按媒介分开归一");
    // CN 区漫画最大 W ≥ 5，用本区归一；novel 在 APAC 的 W < 5，回退全球
    assert_eq!(get(1, "S00").1, 1.0);
    assert!(get(0, "S00").1 < 1.0);
    assert_eq!(get(2, "NOVEL").1, get(0, "NOVEL").1);
}

#[test]
fn caps_published_sources_by_sample_size() {
    let mut b = Builder::default();
    for i in 0..5000 {
        b.add_source(
            SourceMeta { name: format!("S{i:04}"), medium: 1, adult: false },
            &[day(99, 1, 2, 3, 1.0 + i as f64, 0.)],
            100,
        );
    }
    let s = b.finish();
    assert_eq!(s.len(), 1500);
    assert_eq!(s.region(0).next().unwrap().meta.name, "S3500");
}

/// 达到先验条件的来源再多，先验数组也停在固定上界。
#[test]
fn prior_samples_are_bounded() {
    let mut b = Builder::default();
    let n = MAX_PRIOR_SAMPLES + 50_000;
    for i in 0..n {
        let r = DailyRow { p50: Some(900), ..day(99, 1, 2, 3, 1e3, 0.) };
        b.add_source(SourceMeta { name: format!("S{i}"), medium: 1, adult: false }, &[r], 100);
    }
    let bytes = b.prior_bytes();
    assert!(bytes >= MAX_PRIOR_SAMPLES * 16, "两组数组都已填满：{bytes}");
    assert!(bytes <= 2 * 131_072 * 8, "{bytes}");
    assert_eq!(b.finish().len(), MAX_PUBLISHED);
}

/// 同名、同样本量、不同媒介并列在第 1,500 名时，结果不依赖加入顺序。
#[test]
fn truncation_ties_are_deterministic() {
    let build = |flip: bool| {
        let mut b = Builder::default();
        let mut add = |name: &str, medium, ok| {
            b.add_source(SourceMeta { name: name.into(), medium, adult: false }, &[day(99, 1, 2, 3, ok, 0.)], 100);
        };
        for i in 0..MAX_PUBLISHED - 1 {
            add(&format!("TOP{i}"), 1, 50.);
        }
        for m in if flip { [3, 2, 1] } else { [1, 2, 3] } {
            add("TIE", m, 1.);
        }
        let s = b.finish();
        s.region(0).filter(|e| e.meta.name == "TIE").map(|e| e.meta.medium).collect::<Vec<_>>()
    };
    assert_eq!((build(false), build(true)), (vec![1], vec![1]));
}

// ---------- 限流补充 ----------

#[test]
fn attempts_are_limited_before_any_work() {
    let mut l = Limiter::new(T0).unwrap();
    let from = |l: &mut Limiter, t| (0..100).filter(|_| l.attempt(ip("192.0.2.1"), t).is_ok()).count();
    assert_eq!(from(&mut l, T0), 60);
    assert!(l.attempt(ip("192.0.2.2"), T0).is_ok());
    assert!(l.read(ip("192.0.2.1"), T0).is_ok(), "与读取分开计");
    assert_eq!(from(&mut l, T0 + 60), 60, "下一分钟恢复");
    // 表满时拒绝新网段，内存有界
    let addr = |i: u32| ip(&format!("{}.{}.{}.1", 11 + i / 62_500, i / 250 % 250, i % 250));
    let n = (0..60_000).filter(|i| l.attempt(addr(*i), T0 + 120).is_ok()).count();
    assert_eq!(n, 50_000);
}

#[test]
fn salt_rolls_over_even_when_random_source_fails() {
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    static BROKEN: AtomicBool = AtomicBool::new(false);
    fn fill(b: &mut [u8]) -> bool {
        b.fill(9);
        !BROKEN.load(Relaxed)
    }
    let mut l = Limiter::with_random(T0, fill).unwrap();
    assert!((0..32).all(|i| l.write(ip("192.0.2.1"), &rid_no(i), 1, T0).is_ok()));
    assert!(!l.roll(T0 + 60), "同一天不换");
    BROKEN.store(true, Relaxed);
    // 不需要任何请求，定时器调用即可清表
    assert!(l.roll(T0 + 86_400) && l.salt_degraded());
    assert!((0..32).all(|i| l.write(ip("192.0.2.1"), &rid_no(100 + i), 1, T0 + 86_400).is_ok()));
    BROKEN.store(false, Relaxed);
    assert!(l.roll(T0 + 2 * 86_400) && !l.salt_degraded());
    BROKEN.store(true, Relaxed);
    assert!(Limiter::with_random(T0, fill).is_none(), "启动时没有随机源就拒绝启动");
}

// ---------- 压缩协商 ----------

#[test]
fn accept_encoding_follows_q_values() {
    use source_score::http::{negotiate, Coding::*};
    let pick = |values: &[&str]| {
        let mut h = axum::http::HeaderMap::new();
        for v in values {
            h.append("accept-encoding", v.parse().unwrap());
        }
        negotiate(&h)
    };
    assert_eq!(pick(&[]), Some(Identity));
    for (v, want) in [
        ("", Identity), ("gzip, br", Br), ("br;q=0.5, gzip", Gzip), ("br;q=0.5, gzip;q=0.5", Br),
        ("br;q=0, gzip;q=0.001", Gzip), ("gzip;q=0", Identity), ("identity", Identity),
        ("identity, gzip;q=0.5", Identity), ("identity;q=0.5, gzip;q=0.5", Gzip), ("identity;q=0, gzip;q=0.1", Gzip),
        ("*", Br), ("*;q=0.5, gzip", Gzip), ("br;q=0, *", Gzip),
        ("GZIP; Q=1.0", Gzip), ("x-gzip", Gzip), ("deflate, zstd", Identity),
        // 非法 q 视为不接受
        ("br;q=abc, gzip", Gzip), ("br;q=2, gzip;q=0.1", Gzip), ("br;q=nan", Identity), ("br;q=-1", Identity),
        ("br;q=0.1234, gzip;q=0.1", Gzip), ("br;q=1.001, gzip;q=0.1", Gzip), ("br;q=, gzip", Gzip),
        ("br, br;q=0", Identity),
    ] {
        assert_eq!(pick(&[v]), Some(want), "{v}");
    }
    assert_eq!(pick(&["br;q=0.2", "gzip;q=0.3"]), Some(Gzip), "多个头合并");
    // 三种表示全被明确拒绝：406
    for v in ["*;q=0", "identity;q=0", "br;q=0, gzip;q=0, identity;q=0", "br;q=0, *;q=0", "gzip, *;q=0, gzip;q=0.000",
              "identity;q=0, deflate"] {
        assert_eq!(pick(&[v]), None, "{v}");
    }
    assert_eq!(pick(&["identity;q=0", "gzip;q=0"]), None);
    // `*;q=0` 不影响单独列出的编码
    assert_eq!(pick(&["*;q=0, identity"]), Some(Identity));
    assert_eq!(pick(&["*;q=0, gzip;q=0.1"]), Some(Gzip));
}

// ---------- 流式 JSON ----------

#[test]
fn hostile_json_is_rejected_cheaply() {
    let p = |s: &str| parse_batch(s.as_bytes(), [0; 32], TODAY);
    let head = format!(r#""v":1,"day":"2026-12-27","rid":"{RID}","region":"CN""#);
    let good = row().to_string();
    // 多余字段（含深层嵌套）只校验语法
    let deep = format!("{}{}", "[".repeat(100), "]".repeat(100));
    assert_eq!(p(&format!(r#"{{{head},"x":{deep},"probes":[{good}]}}"#)).unwrap().rows.len(), 1);
    // 需要标量的位置给嵌套结构
    let nested = good.replace(r#""ok":14"#, r#""ok":[[1],{"a":[2]}]"#);
    assert_eq!(p(&format!(r#"{{{head},"probes":[{nested}]}}"#)), Err(Reject::BadProbe));
    assert_eq!(p(&format!(r#"{{{head},"probes":[[{good}]]}}"#)), Err(Reject::BadProbe));
    // 行数超限：不管元素是什么，只计数
    assert_eq!(p(&format!(r#"{{{head},"probes":[{}0]}}"#, "0,".repeat(30_000))), Err(Reject::TooManyRows));
    // 超限部分的语法错误仍是 bad_json
    assert_eq!(p(&format!(r#"{{{head},"probes":[{}}}"#, "0,".repeat(300))), Err(Reject::BadJson));
    for bad in ["", "null", "1", "\"x\"", "[", "{\"v\":1", "{} x", "\u{0}", r#"{"probes":{}}"#, r#"{"probes":null}"#] {
        assert_eq!(p(bad), Err(Reject::BadJson), "{bad}");
    }
    assert_eq!(p(&"[".repeat(65_536)), Err(Reject::BadJson));
    assert_eq!(p(&format!(r#"{{"a":{}"#, "[".repeat(65_000))), Err(Reject::BadJson), "不会栈溢出");
    // 转义写法与重复键
    let esc = good.replace("MANGADEX", r"MANGA\u0044EX");
    assert_eq!(p(&format!(r#"{{{head},"probes":[{esc}]}}"#)).unwrap().rows[0].source, "MANGADEX");
    assert_eq!(p(&format!(r#"{{"v":9,{head},"probes":[]}}"#)).unwrap().day, 20_814, "重复键以最后一个为准");
}
