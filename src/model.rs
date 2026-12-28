//! 协议模型：枚举编码、来源白名单、日期、上传批次的校验与收敛（设计稿 1.1、2.2）。
use serde::Serialize;
use serde_json::Value;
use std::collections::HashSet;

pub const MAX_BODY: usize = 64 * 1024;
pub const MAX_ROWS: usize = 256;
pub const MAX_SOURCES: usize = 128;
pub const MAX_COUNT: u64 = 500;
pub const MIN_LATENCY_MS: i64 = 50;
pub const MAX_LATENCY_MS: i64 = 120_000;
/// 上传允许统计今天之前 1–3 天；撤回放宽到 7 天。
pub const UPLOAD_DAYS: i64 = 3;
pub const WITHDRAW_DAYS: i64 = 7;

/// 下标即数据库编码，只增不改。
pub const REGIONS: [&str; 10] =
    ["GLOBAL", "CN", "APAC", "SOUTH_ASIA", "MENA", "AFRICA", "EU", "NA", "LATAM", "OTHER"];
pub const REGION_OTHER: u8 = 9;
/// 编码为下标 + 1。
pub const MEDIA: [&str; 3] = ["manga", "novel", "video"];
pub const OPS: [&str; 4] = ["search", "details", "chapters", "content"];

/// 查询用地区：缺省或未知一律为 GLOBAL（0）。
pub fn query_region(name: Option<&str>) -> usize {
    name.and_then(|n| REGIONS.iter().position(|r| *r == n)).unwrap_or(0)
}

/// 上传用地区：未知（含 GLOBAL）一律记为 OTHER。
fn upload_region(v: Option<&Value>) -> u8 {
    v.and_then(Value::as_str)
        .and_then(|n| REGIONS.iter().skip(1).position(|r| *r == n))
        .map_or(REGION_OTHER, |i| i as u8 + 1)
}

fn code(table: &[&str], v: Option<&Value>) -> Option<u8> {
    let s = v?.as_str()?;
    table.iter().position(|t| *t == s).map(|i| i as u8 + 1)
}

/// 来源白名单。先查黑名单，再要求命中一种公开格式；绝不截断或改写。
pub fn source_allowed(s: &str) -> bool {
    if matches!(s, "" | "UNKNOWN" | "TEST")
        || ["JSON_", "LOCAL", "TRACKING_", "content:"].iter().any(|p| s.starts_with(p))
    {
        return false;
    }
    for p in ["MIHON_", "ANIYOMI_", "IREADER_", "TSUNDOKU_"] {
        if let Some(id) = s.strip_prefix(p) {
            let digits = id.strip_prefix('-').unwrap_or(id);
            return (1..=19).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit());
        }
    }
    if let Some(id) = s.strip_prefix("CLOUDSTREAM_") {
        return (1..=80).contains(&id.len())
            && id.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    }
    (2..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn day_of(unix: i64) -> i64 {
    unix.div_euclid(86_400)
}

/// 纪元日 → `YYYY-MM-DD`（Howard Hinnant 的 civil_from_days）。
pub fn format_day(day: i64) -> String {
    let z = day + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// 严格的 `YYYY-MM-DD`，非法日期返回 None。
pub fn parse_day(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let num = |r: std::ops::Range<usize>| -> Option<i64> {
        b[r].iter().try_fold(0i64, |a, c| c.is_ascii_digit().then(|| a * 10 + i64::from(c - b'0')))
    };
    let (y, m, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let day = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    // 往返一致才是合法日期，顺带排除 02-30、13 月等
    (format_day(day) == s).then_some(day)
}

pub fn hex(bytes: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    bytes.iter().flat_map(|b| [H[(b >> 4) as usize] as char, H[(b & 15) as usize] as char]).collect()
}

fn parse_rid(s: &str) -> Option<[u8; 16]> {
    let b = s.as_bytes();
    if b.len() != 32 {
        return None;
    }
    let nib = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 16];
    for (i, o) in out.iter_mut().enumerate() {
        *o = nib(b[2 * i])? << 4 | nib(b[2 * i + 1])?;
    }
    Some(out)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub source: String,
    pub medium: u8,
    pub op: u8,
    pub adult: bool,
    pub ok: i64,
    pub fail: i64,
    pub empty: i64,
    pub challenge: i64,
    pub p50: Option<i64>,
    pub p90: Option<i64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct Dropped {
    pub source: u32,
    pub duplicate: u32,
    pub zero: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
pub struct Accepted {
    pub accepted: u32,
    pub dropped: Dropped,
}

/// 已校验、已收敛的一批。`withdraw` 只在原始 `probes` 为空数组时为真。
#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    pub day: i64,
    pub rid: [u8; 16],
    pub region: u8,
    pub withdraw: bool,
    /// 客户端提交的行数（丢弃前），限流按它计费
    pub submitted: u32,
    pub rows: Vec<Row>,
    pub dropped: Dropped,
    pub body_hash: [u8; 32],
}

/// 整批拒绝的原因，字符串即协议里的 `error`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    BadJson,
    UnsupportedVersion,
    BadRid,
    BadProbe,
    DayOutOfRange,
    TooManyRows,
}

fn count(row: &Value, key: &str) -> Result<i64, Reject> {
    let n = row.get(key).and_then(Value::as_u64).ok_or(Reject::BadProbe)?;
    Ok(n.min(MAX_COUNT) as i64)
}

fn latency(row: &Value, key: &str) -> Result<Option<i64>, Reject> {
    match row.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let n = v.as_i64().or(v.as_u64().map(|_| i64::MAX)).ok_or(Reject::BadProbe)?;
            Ok(Some(n.clamp(MIN_LATENCY_MS, MAX_LATENCY_MS)))
        }
    }
}

fn parse_row(v: &Value) -> Result<Row, Reject> {
    let source = v.get("source").and_then(Value::as_str).ok_or(Reject::BadProbe)?;
    let medium = code(&MEDIA, v.get("medium")).ok_or(Reject::BadProbe)?;
    let op = code(&OPS, v.get("op")).ok_or(Reject::BadProbe)?;
    let adult = match v.get("adult") {
        None | Some(Value::Null) => false,
        Some(a) => a.as_bool().ok_or(Reject::BadProbe)?,
    };
    let ok = count(v, "ok")?;
    let (p50, p90) = (latency(v, "p50_ms")?, latency(v, "p90_ms")?);
    // 没有成功请求或没有 p50 时，延迟无意义
    let p50 = p50.filter(|_| ok > 0);
    Ok(Row {
        source: source.to_owned(),
        medium,
        op,
        adult,
        ok,
        fail: count(v, "fail")?,
        empty: count(v, "empty")?.min(ok),
        challenge: count(v, "challenge")?,
        p50,
        p90: p50.and_then(|a| p90.map(|b| b.max(a))),
    })
}

/// 校验整批。纯函数，`today` 为服务器 UTC 纪元日。
pub fn parse_batch(body: &[u8], body_hash: [u8; 32], today: i64) -> Result<Batch, Reject> {
    let root: Value = serde_json::from_slice(body).map_err(|_| Reject::BadJson)?;
    if !root.is_object() {
        return Err(Reject::BadJson);
    }
    if root.get("v").and_then(Value::as_u64) != Some(1) {
        return Err(Reject::UnsupportedVersion);
    }
    let rid = root.get("rid").and_then(Value::as_str).and_then(parse_rid).ok_or(Reject::BadRid)?;
    // 缺少 probes 不能当成撤回，必须是显式的空数组
    let probes = root.get("probes").and_then(Value::as_array).ok_or(Reject::BadJson)?;
    let withdraw = probes.is_empty();
    let day =
        root.get("day").and_then(Value::as_str).and_then(parse_day).ok_or(Reject::DayOutOfRange)?;
    let back = if withdraw { WITHDRAW_DAYS } else { UPLOAD_DAYS };
    if !(today - back..=today - 1).contains(&day) {
        return Err(Reject::DayOutOfRange);
    }
    if probes.len() > MAX_ROWS {
        return Err(Reject::TooManyRows);
    }
    let sources: HashSet<&str> =
        probes.iter().filter_map(|p| p.get("source").and_then(Value::as_str)).collect();
    if sources.len() > MAX_SOURCES {
        return Err(Reject::TooManyRows);
    }

    let mut rows = Vec::with_capacity(probes.len());
    let mut seen = HashSet::with_capacity(probes.len());
    let mut dropped = Dropped::default();
    for p in probes {
        let row = parse_row(p)?;
        if !source_allowed(&row.source) {
            dropped.source += 1;
        } else if !seen.insert((p["source"].as_str(), row.medium, row.op)) {
            dropped.duplicate += 1;
        } else if row.ok + row.fail + row.challenge == 0 {
            dropped.zero += 1;
        } else {
            rows.push(row);
        }
    }
    Ok(Batch {
        day,
        rid,
        region: upload_region(root.get("region")),
        withdraw,
        submitted: probes.len() as u32,
        rows,
        dropped,
        body_hash,
    })
}
