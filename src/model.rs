//! 协议模型：枚举编码、来源白名单、日期、上传批次的校验与收敛（设计稿 1.1、2.2）。
use serde::de::{Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;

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
fn upload_region(v: &Scalar) -> u8 {
    v.str()
        .and_then(|n| REGIONS.iter().skip(1).position(|r| *r == n))
        .map_or(REGION_OTHER, |i| i as u8 + 1)
}

fn code(table: &[&str], v: &Scalar) -> Option<u8> {
    let s = v.str()?;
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
    /// 缺省为 None，不改动已有标记；只有显式 true / false 才更新
    pub adult: Option<bool>,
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
    /// 新来源超出每日预算或字典上限
    #[serde(skip_serializing_if = "is_zero")]
    pub budget: u32,
    /// 该日聚合已冻结（库由去敏备份恢复），无法再并入
    #[serde(skip_serializing_if = "is_zero")]
    pub frozen: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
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

// ---------- 流式反序列化 ----------
// 不构造通用 JSON 树：多余字段与嵌套结构只校验语法、不留内存；行数超限后只计数。

/// 只关心标量；数组、对象一律归为 Other。
#[derive(Default)]
enum Scalar<'a> {
    #[default]
    Missing,
    Null,
    Bool(bool),
    Unsigned(u64),
    Negative,
    Str(Cow<'a, str>),
    Other,
}

impl Scalar<'_> {
    fn str(&self) -> Option<&str> {
        match self {
            Scalar::Str(s) => Some(s),
            _ => None,
        }
    }
}

struct ScalarVisitor;
impl<'de> Visitor<'de> for ScalarVisitor {
    type Value = Scalar<'de>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any JSON value")
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Scalar::Null)
    }
    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(Scalar::Bool(v))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(Scalar::Unsigned(v))
    }
    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Scalar::Negative) // serde_json 只对负数调用它
    }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Scalar::Other)
    }
    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
        Ok(Scalar::Str(Cow::Borrowed(v)))
    }
    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Scalar::Str(Cow::Owned(v.to_owned())))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
        while a.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Scalar::Other)
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
        while a.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Scalar::Other)
    }
}
impl<'de> Deserialize<'de> for Scalar<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(ScalarVisitor)
    }
}

/// 字段名。用借用或临时字符串比较，不为未知字段分配。
struct Key<'de>(Cow<'de, str>);
impl<'de> Deserialize<'de> for Key<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Scalar::deserialize(d)? {
            Scalar::Str(s) => Ok(Key(s)),
            _ => Ok(Key(Cow::Borrowed(""))),
        }
    }
}

const FIELDS: [&str; 10] =
    ["source", "medium", "op", "adult", "ok", "fail", "empty", "challenge", "p50_ms", "p90_ms"];

/// 一行的原始字段，下标同 `FIELDS`；元素不是对象时为 None。
#[derive(Default)]
struct RawRow<'a>(Option<[Scalar<'a>; FIELDS.len()]>);

struct RowVisitor;
impl<'de> Visitor<'de> for RowVisitor {
    type Value = RawRow<'de>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a probe")
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(RawRow(None))
    }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(RawRow(None))
    }
    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(RawRow(None))
    }
    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(RawRow(None))
    }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(RawRow(None))
    }
    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(RawRow(None))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, a: A) -> Result<Self::Value, A::Error> {
        ScalarVisitor.visit_seq(a).map(|_| RawRow(None))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
        let mut out: [Scalar; FIELDS.len()] = Default::default();
        while let Some(k) = a.next_key::<Key>()? {
            match FIELDS.iter().position(|f| *f == k.0) {
                Some(i) => out[i] = a.next_value()?,
                None => {
                    a.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(RawRow(Some(out)))
    }
}
impl<'de> Deserialize<'de> for RawRow<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(RowVisitor)
    }
}

/// `probes` 数组：最多留 `MAX_ROWS` 行，其余只计数。类型不对或缺失时 `rows` 为 None。
#[derive(Default)]
struct RawRows<'a> {
    rows: Option<Vec<RawRow<'a>>>,
    total: usize,
}

struct RowsVisitor;
impl<'de> Visitor<'de> for RowsVisitor {
    type Value = RawRows<'de>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an array of probes")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
        let mut rows = Vec::new();
        while rows.len() < MAX_ROWS {
            match a.next_element()? {
                Some(r) => rows.push(r),
                None => return Ok(RawRows { total: rows.len(), rows: Some(rows) }),
            }
        }
        let mut total = rows.len();
        while a.next_element::<IgnoredAny>()?.is_some() {
            total += 1;
        }
        Ok(RawRows { rows: Some(rows), total })
    }
}
impl<'de> Deserialize<'de> for RawRows<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_seq(RowsVisitor) // 其他类型直接报错，即 bad_json
    }
}

#[derive(Default)]
struct RawBatch<'a> {
    v: Scalar<'a>,
    rid: Scalar<'a>,
    day: Scalar<'a>,
    region: Scalar<'a>,
    probes: RawRows<'a>,
}

struct BatchVisitor;
impl<'de> Visitor<'de> for BatchVisitor {
    type Value = RawBatch<'de>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a batch object")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
        let mut b = RawBatch::default();
        while let Some(k) = a.next_key::<Key>()? {
            match &*k.0 {
                "v" => b.v = a.next_value()?,
                "rid" => b.rid = a.next_value()?,
                "day" => b.day = a.next_value()?,
                "region" => b.region = a.next_value()?,
                "probes" => b.probes = a.next_value()?,
                _ => {
                    a.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(b)
    }
}
impl<'de> Deserialize<'de> for RawBatch<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(BatchVisitor)
    }
}

// ---------- 校验 ----------

fn count(v: &Scalar) -> Result<i64, Reject> {
    match v {
        Scalar::Unsigned(n) => Ok((*n).min(MAX_COUNT) as i64),
        _ => Err(Reject::BadProbe),
    }
}

fn latency(v: &Scalar) -> Result<Option<i64>, Reject> {
    match v {
        Scalar::Missing | Scalar::Null => Ok(None),
        Scalar::Unsigned(n) => Ok(Some((*n).clamp(MIN_LATENCY_MS as u64, MAX_LATENCY_MS as u64) as i64)),
        Scalar::Negative => Ok(Some(MIN_LATENCY_MS)),
        _ => Err(Reject::BadProbe),
    }
}

fn parse_row(raw: &RawRow) -> Result<Row, Reject> {
    let [source, medium, op, adult, ok, fail, empty, challenge, p50, p90] =
        raw.0.as_ref().ok_or(Reject::BadProbe)?;
    let ok = count(ok)?;
    let (p50, p90) = (latency(p50)?, latency(p90)?);
    // 没有成功请求或没有 p50 时，延迟无意义
    let p50 = p50.filter(|_| ok > 0);
    Ok(Row {
        source: source.str().ok_or(Reject::BadProbe)?.to_owned(),
        medium: code(&MEDIA, medium).ok_or(Reject::BadProbe)?,
        op: code(&OPS, op).ok_or(Reject::BadProbe)?,
        adult: match adult {
            Scalar::Missing | Scalar::Null => None,
            Scalar::Bool(a) => Some(*a),
            _ => return Err(Reject::BadProbe),
        },
        ok,
        fail: count(fail)?,
        empty: count(empty)?.min(ok),
        challenge: count(challenge)?,
        p50,
        p90: p50.and_then(|a| p90.map(|b| b.max(a))),
    })
}

/// 校验整批。纯函数，`today` 为服务器 UTC 纪元日。
pub fn parse_batch(body: &[u8], body_hash: [u8; 32], today: i64) -> Result<Batch, Reject> {
    let root: RawBatch = serde_json::from_slice(body).map_err(|_| Reject::BadJson)?;
    if !matches!(root.v, Scalar::Unsigned(1)) {
        return Err(Reject::UnsupportedVersion);
    }
    let rid = root.rid.str().and_then(parse_rid).ok_or(Reject::BadRid)?;
    // 缺少 probes 不能当成撤回，必须是显式的空数组
    let probes = root.probes.rows.ok_or(Reject::BadJson)?;
    let withdraw = probes.is_empty();
    let day = root.day.str().and_then(parse_day).ok_or(Reject::DayOutOfRange)?;
    let back = if withdraw { WITHDRAW_DAYS } else { UPLOAD_DAYS };
    if !(today - back..=today - 1).contains(&day) {
        return Err(Reject::DayOutOfRange);
    }
    if root.probes.total > MAX_ROWS {
        return Err(Reject::TooManyRows);
    }
    let sources: HashSet<&str> = probes.iter().filter_map(|p| p.0.as_ref()?[0].str()).collect();
    if sources.len() > MAX_SOURCES {
        return Err(Reject::TooManyRows);
    }

    let mut rows = Vec::with_capacity(probes.len());
    let mut seen = HashSet::with_capacity(probes.len());
    let mut dropped = Dropped::default();
    for p in &probes {
        let row = parse_row(p)?;
        let name = p.0.as_ref().and_then(|f| f[0].str());
        if !source_allowed(&row.source) {
            dropped.source += 1;
        } else if !seen.insert((name, row.medium, row.op)) {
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
        region: upload_region(&root.region),
        withdraw,
        submitted: probes.len() as u32,
        rows,
        dropped,
        body_hash,
    })
}
