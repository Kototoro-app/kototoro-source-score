//! 快照：序列化、内容哈希、预压缩（设计稿 2.1）。
use crate::model::{hex, MEDIA, REGIONS};
use crate::pow::sha256;
use crate::score::{Scores, ALGO, MAX_PUBLISHED, WINDOW_DAYS};
use crate::BoxError;
use axum::body::Bytes;
use axum::http::HeaderValue;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;

pub const SCHEMA: u32 = 1;
/// 设计稿写的是 9，但那一档的哈希表单次就占约 35 MiB（实测），会突破 50 MiB 预算。
/// 6 只需约 4 MiB，正文大约多 6%。
const BR_QUALITY: u32 = 6;
/// 恢复快照时的最大解压长度。1,500 条满字段、最长来源名约 0.4 MB。
const MAX_PLAIN: u64 = 1 << 20;

pub struct Encoded {
    /// 不含 generated_at 的内容 SHA-256
    pub hash: [u8; 32],
    pub etag: HeaderValue,
    pub generated_at: i64,
    pub source_count: usize,
    pub plain: Bytes,
    pub gzip: Bytes,
    pub br: Bytes,
}

pub struct Snapshots {
    /// 下标为地区编码，0 为 GLOBAL
    pub by_region: [Arc<Encoded>; 10],
}

#[derive(Serialize)]
struct PriorDto {
    st: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    p50: Option<i64>,
}

#[derive(Serialize)]
struct SourceDto<'a> {
    id: &'a str,
    m: &'static str,
    st: f64,
    pop: f64,
    n: i64,
    nr: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    p50: Option<i64>,
    ch: f64,
    ops: [Option<f64>; 4],
    #[serde(skip_serializing_if = "Option::is_none")]
    a: Option<u8>,
}

#[derive(Serialize)]
struct SnapshotDto<'a> {
    schema: u32,
    algo: u32,
    region: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    generated_at: Option<i64>,
    window_days: i64,
    priors: BTreeMap<&'static str, PriorDto>,
    sources: Vec<SourceDto<'a>>,
}

fn r3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

fn ms(x: f64) -> i64 {
    (x.round() as i64).clamp(1, 20_000)
}

/// 渲染某区。内容与 `current` 相同则沿用旧快照与旧的 generated_at。
pub fn render(
    scores: &Scores,
    region: usize,
    now: i64,
    current: Option<&Arc<Encoded>>,
) -> Result<Arc<Encoded>, BoxError> {
    let priors = MEDIA
        .iter()
        .zip(&scores.priors)
        .map(|(m, p)| (*m, PriorDto { st: r3(p.st), p50: p.p50.map(ms) }))
        .collect();
    let sources = scores
        .region(region)
        .map(|e| SourceDto {
            id: &e.meta.name,
            m: MEDIA[e.meta.medium as usize - 1],
            st: r3(e.st),
            pop: r3(e.pop),
            n: e.n.round() as i64,
            nr: e.nr.round() as i64,
            p50: e.detail.p50.map(|p| ms(p.into())),
            ch: r3(e.detail.challenge.into()),
            ops: e.detail.ops.map(|o| o.map(|v| r3(v.into()))),
            a: e.meta.adult.then_some(1),
        })
        .collect();
    let mut dto = SnapshotDto {
        schema: SCHEMA,
        algo: ALGO,
        region: REGIONS[region],
        generated_at: None,
        window_days: WINDOW_DAYS,
        priors,
        sources,
    };
    let hash = sha256(&serde_json::to_vec(&dto)?);
    if let Some(c) = current.filter(|c| c.hash == hash) {
        return Ok(c.clone());
    }
    dto.generated_at = Some(now);
    let plain = serde_json::to_vec(&dto)?;
    encode(region, hash, now, dto.sources.len(), plain)
}

fn encode(
    region: usize,
    hash: [u8; 32],
    generated_at: i64,
    source_count: usize,
    plain: Vec<u8>,
) -> Result<Arc<Encoded>, BoxError> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(9));
    gz.write_all(&plain)?;
    let gzip = gz.finish()?;
    let mut br = Vec::new();
    {
        let mut w = brotli::CompressorWriter::new(&mut br, 4096, BR_QUALITY, 18);
        w.write_all(&plain)?;
        w.flush()?;
    }
    let tag = format!("W/\"{SCHEMA}-{}-{}\"", REGIONS[region], hex(&hash[..8]));
    Ok(Arc::new(Encoded {
        hash,
        etag: HeaderValue::from_str(&tag)?,
        generated_at,
        source_count,
        plain: exact(plain),
        gzip: exact(gzip),
        br: exact(br),
    }))
}

/// 去掉 Vec 的多余容量，快照会长期驻留。
fn exact(v: Vec<u8>) -> Bytes {
    Bytes::from(v.into_boxed_slice())
}

#[derive(Deserialize)]
struct Header {
    schema: u32,
    algo: u32,
    region: String,
    generated_at: i64,
    sources: Vec<IgnoredAny>,
}

/// 从 `snapshot_meta` 的 gzip 正文恢复。长度、结构、地区、条数与内容哈希任一不符即报错，由调用方重算。
pub fn restore(
    region: usize,
    hash: [u8; 32],
    generated_at: i64,
    source_count: usize,
    gzip: &[u8],
) -> Result<Arc<Encoded>, BoxError> {
    let mut plain = Vec::new();
    flate2::read::GzDecoder::new(gzip).take(MAX_PLAIN + 1).read_to_end(&mut plain)?;
    if plain.len() as u64 > MAX_PLAIN {
        return Err("stored snapshot too large".into());
    }
    let h: Header = serde_json::from_slice(&plain)?;
    if (h.schema, h.algo, h.region.as_str(), h.generated_at) != (SCHEMA, ALGO, REGIONS[region], generated_at)
        || h.sources.len() != source_count
        || source_count > MAX_PUBLISHED
    {
        return Err("stored snapshot header mismatch".into());
    }
    // 哈希按不含 generated_at 的内容计算；字段顺序固定，抠掉这一段即得到原内容
    let field = format!("\"generated_at\":{generated_at},");
    let at = plain.windows(field.len()).position(|w| w == field.as_bytes()).ok_or("no generated_at")?;
    if sha256(&[&plain[..at], &plain[at + field.len()..]].concat()) != hash {
        return Err("stored snapshot hash mismatch".into());
    }
    encode(region, hash, generated_at, source_count, plain)
}
