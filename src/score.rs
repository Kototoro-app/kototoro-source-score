//! 评分公式（设计稿 3.4）。纯函数，无 IO。
use crate::model::MEDIA;

pub const ALGO: u32 = 1;
pub const WINDOW_DAYS: i64 = 30;
pub const K: f64 = 20.0;
pub const DEFAULT_PRIOR: f64 = 0.70;
pub const MAX_PUBLISHED: usize = 1_500;
/// 单媒介先验样本数上限。来源字典上限不得超过它（见 `db::Budget`），正常情况下不会触及；
/// 超出时忽略后来者。两组数组合计最多 3 × 2 × 131,072 × 8 字节 = 6 MiB，
/// 默认 10,000 个来源时三种媒介合计不超过 1 MiB。
pub const MAX_PRIOR_SAMPLES: usize = 100_000;
const HALF_LIFE_DAYS: f64 = 7.0;
const Z: f64 = 1.96;
const OP_WEIGHT: [f64; 4] = [0.25, 0.30, 0.10, 0.35];
const PRIOR_MIN_N: f64 = 30.0;
const PRIOR_MIN_SOURCES: usize = 10;
const REGION_MIN_W: f64 = 5.0;
const VIDEO: u8 = 3;
const CONTENT: usize = 3;

/// 一行日聚合。`op = 0` 表示「当日使用者」。
#[derive(Debug, Clone, Copy, Default)]
pub struct DailyRow {
    pub day: i64,
    pub region: u8,
    pub op: u8,
    pub reporters: i64,
    /// 仅 `op = 0`：当日健康设备去重人数
    pub devices: i64,
    pub ok: f64,
    pub fail: f64,
    pub empty: f64,
    pub challenge: f64,
    pub p50: Option<i64>,
}

/// 某 op 的衰减累计。
#[derive(Debug, Clone, Copy, Default)]
pub struct OpAcc {
    pub ok: f64,
    pub fail: f64,
    pub empty: f64,
    pub challenge: f64,
    pub latency_sum: f64,
    pub latency_weight: f64,
}

impl OpAcc {
    pub fn add(&mut self, r: &DailyRow, d: f64) {
        self.ok += d * r.ok;
        self.fail += d * r.fail;
        self.empty += d * r.empty;
        self.challenge += d * r.challenge;
        if let Some(p) = r.p50 {
            self.latency_sum += d * r.ok * p as f64;
            self.latency_weight += d * r.ok;
        }
    }
    pub fn total(&self) -> f64 {
        self.ok + self.fail + self.challenge
    }
    pub fn p50(&self) -> Option<f64> {
        (self.latency_weight > 0.0).then(|| self.latency_sum / self.latency_weight)
    }
}

pub fn decay(age_days: i64) -> f64 {
    0.5f64.powf(age_days as f64 / HALF_LIFE_DAYS)
}

pub fn wilson_lower(ok: f64, n: f64) -> f64 {
    if n <= 0.0 {
        return 0.0;
    }
    let (p, z2) = (ok / n, Z * Z);
    let center = p + z2 / (2.0 * n);
    let margin = Z * (p * (1.0 - p) / n + z2 / (4.0 * n * n)).sqrt();
    ((center - margin) / (1.0 + z2 / n)).clamp(0.0, 1.0)
}

/// 单个 op 的分项分；`op` 为 0 起的下标。没有数据时为 None。
pub fn op_score(a: &OpAcc, medium: u8, op: usize) -> Option<f64> {
    let total = a.total();
    if total <= 0.0 {
        return None;
    }
    let wilson = wilson_lower(a.ok, a.ok + a.fail);
    let (lo, hi) =
        if medium == VIDEO && op == CONTENT { (2_000.0, 12_000.0) } else { (800.0, 5_800.0) };
    let base = match a.p50() {
        Some(p) => 0.80 * wilson + 0.20 * (1.0 - (p - lo) / (hi - lo)).clamp(0.0, 1.0),
        None => wilson,
    };
    Some(base * (1.0 - 0.60 * a.challenge / total) * (1.0 - 0.40 * a.empty / a.ok.max(1.0)))
}

/// 某来源在某区（或全球）的汇总，未收缩。
#[derive(Debug, Clone, Copy, Default)]
pub struct Summary {
    pub raw: f64,
    pub n: f64,
    pub w: f64,
    pub ops: [Option<f32>; 4],
    pub p50: Option<f32>,
    pub challenge: f32,
}

pub fn summarize(acc: &[OpAcc; 4], w: f64, medium: u8) -> Summary {
    let mut s = Summary { w, ..Default::default() };
    let (mut num, mut den, mut ch, mut lat, mut lat_w) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for (i, a) in acc.iter().enumerate() {
        if let Some(v) = op_score(a, medium, i) {
            num += OP_WEIGHT[i] * v;
            den += OP_WEIGHT[i];
            s.ops[i] = Some(v as f32);
            s.n += a.total();
            ch += a.challenge;
            lat += a.latency_sum;
            lat_w += a.latency_weight;
        }
    }
    if den > 0.0 {
        s.raw = num / den;
        s.challenge = (ch / s.n) as f32;
    }
    s.p50 = (lat_w > 0.0).then(|| (lat / lat_w) as f32);
    s
}

pub fn shrink(n: f64, raw: f64, prior: f64) -> f64 {
    (n * raw + K * prior) / (n + K)
}

pub fn popularity(w: f64, max_w: f64) -> f64 {
    if max_w <= 0.0 { 0.0 } else { (w.ln_1p() / max_w.ln_1p()).clamp(0.0, 1.0) }
}

/// 公开门槛：单日至少 2 个不同 rid，且累计至少 3 个设备日。
/// 人数取自 `op = 0` 行的 `devices`，已剔除故障设备。要求 `rows` 按 day 排序。
pub fn passes_gate(rows: &[DailyRow]) -> bool {
    let (mut best_day, mut total) = (0, 0);
    for day in rows.chunk_by(|a, b| a.day == b.day) {
        // 同一 rid 当天只属于一个地区，跨区可以相加
        let n: i64 = day.iter().filter(|r| r.op == 0).map(|r| r.devices).sum();
        best_day = best_day.max(n);
        total += n;
    }
    best_day >= 2 && total >= 3
}

fn median(v: &mut [f64]) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable_by(f64::total_cmp);
    let m = v.len() / 2;
    Some(if v.len() % 2 == 1 { v[m] } else { (v[m - 1] + v[m]) / 2.0 })
}

#[derive(Debug, Clone)]
pub struct SourceMeta {
    pub name: String,
    pub medium: u8,
    pub adult: bool,
}

struct Item {
    meta: SourceMeta,
    /// 下标 0 为 GLOBAL，其余为地区编码
    by_region: [Summary; 10],
}

/// 逐来源累加，最后产出 10 个地区的条目。内存只随「可公开来源」增长，且有上限。
#[derive(Default)]
pub struct Builder {
    items: Vec<Item>,
    max_w: [[f64; 3]; 10],
    prior_raw: [Vec<f64>; 3],
    prior_p50: [Vec<f64>; 3],
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Prior {
    pub st: f64,
    pub p50: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct Entry<'a> {
    pub meta: &'a SourceMeta,
    pub st: f64,
    pub pop: f64,
    pub n: f64,
    pub nr: f64,
    pub detail: &'a Summary,
}

pub struct Scores {
    items: Vec<Item>,
    max_w: [[f64; 3]; 10],
    pub priors: [Prior; 3],
}

impl Builder {
    /// `rows` 为该来源窗口内的全部日聚合，须已通过 `passes_gate`。
    pub fn add_source(&mut self, meta: SourceMeta, rows: &[DailyRow], today: i64) {
        let mut acc = [[OpAcc::default(); 4]; 10];
        let mut w = [0.0; 10];
        for r in rows {
            let d = decay((today - r.day).max(0));
            for g in [0, r.region as usize] {
                match r.op {
                    0 => w[g] += d * r.reporters as f64,
                    op => acc[g][op as usize - 1].add(r, d),
                }
            }
        }
        let m = meta.medium as usize - 1;
        let by_region: [Summary; 10] =
            std::array::from_fn(|g| summarize(&acc[g], w[g], meta.medium));
        let global = by_region[0];
        if global.n <= 0.0 {
            return;
        }
        for (g, s) in by_region.iter().enumerate() {
            self.max_w[g][m] = self.max_w[g][m].max(s.w);
        }
        if global.n >= PRIOR_MIN_N && self.prior_raw[m].len() < MAX_PRIOR_SAMPLES {
            self.prior_raw[m].push(global.raw);
            self.prior_p50[m].extend(global.p50.map(f64::from));
        }
        self.items.push(Item { meta, by_region });
        if self.items.len() >= MAX_PUBLISHED + 500 {
            self.truncate();
        }
    }

    /// 只留全球样本量最大的 1,500 条；各区条目集合相同，因此可以全局截断。
    fn truncate(&mut self) {
        self.items.sort_unstable_by(|a, b| {
            b.by_region[0]
                .n
                .total_cmp(&a.by_region[0].n)
                .then_with(|| (&a.meta.name, a.meta.medium).cmp(&(&b.meta.name, b.meta.medium)))
        });
        self.items.truncate(MAX_PUBLISHED);
    }

    /// 当前先验数组占用的字节数（含扩容余量）。
    pub fn prior_bytes(&self) -> usize {
        self.prior_raw.iter().chain(&self.prior_p50).map(|v| v.capacity() * size_of::<f64>()).sum()
    }

    pub fn finish(mut self) -> Scores {
        self.truncate();
        // 固定顺序，保证内容不变时 ETag 不变
        self.items.sort_unstable_by(|a, b| {
            (a.meta.medium, &a.meta.name).cmp(&(b.meta.medium, &b.meta.name))
        });
        let priors = std::array::from_fn(|m| {
            let raw = &mut self.prior_raw[m];
            let st = if raw.len() >= PRIOR_MIN_SOURCES { median(raw) } else { None };
            Prior { st: st.unwrap_or(DEFAULT_PRIOR), p50: median(&mut self.prior_p50[m]) }
        });
        Scores { items: self.items, max_w: self.max_w, priors }
    }
}

impl Scores {
    pub fn len(&self) -> usize {
        self.items.len()
    }
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn region(&self, g: usize) -> impl Iterator<Item = Entry<'_>> {
        self.items.iter().map(move |it| {
            let m = it.meta.medium as usize - 1;
            let global = &it.by_region[0];
            let st_global = shrink(global.n, global.raw, self.priors[m].st);
            let pop_global = popularity(global.w, self.max_w[0][m]);
            let local = &it.by_region[g];
            let (st, nr) =
                if g == 0 { (st_global, global.n) } else { (shrink(local.n, local.raw, st_global), local.n) };
            let pop = if g == 0 || self.max_w[g][m] < REGION_MIN_W {
                pop_global
            } else {
                popularity(local.w, self.max_w[g][m])
            };
            // 本区没有数据时，参考字段用全球值
            let detail = if local.n > 0.0 { local } else { global };
            Entry { meta: &it.meta, st, pop, n: global.n, nr, detail }
        })
    }
}

const _: () = assert!(MEDIA.len() == 3);
