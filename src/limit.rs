//! 仅内存的限流（设计稿 2.6）。IP 只以「每日随机盐哈希后的网段键」存在，
//! 不落盘、不写日志；UTC 换日整表丢弃并换盐。
use crate::model::day_of;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::IpAddr;

pub const MAX_KEYS: usize = 50_000;
pub const IP_ROWS: u32 = 4_096;
pub const IP_RIDS: usize = 32;
pub const NET_ROWS: u32 = 40_960;
pub const NET_RIDS: u32 = 320;
pub const GLOBAL_ROWS: u32 = 500_000;
pub const READS_PER_MINUTE: u16 = 60;
/// 每网段每分钟的上传尝试次数，在读正文之前就检查，无效请求同样计入。
/// 正常客户端每 6 小时才传一次；取值高于 `IP_RIDS`，不会先于正式限额触发。
pub const ATTEMPTS_PER_MINUTE: u16 = 60;

#[derive(Default)]
struct IpUse {
    rows: u32,
    /// 加盐哈希后的 rid 指纹，最多 32 个
    rids: Vec<u64>,
}

#[derive(Default)]
struct NetUse {
    rows: u32,
    /// 下属各 IP 新出现的 rid 之和。同一 rid 在网段内换 IP 会重复计：
    /// 这是有意的保守近似，换来每网段固定大小的状态
    rids: u32,
}

pub struct Limiter {
    day: i64,
    salt: [u8; 32],
    ips: HashMap<u64, IpUse>,
    nets: HashMap<u64, NetUse>,
    global_rows: u32,
    minute: i64,
    reads: HashMap<u64, u16>,
    attempts: HashMap<u64, u16>,
    fill: Fill,
    salt_degraded: bool,
}

/// 随机源，失败返回 false。
pub type Fill = fn(&mut [u8]) -> bool;

fn os_random(buf: &mut [u8]) -> bool {
    getrandom::fill(buf).is_ok()
}

/// 被拒时给出建议的等待秒数。
type Limited = Result<(), i64>;

impl Limiter {
    /// 启动时必须拿到真随机盐，否则返回 None，拒绝启动。
    pub fn new(now: i64) -> Option<Self> {
        Self::with_random(now, os_random)
    }

    pub fn with_random(now: i64, fill: Fill) -> Option<Self> {
        let mut salt = [0; 32];
        fill(&mut salt).then(|| Limiter {
            day: day_of(now),
            salt,
            ips: HashMap::new(),
            nets: HashMap::new(),
            global_rows: 0,
            minute: 0,
            reads: HashMap::new(),
            attempts: HashMap::new(),
            fill,
            salt_degraded: false,
        })
    }

    /// 当日的盐是否为降级派生。
    pub fn salt_degraded(&self) -> bool {
        self.salt_degraded
    }

    /// UTC 换日时换盐清表。由定时器主动调用，请求路径上也会检查；返回是否发生了换日。
    pub fn roll(&mut self, now: i64) -> bool {
        let rolled = day_of(now) != self.day;
        if rolled {
            // 先单向派生并覆盖旧盐：随机源失败时，旧哈希仍无法用新盐重现
            self.salt = Sha256::new_with_prefix(b"kss-salt|").chain_update(self.salt).finalize().into();
            let mut fresh = [0; 32];
            self.salt_degraded = !(self.fill)(&mut fresh);
            if self.salt_degraded {
                eprintln!("limiter: random source failed, using derived salt for today");
            } else {
                self.salt = fresh;
            }
            self.day = day_of(now);
            self.ips = HashMap::new();
            self.nets = HashMap::new();
            self.reads = HashMap::new();
            self.attempts = HashMap::new();
            self.global_rows = 0;
        }
        rolled
    }

    fn key(&self, data: &[u8]) -> u64 {
        let h = Sha256::new_with_prefix(self.salt).chain_update(data).finalize();
        u64::from_be_bytes([h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]])
    }

    /// 返回（IPv4 或 IPv6 /64，/24 或 IPv6 /48）两级键。
    fn keys(&self, ip: IpAddr) -> (u64, u64) {
        match ip.to_canonical() {
            IpAddr::V4(a) => {
                let o = a.octets();
                (self.key(&o), self.key(&o[..3]))
            }
            IpAddr::V6(a) => {
                let o = a.octets();
                (self.key(&o[..8]), self.key(&o[..6]))
            }
        }
    }

    /// 写入限流。全部维度都通过才一起扣额，被拒不扣。
    pub fn write(&mut self, ip: IpAddr, rid: &[u8; 16], rows: u32, now: i64) -> Limited {
        self.roll(now);
        let rows = rows.max(1);
        let wait = (self.day + 1) * 86_400 - now;
        let (ik, nk) = self.keys(ip);
        let rk = self.key(rid);

        let iu = self.ips.get(&ik);
        let nu = self.nets.get(&nk);
        if (iu.is_none() && self.ips.len() >= MAX_KEYS)
            || (nu.is_none() && self.nets.len() >= MAX_KEYS)
        {
            return Err(wait);
        }
        let known = iu.is_some_and(|u| u.rids.contains(&rk));
        let ip_full = iu.is_some_and(|u| {
            u.rows + rows > IP_ROWS || (!known && u.rids.len() >= IP_RIDS)
        });
        let net_full =
            nu.is_some_and(|u| u.rows + rows > NET_ROWS || (!known && u.rids >= NET_RIDS));
        if ip_full || net_full || self.global_rows + rows > GLOBAL_ROWS {
            return Err(wait);
        }

        let iu = self.ips.entry(ik).or_default();
        iu.rows += rows;
        let nu = self.nets.entry(nk).or_default();
        nu.rows += rows;
        if !known {
            iu.rids.push(rk);
            nu.rids += 1;
        }
        self.global_rows += rows;
        Ok(())
    }

    fn minute_roll(&mut self, now: i64) {
        self.roll(now);
        let minute = now.div_euclid(60);
        if minute != self.minute {
            self.minute = minute;
            for table in [&mut self.reads, &mut self.attempts] {
                table.clear();
                // 尖峰过后把大表还回去
                table.shrink_to(1024);
            }
        }
    }

    /// 读取限流：固定分钟窗口。表满时放行新网段，不影响读取。
    pub fn read(&mut self, ip: IpAddr, now: i64) -> Limited {
        self.minute_roll(now);
        let (key, _) = self.keys(ip);
        window(&mut self.reads, key, READS_PER_MINUTE, true, now)
    }

    /// 上传尝试限流：只做一次哈希与查表。表满时拒绝新网段，上传可以晚点再来。
    pub fn attempt(&mut self, ip: IpAddr, now: i64) -> Limited {
        self.minute_roll(now);
        let (key, _) = self.keys(ip);
        window(&mut self.attempts, key, ATTEMPTS_PER_MINUTE, false, now)
    }
}

fn window(table: &mut HashMap<u64, u16>, key: u64, max: u16, pass_when_full: bool, now: i64) -> Limited {
    let wait = 60 - now.rem_euclid(60);
    if !table.contains_key(&key) && table.len() >= MAX_KEYS {
        return if pass_when_full { Ok(()) } else { Err(wait) };
    }
    let n = table.entry(key).or_insert(0);
    if *n >= max {
        return Err(wait);
    }
    *n += 1;
    Ok(())
}
