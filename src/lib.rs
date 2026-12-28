//! Kototoro 来源质量评分服务。模块划分见设计稿 3.5。
pub mod client;
pub mod db;
pub mod http;
pub mod limit;
pub mod model;
pub mod pow;
pub mod score;
pub mod snapshot;

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// HTTP 侧、写线程与定时器共享的状态位。
#[derive(Default)]
pub struct Signals {
    /// 正在退出：不再接纳写入，后台任务尽快中止
    pub stopping: AtomicBool,
    /// 写线程正在跑后台任务。只有此时 `stopping` 才会打断 SQL，已接纳的写入不受影响
    pub maintenance: AtomicBool,
    /// 逻辑清理失败或尚未补做，主表里可能还有过期伪名
    pub purge_logical_pending: AtomicBool,
    /// 逻辑删除已完成，但 WAL 尚未截断，磁盘上可能还有过期伪名
    pub purge_physical_pending: AtomicBool,
    /// 备份临时文件删不掉
    pub staging_dirty: AtomicBool,
    /// 当日限流盐由旧盐派生，而非来自随机源
    pub salt_degraded: AtomicBool,
}

impl Signals {
    pub fn stopping(&self) -> bool {
        self.stopping.load(Relaxed)
    }
    /// 需要运维关注的问题，供 `/healthz` 展示。
    pub fn issues(&self) -> Vec<&'static str> {
        [
            (&self.purge_logical_pending, "purge_logical_pending"),
            (&self.purge_physical_pending, "purge_physical_pending"),
            (&self.staging_dirty, "backup_staging_left"),
            (&self.salt_degraded, "salt_degraded"),
        ]
        .into_iter()
        .filter(|(flag, _)| flag.load(Relaxed))
        .map(|(_, name)| name)
        .collect()
    }
}

/// 当前 Unix 秒。
pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}
