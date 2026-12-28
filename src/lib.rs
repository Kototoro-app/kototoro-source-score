//! Kototoro 来源质量评分服务。模块划分见设计稿 3.5。
pub mod client;
pub mod db;
pub mod http;
pub mod limit;
pub mod model;
pub mod pow;
pub mod score;
pub mod snapshot;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// 当前 Unix 秒。
pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}
