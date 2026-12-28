//! 轻量工作量证明（设计稿 2.3）。
use crate::model::hex;
use sha2::{Digest, Sha256};

pub const MAX_BITS: u32 = 22;

pub fn sha256(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

/// 除 nonce 外的哈希前缀状态；求解时可复用。
pub fn prefix(day: &str, rid: &str, body_hash: &[u8; 32]) -> Sha256 {
    Sha256::new_with_prefix(format!("kss1|{day}|{rid}|{}|", hex(body_hash)))
}

pub fn meets(prefix: &Sha256, nonce: &str, bits: u32) -> bool {
    let h = prefix.clone().chain_update(nonce).finalize();
    let head = u32::from_be_bytes([h[0], h[1], h[2], h[3]]);
    head.leading_zeros() >= bits
}

/// nonce 必须是 1–20 位十进制数字，难度为 0 时由调用方跳过。
pub fn verify(day: &str, rid: &str, body_hash: &[u8; 32], nonce: &str, bits: u32) -> bool {
    (1..=20).contains(&nonce.len())
        && nonce.bytes().all(|b| b.is_ascii_digit())
        && meets(&prefix(day, rid, body_hash), nonce, bits)
}
