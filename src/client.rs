//! 参考客户端：伪名、PoW 求解与极简 HTTP/1.1 客户端。只供测试与压测使用，服务端不调用。
use crate::pow;
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Read, Result, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// 设计稿 1.4 的按日伪名：HMAC-SHA256 前 16 字节。
pub fn rid(secret: &[u8; 32], day: &str) -> String {
    let pad = |x: u8| {
        let mut k = [x; 64];
        k.iter_mut().zip(secret).for_each(|(p, s)| *p ^= s);
        Sha256::new_with_prefix(k)
    };
    let inner = pad(0x36).chain_update("kototoro-source-score/v1|").chain_update(day).finalize();
    crate::model::hex(&pad(0x5c).chain_update(inner).finalize()[..16])
}

/// 从 0 起的最小解。
pub fn solve(day: &str, rid: &str, body: &[u8], bits: u32) -> u64 {
    let prefix = pow::prefix(day, rid, &pow::sha256(body));
    (0u64..).find(|n| pow::meets(&prefix, &n.to_string(), bits)).unwrap_or(0)
}

pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// 一条长连接。
pub struct Client {
    stream: BufReader<TcpStream>,
}

impl Client {
    pub fn connect(addr: SocketAddr) -> Result<Self> {
        let s = TcpStream::connect(addr)?;
        s.set_nodelay(true)?;
        s.set_read_timeout(Some(Duration::from_secs(30)))?;
        Ok(Client { stream: BufReader::new(s) })
    }

    pub fn send(&mut self, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Result<Response> {
        let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nUser-Agent: kototoro-score/1\r\n");
        for (k, v) in headers {
            req += &format!("{k}: {v}\r\n");
        }
        if method == "POST" {
            req += &format!("Content-Length: {}\r\n", body.len());
        }
        req += "\r\n";
        let mut buf = req.into_bytes();
        buf.extend_from_slice(body);
        self.stream.get_mut().write_all(&buf)?;
        self.receive()
    }

    fn receive(&mut self) -> Result<Response> {
        let bad = |m| std::io::Error::new(std::io::ErrorKind::InvalidData, m);
        let mut line = String::new();
        if self.stream.read_line(&mut line)? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let status = line.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or(bad("status"))?;
        let mut headers = Vec::new();
        let mut len = 0;
        loop {
            line.clear();
            if self.stream.read_line(&mut line)? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            let Some((k, v)) = line.trim_end().split_once(':') else { break };
            let (k, v) = (k.to_ascii_lowercase(), v.trim().to_owned());
            if k == "content-length" {
                len = v.parse().map_err(|_| bad("content-length"))?;
            }
            headers.push((k, v));
        }
        let mut body = vec![0; if status == 304 { 0 } else { len }];
        self.stream.read_exact(&mut body)?;
        Ok(Response { status, headers, body })
    }
}
