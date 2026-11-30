//! One DLNA renderer backed by one MiPlay speaker.

use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::player::Player;

#[derive(Default)]
pub struct Subs {
    pub avt: Vec<Sub>,
    pub rc: Vec<Sub>,
    pub cm: Vec<Sub>,
}

pub struct Sub {
    pub sid: String,
    pub callback: String,
    pub seq: u32,
    /// 订阅到期时刻；NOTIFY 前清理过期项，避免离网控制端永久累积。
    pub expires: Instant,
}

#[derive(Clone)]
pub struct Device {
    pub targets: Vec<Ipv4Addr>,
    #[allow(dead_code)]
    pub name: String,
    pub dlna_name: String,
    pub udn: String,
    pub http_port: u16,
    pub player: Player,
    pub subs: Arc<Mutex<Subs>>,
}
