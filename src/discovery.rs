//! Discover MiPlay speakers on the LAN via mDNS and print their identity.

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::time::Duration;

use anyhow::Result;
use base64::Engine;
use serde::Serialize;

use cozyting_core::discovery::{self, Speaker};

#[derive(Debug, Clone, Serialize)]
pub struct Found {
    pub name: String,
    pub ip: String,
    pub port: u16,
    pub mac: Option<String>,
    pub model: Option<String>,
    pub version: Option<String>,
    pub miplay: bool,
}

pub fn discover(secs: u64) -> Result<Vec<Found>> {
    let list = discovery::browse(Ipv4Addr::UNSPECIFIED, Duration::from_secs(secs.max(1)))?;
    // A speaker may publish both _mi-connect and _lyra records; keep the one
    // that carries the MAC and MiPlay capability for each IP.
    let mut best: BTreeMap<String, Speaker> = BTreeMap::new();
    for s in list {
        let Some(ip) = s.ipv4 else { continue };
        let key = ip.to_string();
        let rank = |x: &Speaker| {
            (
                x.txt.contains_key("mac"),
                x.advertises_miplay(),
                x.is_mi_connect(),
            )
        };
        match best.get(&key) {
            Some(old) if rank(&s) <= rank(old) => {}
            _ => {
                best.insert(key, s);
            }
        }
    }
    let mut out: Vec<Found> = best
        .into_iter()
        .map(|(ip, s)| Found {
            name: s.display_name().trim().to_string(),
            ip,
            port: s.srv_port.unwrap_or(discovery::CONTROL_PORT),
            mac: s.txt.get("mac").and_then(|v| decode_mac(v)),
            model: s.model(),
            version: s.txt.get("version").cloned(),
            miplay: s.advertises_miplay(),
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

pub fn find_by_ip(ip: Ipv4Addr, secs: u64) -> Result<Option<Found>> {
    Ok(discover(secs)?.into_iter().find(|f| f.ip == ip.to_string()))
}

pub fn print_table(list: &[Found]) {
    if list.is_empty() {
        println!("no MiPlay speaker found");
        return;
    }
    let name_w = list.iter().map(|f| display_width(&f.name)).max().unwrap_or(0).max(4);
    let model_w = list
        .iter()
        .map(|f| display_width(f.model.as_deref().unwrap_or("-")))
        .max()
        .unwrap_or(0)
        .max(5);
    println!(
        "{}  {:<15}  {:<5}  {:<17}  {}  MIPLAY",
        pad("NAME", name_w),
        "IP",
        "PORT",
        "MAC",
        pad("MODEL", model_w)
    );
    for f in list {
        println!(
            "{}  {:<15}  {:<5}  {:<17}  {}  {}",
            pad(&f.name, name_w),
            f.ip,
            f.port,
            f.mac.clone().unwrap_or_else(|| "-".into()),
            pad(f.model.as_deref().unwrap_or("-"), model_w),
            if f.miplay { "yes" } else { "no" }
        );
    }
}

/// `{:<width$}` 按字符数补齐，中文名会错位，因此按显示宽度手动补空格。
fn pad(s: &str, width: usize) -> String {
    let w = display_width(s);
    format!("{s}{}", " ".repeat(width.saturating_sub(w)))
}

fn display_width(s: &str) -> usize {
    s.chars().map(|c| if c.is_ascii() { 1 } else { 2 }).sum()
}

fn decode_mac(b64: &str) -> Option<String> {
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64.trim()).ok()?;
    if bytes.len() != 6 {
        return None;
    }
    Some(
        bytes
            .iter()
            .map(|b| format!("{:02X}", b))
            .collect::<Vec<_>>()
            .join(":"),
    )
}

/// Best-effort speaker name for a config entry that omitted `name`.
pub fn name_for_ip(ip: Ipv4Addr, secs: u64) -> Option<String> {
    find_by_ip(ip, secs).ok().flatten().map(|f| f.name)
}

#[allow(dead_code)]
pub fn raw_speakers(secs: u64) -> Result<Vec<Speaker>> {
    Ok(discovery::browse(Ipv4Addr::UNSPECIFIED, Duration::from_secs(secs.max(1)))?)
}
