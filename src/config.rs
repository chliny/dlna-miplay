//! TOML configuration for the bridge.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::discovery::Found;

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    /// Each entry becomes one DLNA renderer; `speakers` may contain one or more
    /// MiPlay receivers (multi-room).
    #[serde(default, alias = "speakers")]
    pub renderers: Vec<RendererConfig>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ServerConfig {
    #[serde(default = "default_bind")]
    pub bind: String,
    #[serde(default = "default_port")]
    pub base_port: u16,
    #[serde(default = "default_suffix")]
    pub name_suffix: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            base_port: default_port(),
            name_suffix: default_suffix(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RendererConfig {
    /// Renderer/group name shown by Xiaoai (used for the DLNA name).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Single speaker (legacy shorthand for one-element `speakers`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    /// One or more speaker IPv4 addresses (multi-room).
    #[serde(default)]
    pub speakers: Vec<String>,
    /// Explicit DLNA friendly name; defaults to `name + suffix`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dlna_name: Option<String>,
    /// Informational: MiPlay mDNS MAC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mac: Option<String>,
    /// Informational: MiConnect mDNS SRV port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

impl RendererConfig {
    pub fn targets(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(ip) = &self.ip {
            if !ip.trim().is_empty() {
                out.push(ip.trim().to_string());
            }
        }
        for s in &self.speakers {
            let s = s.trim();
            if !s.is_empty() && !out.iter().any(|x| x == s) {
                out.push(s.to_string());
            }
        }
        out
    }
}

fn default_bind() -> String {
    "0.0.0.0".to_string()
}
fn default_port() -> u16 {
    49152
}
fn default_suffix() -> String {
    "代理".to_string()
}

impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("read config {path}"))?;
        let cfg: Config = toml::from_str(&text).with_context(|| format!("parse config {path}"))?;
        Ok(cfg)
    }
}

/// Build a config from discovered speakers: one renderer per speaker plus an
/// aggregate "全部音箱" renderer containing every discovered speaker.
pub fn generate_from_discovered(list: &[Found]) -> Config {
    let mut cfg = Config::default();
    for f in list {
        cfg.renderers.push(RendererConfig {
            name: Some(f.name.clone()),
            ip: None,
            speakers: vec![f.ip.clone()],
            dlna_name: None,
            mac: f.mac.clone(),
            port: Some(f.port),
        });
    }
    if !list.is_empty() {
        cfg.renderers.push(RendererConfig {
            name: Some("全部音箱".to_string()),
            ip: None,
            speakers: list.iter().map(|f| f.ip.clone()).collect(),
            dlna_name: None,
            mac: None,
            port: None,
        });
    }
    cfg
}
