use std::path::{Path, PathBuf};

use engine::{DiscoveryConfigArg, Discoverability, RelayConfigArg};
use serde::{Deserialize, Serialize};

/// Everything the panel can change; persisted in `<data-dir>/web.json` and
/// winning over the add-on options it overlaps with.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub download_dir: Option<PathBuf>,
    pub device_name: Option<String>,
    /// A locale code, or None to follow Home Assistant / the browser.
    pub language: Option<String>,
    pub discoverability: Discoverability,
    pub trust_new_devices: bool,
    pub pair_minutes: Option<u64>,
    pub notify_persistent: bool,
    pub notify_service: Option<String>,
    pub keep_history: bool,
    pub debug: bool,
    pub relay: RelaySettings,
    pub discovery: DiscoverySettings,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            download_dir: None,
            device_name: None,
            language: None,
            discoverability: Discoverability::PairedOnly,
            trust_new_devices: true,
            pair_minutes: None,
            notify_persistent: true,
            notify_service: None,
            keep_history: true,
            debug: false,
            relay: RelaySettings::default(),
            discovery: DiscoverySettings::default(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RelaySettings {
    /// `default`, `custom` or `disabled`, as in the app.
    pub mode: String,
    pub urls: Vec<String>,
    pub auth_token: Option<String>,
    /// `strict` or `public`: what happens when the custom relays are unreachable.
    pub fallback: String,
}

impl Default for RelaySettings {
    fn default() -> Self {
        Self { mode: "default".into(), urls: Vec::new(), auth_token: None, fallback: "public".into() }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DiscoverySettings {
    /// `default` or `custom`.
    pub mode: String,
    pub pkarr_relay_url: Option<String>,
    pub dns_origin: Option<String>,
}

impl Default for DiscoverySettings {
    fn default() -> Self {
        Self { mode: "default".into(), pkarr_relay_url: None, dns_origin: None }
    }
}

impl RelaySettings {
    pub fn arg(&self) -> Option<RelayConfigArg> {
        (self.mode != "default").then(|| RelayConfigArg {
            mode: self.mode.clone(),
            urls: self.urls.iter().map(|u| u.trim().to_string()).filter(|u| !u.is_empty()).collect(),
            auth_token: self.auth_token.clone().filter(|t| !t.trim().is_empty()),
            fallback: Some(self.fallback.clone()),
        })
    }
}

impl DiscoverySettings {
    pub fn arg(&self) -> Option<DiscoveryConfigArg> {
        (self.mode != "default").then(|| DiscoveryConfigArg {
            mode: self.mode.clone(),
            pkarr_relay_url: self.pkarr_relay_url.clone().filter(|u| !u.trim().is_empty()),
            dns_origin: self.dns_origin.clone().filter(|o| !o.trim().is_empty()),
        })
    }
}

pub fn path(data_dir: &Path) -> PathBuf {
    data_dir.join("web.json")
}

pub fn load(data_dir: &Path) -> Settings {
    std::fs::read(path(data_dir))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

pub fn save(data_dir: &Path, settings: &Settings) -> anyhow::Result<()> {
    std::fs::write(path(data_dir), serde_json::to_vec_pretty(settings)?)?;
    Ok(())
}
