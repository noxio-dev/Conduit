use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};

use crate::control::Role;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub role: Role,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_addr: Option<String>,
}

pub fn load() -> Result<Option<Config>, String> {
    let path = config_path();

    if !path.exists() {
        return Ok(None);
    }

    let contents = fs::read_to_string(&path)
        .map_err(|error| format!("failed to read {}: {error}", path.display()))?;

    let config = toml::from_str(&contents)
        .map_err(|error| format!("failed to parse {}: {error}", path.display()))?;

    Ok(Some(config))
}

pub fn save(config: &Config) -> Result<(), String> {
    let path = config_path();

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|error| format!("failed to create {}: {error}", parent.display()))?;
    }

    let contents = toml::to_string_pretty(config)
        .map_err(|error| format!("failed to serialize configuration: {error}"))?;

    fs::write(&path, contents)
        .map_err(|error| format!("failed to write {}: {error}", path.display()))
}

pub fn normalize_server_addr(input: &str) -> Result<String, String> {
    let input = input.trim();

    if input.is_empty() {
        return Err("Enter the server IP address.".to_string());
    }

    if let Ok(addr) = input.parse::<SocketAddr>() {
        return Ok(addr.to_string());
    }

    if let Ok(ip) = input.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, crate::PORT).to_string());
    }

    Err("Invalid address. Use an IP such as 192.168.1.42.".to_string())
}

pub fn log_path() -> PathBuf {
    let dir = ProjectDirs::from("io", "Conduit", "Conduit")
        .map(|dirs| dirs.config_dir().to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));

    dir.join("daemon.log")
}

fn config_path() -> PathBuf {
    let dir = ProjectDirs::from("io", "Conduit", "Conduit")
        .map(|dirs| dirs.config_dir().to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));

    dir.join("config.toml")
}
