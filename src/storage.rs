//! Free-space protection for the download filesystem. Never deletes files.
use std::{path::{Path, PathBuf}, sync::OnceLock, time::Duration};

use anyhow::{Context, Result};
use librqbit::api::Api;
use serde::Serialize;

static POLICY: OnceLock<Policy> = OnceLock::new();

pub struct Policy {
    path: PathBuf,
    reserve: u64,
}

#[derive(Debug, Serialize)]
pub struct SpaceStatus {
    pub available_bytes: u64,
    pub reserve_bytes: u64,
    pub writes_allowed: bool,
}

impl Policy {
    pub fn from_env(path: PathBuf) -> Result<Self> {
        let reserve = match std::env::var("TORRSERVER_RS_MIN_FREE_BYTES") {
            Ok(v) => v.parse::<u64>().context("invalid TORRSERVER_RS_MIN_FREE_BYTES")?,
            Err(std::env::VarError::NotPresent) => 1024 * 1024 * 1024,
            Err(e) => return Err(e.into()),
        };
        Ok(Self { path, reserve })
    }

    pub fn status(&self) -> Result<SpaceStatus> {
        let available = available_bytes(&self.path)?;
        Ok(SpaceStatus {
            available_bytes: available,
            reserve_bytes: self.reserve,
            writes_allowed: available > self.reserve,
        })
    }
}

/// Install once before starting the server.
pub fn install(policy: Policy) -> Result<()> {
    POLICY.set(policy).map_err(|_| anyhow::anyhow!("storage policy already installed"))
}

pub fn status() -> Result<SpaceStatus> {
    POLICY.get().context("storage policy not configured")?.status()
}

/// Library callers without an installed policy retain their existing behavior.
pub fn write_allowed() -> bool {
    POLICY.get().is_none_or(|p| p.status().is_ok_and(|s| s.writes_allowed))
}

#[cfg(unix)]
fn available_bytes(path: &Path) -> Result<u64> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt, mem::MaybeUninit};
    let path = CString::new(path.as_os_str().as_bytes()).context("invalid storage path")?;
    let mut result = MaybeUninit::<libc::statvfs>::uninit();
    // statvfs initializes result on success.
    if unsafe { libc::statvfs(path.as_ptr(), result.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let result = unsafe { result.assume_init() };
    Ok((result.f_bavail as u64).saturating_mul(result.f_frsize as u64))
}

#[cfg(windows)]
fn available_bytes(path: &Path) -> Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(path: *const u16, available: *mut u64, total: *mut u64, free: *mut u64) -> i32;
    }
    let path: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut available = 0;
    if unsafe { GetDiskFreeSpaceExW(path.as_ptr(), &mut available, std::ptr::null_mut(), std::ptr::null_mut()) } == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(available)
}

#[cfg(not(any(unix, windows)))]
fn available_bytes(_: &Path) -> Result<u64> {
    anyhow::bail!("free-space monitoring is unsupported on this platform")
}

/// Pause live torrents when the reserve is reached or the filesystem cannot be
/// queried. Paused torrents are never resumed automatically.
pub fn monitor(api: Api) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            if write_allowed() { continue; }
            for item in api.api_torrent_list().torrents {
                if let Ok(id) = librqbit::api::TorrentIdOrHash::parse(&item.info_hash) {
                    if let Ok(handle) = api.mgr_handle(id) {
                        if handle.stats().state.to_string() == "live" {
                            if let Err(error) = api.api_torrent_action_pause(id).await {
                                tracing::warn!(%error, "could not pause torrent under storage pressure");
                            }
                        }
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reserve_boundary_and_missing_path() {
        let path = std::env::temp_dir();
        let free = available_bytes(&path).unwrap();
        assert!(free > 0);
        let policy = Policy { path, reserve: u64::MAX };
        assert!(!policy.status().unwrap().writes_allowed);
        let missing = Policy { path: std::env::temp_dir().join(format!("aleks-missing-{}", std::process::id())).join("missing"), reserve: 0 };
        assert!(missing.status().is_err());
    }
}
