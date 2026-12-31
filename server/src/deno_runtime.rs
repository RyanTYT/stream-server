//! BetterStremio extension: managed deno runtime for yt-dlp YouTube extraction.
//! Locates (and, when necessary, downloads) the `deno` JavaScript runtime
//! that yt-dlp uses to solve YouTube's JS challenges.
//!
//! yt-dlp 2026.x requires a supported JS runtime for complete YouTube
//! extraction. Without one it omits progressive formats and can hand out
//! adaptive URLs that later fail with HTTP 403. The server therefore treats
//! deno like yt-dlp itself: a refreshable tool stored next to the other managed
//! binaries rather than something the host must happen to have on PATH.

use anyhow::{Context, Result, anyhow};
use once_cell::sync::Lazy;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;
use tracing::{info, warn};

/// Overrides discovery entirely; intended for packagers who ship their own copy.
const PATH_OVERRIDE_ENV: &str = "STREMIO_DENO_PATH";

/// Deno updates far less frequently than yt-dlp; a monthly refresh is enough
/// to pick up new releases without re-downloading on every trailer hover.
const REFRESH_AFTER: Duration = Duration::from_secs(30 * 24 * 60 * 60);

const RELEASE_BASE: &str = "https://github.com/denoland/deno/releases/latest/download";

static RESOLVE_LOCK: Lazy<Mutex<Option<PathBuf>>> = Lazy::new(|| Mutex::new(None));

/// Returns a path to a usable `deno`, downloading it if there is no copy yet.
pub async fn resolve(config_dir: &Path) -> Result<PathBuf> {
    let mut cached = RESOLVE_LOCK.lock().await;
    if let Some(path) = cached.as_ref()
        && path.exists()
    {
        return Ok(path.clone());
    }

    let resolved = discover(config_dir).await?;
    *cached = Some(resolved.clone());
    Ok(resolved)
}

async fn discover(config_dir: &Path) -> Result<PathBuf> {
    if let Some(path) = env_override() {
        info!(path = %path.display(), "using deno from {PATH_OVERRIDE_ENV}");
        return Ok(path);
    }

    let managed = managed_path(config_dir)?;
    if managed.exists() {
        if is_stale(&managed) {
            info!(path = %managed.display(), "managed deno is stale, refreshing");
            if let Err(error) = download(&managed).await {
                warn!(%error, "could not refresh deno, keeping the existing copy");
            }
        }
        return Ok(managed);
    }

    if let Some(path) = on_path() {
        info!(path = %path.display(), "using deno from PATH");
        return Ok(path);
    }

    info!(path = %managed.display(), "deno not found, downloading");
    download(&managed).await?;
    Ok(managed)
}

fn env_override() -> Option<PathBuf> {
    let raw = std::env::var_os(PATH_OVERRIDE_ENV)?;
    let path = PathBuf::from(raw);
    path.exists().then_some(path)
}

fn on_path() -> Option<PathBuf> {
    let name = if cfg!(windows) { "deno.exe" } else { "deno" };
    let paths = std::env::var_os("PATH")?;
    std::env::split_paths(&paths)
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
}

fn is_stale(path: &Path) -> bool {
    let Ok(modified) = path.metadata().and_then(|meta| meta.modified()) else {
        return false;
    };
    SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|age| age > REFRESH_AFTER)
}

fn managed_path(config_dir: &Path) -> Result<PathBuf> {
    let file_name = if cfg!(windows) { "deno.exe" } else { "deno" };

    let mut candidates = vec![config_dir.join("tools")];
    if let Some(data_dir) = dirs::data_local_dir() {
        candidates.push(data_dir.join("stremio-server").join("tools"));
    }
    if let Some(cache_dir) = dirs::cache_dir() {
        candidates.push(cache_dir.join("stremio-server").join("tools"));
    }
    candidates.push(std::env::temp_dir().join("stremio-server").join("tools"));

    for dir in &candidates {
        let candidate = dir.join(file_name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }

    let mut failures = Vec::new();
    for dir in &candidates {
        match std::fs::create_dir_all(dir) {
            Ok(()) => return Ok(dir.join(file_name)),
            Err(error) => failures.push(format!("{} ({error})", dir.display())),
        }
    }

    Err(anyhow!(
        "no writable directory for deno. Tried: {}",
        failures.join(", ")
    ))
}

fn asset_name() -> Result<&'static str> {
    Ok(match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "deno-x86_64-unknown-linux-gnu.zip",
        ("linux", "aarch64") => "deno-aarch64-unknown-linux-gnu.zip",
        ("macos", "x86_64") => "deno-x86_64-apple-darwin.zip",
        ("macos", "aarch64") => "deno-aarch64-apple-darwin.zip",
        ("windows", "x86_64") => "deno-x86_64-pc-windows-msvc.zip",
        ("windows", "aarch64") => "deno-aarch64-pc-windows-msvc.zip",
        (os, arch) => {
            return Err(anyhow!(
                "no prebuilt deno for {os}/{arch}; install deno and set {PATH_OVERRIDE_ENV}"
            ));
        }
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn parse_checksum(text: &str) -> Option<&str> {
    text.split_whitespace()
        .next()
        .filter(|value| value.len() == 64 && value.chars().all(|c| c.is_ascii_hexdigit()))
}

async fn download(target: &Path) -> Result<()> {
    let asset = asset_name()?;
    let url = format!("{RELEASE_BASE}/{asset}");
    let checksum_url = format!("{url}.sha256sum");

    info!(%url, "downloading deno");
    let expected = reqwest::get(&checksum_url)
        .await
        .with_context(|| format!("could not reach {checksum_url}"))?
        .error_for_status()
        .with_context(|| format!("unexpected response from {checksum_url}"))?
        .text()
        .await
        .context("could not read deno checksum")?;
    let expected = parse_checksum(&expected)
        .context("deno checksum file did not contain a SHA-256 digest")?
        .to_ascii_lowercase();

    let response = reqwest::get(&url)
        .await
        .with_context(|| format!("could not reach {url}"))?
        .error_for_status()
        .with_context(|| format!("unexpected response from {url}"))?;
    let bytes = response.bytes().await.context("could not read deno archive")?;

    let actual = sha256_hex(&bytes);
    if actual != expected {
        return Err(anyhow!(
            "deno checksum mismatch: expected {expected}, got {actual}"
        ));
    }

    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let file_name = target
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "deno".to_owned());
    let staging = target.with_extension("partial");
    {
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes.as_ref()))
            .context("deno release was not a valid zip archive")?;
        let mut extracted = false;
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index)?;
            if entry.is_dir() {
                continue;
            }
            let entry_name = entry
                .enclosed_name()
                .and_then(|path| path.file_name().map(|name| name.to_owned()));
            let is_binary = entry_name
                .as_deref()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name == file_name || name == "deno" || name == "deno.exe");
            if !is_binary {
                continue;
            }
            let mut output = std::fs::File::create(&staging)
                .with_context(|| format!("could not create {}", staging.display()))?;
            std::io::copy(&mut entry, &mut output)?;
            extracted = true;
            break;
        }
        if !extracted {
            return Err(anyhow!("deno archive did not contain a deno binary"));
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o755))?;
    }

    std::fs::rename(&staging, target)
        .with_context(|| format!("could not install {}", target.display()))?;

    info!(path = %target.display(), bytes = bytes.len(), "deno installed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_is_known_for_the_host_platform() {
        assert!(asset_name().is_ok());
    }

    #[test]
    fn managed_path_prefers_the_config_dir() {
        let temp = tempfile::tempdir().unwrap();
        let path = managed_path(temp.path()).unwrap();
        assert_eq!(path.parent().unwrap(), temp.path().join("tools"));
    }

    #[test]
    fn a_missing_binary_is_not_treated_as_stale() {
        assert!(!is_stale(Path::new("does-not-exist")));
    }

    #[test]
    fn parses_release_checksum_line() {
        let line = "ca251cc3a3e5372d6e3e45fe897f618b85b810996d23397d5c07c2581e7d0b85  deno-zip";
        assert_eq!(
            parse_checksum(line),
            Some("ca251cc3a3e5372d6e3e45fe897f618b85b810996d23397d5c07c2581e7d0b85")
        );
        assert_eq!(parse_checksum("not-a-checksum"), None);
    }
}
