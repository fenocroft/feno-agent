use anyhow::{Result, anyhow, ensure};
use feno_protocol::paths::{PlatformPaths, user_id};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{ErrorKind, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::Path,
    time::UNIX_EPOCH,
};

const MAX_FILE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct SecretFile {
    pub values: BTreeMap<String, String>,
    pub updated_at: Option<i64>,
}

pub(crate) fn valid_key(key: &str) -> bool {
    (3..=64).contains(&key.len())
        && key.as_bytes()[0].is_ascii_uppercase()
        && key
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

pub(crate) fn valid_value(value: &str) -> bool {
    !value.contains(['\r', '\n', '\0'])
}

pub(crate) fn resolve_value(secrets: &BTreeMap<String, String>, key: &str) -> Option<String> {
    let trimmed = key.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(val) = secrets.get(trimmed) {
        let v = val.trim();
        if !v.is_empty() {
            return Some(v.to_string());
        }
    }
    std::env::var(trimmed)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

pub(crate) fn read(path: &Path) -> Result<SecretFile> {
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(SecretFile::default()),
        Err(err) => return Err(err.into()),
    };
    let meta = file.metadata()?;
    ensure!(
        meta.is_file() && meta.uid() == user_id() && meta.mode() & 0o777 == 0o600,
        "secrets.env must be a regular file owned by the daemon user with mode 0600"
    );
    let mut raw = String::new();
    file.take(MAX_FILE_BYTES as u64 + 1)
        .read_to_string(&mut raw)?;
    ensure!(
        raw.len() <= MAX_FILE_BYTES,
        "secrets.env exceeds size limit"
    );
    let mut values = BTreeMap::new();
    // This is a literal KEY=value file. It is never sourced or interpolated.
    for line in raw.lines() {
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .filter(|(key, value)| valid_key(key) && valid_value(value))
            .ok_or_else(|| anyhow!("invalid entry in secrets.env"))?;
        ensure!(
            values.insert(key.to_owned(), value.to_owned()).is_none(),
            "duplicate entry in secrets.env"
        );
    }
    let updated_at = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok());
    Ok(SecretFile { values, updated_at })
}

pub(crate) fn write(path: &Path, values: &BTreeMap<String, String>) -> Result<()> {
    let bytes: usize = values.iter().map(|(k, v)| k.len() + v.len() + 2).sum();
    ensure!(bytes <= MAX_FILE_BYTES, "secrets.env exceeds size limit");
    let dir = path
        .parent()
        .ok_or_else(|| anyhow!("secrets.env has no parent"))?;
    PlatformPaths::ensure_private_dir(dir)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    for (key, value) in values {
        writeln!(temp, "{key}={value}")?;
    }
    temp.as_file().sync_all()?;
    temp.persist(path).map_err(|err| err.error)?;
    if fs::File::open(dir).and_then(|dir| dir.sync_all()).is_err() {
        tracing::warn!("Could not sync secrets.env parent directory");
    }
    Ok(())
}
