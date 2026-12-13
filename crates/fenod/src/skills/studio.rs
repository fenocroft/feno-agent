use anyhow::{Context, Result, bail, ensure};
use feno_protocol::skills::SkillManifest;
use rustix::{
    fs::{self as unix, AtFlags, FileType, Mode, OFlags},
    io::Errno,
};
use std::{
    collections::BTreeMap,
    ffi::CStr,
    fs::File,
    io::{Read, Write},
    os::fd::AsFd,
    path::Path,
};

pub(super) type Files = BTreeMap<String, String>;

const MAX_FILE: usize = 32 * 1024;
const MAX_PACK: usize = 128 * 1024;
const MAX_FILES: usize = 128;
const DIR_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

pub(super) fn open_root(base: &Path, dirs: &[&str], create: bool) -> Result<File> {
    let mut dir = File::from(unix::open(base, DIR_FLAGS, Mode::empty())?);
    for name in dirs {
        if create {
            match unix::mkdirat(&dir, *name, Mode::from_bits_truncate(0o755)) {
                Ok(()) | Err(Errno::EXIST) => {}
                Err(err) => return Err(err.into()),
            }
        }
        dir = File::from(unix::openat(&dir, *name, DIR_FLAGS, Mode::empty())?);
    }
    Ok(dir)
}

pub(super) fn read_regular(dir: &impl AsFd, name: &str, max: usize) -> Result<String> {
    let fd = unix::openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    let stat = unix::fstat(&fd)?;
    ensure!(
        FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile && stat.st_nlink == 1,
        "expected a regular file without hard links"
    );
    let mut bytes = Vec::new();
    File::from(fd)
        .take((max + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= max, "file exceeds {max} bytes");
    Ok(String::from_utf8(bytes)?)
}

pub(super) fn valid_support_path(path: &str) -> bool {
    path.len() <= 512
        && (path.starts_with("scripts/") || path.starts_with("references/"))
        && path.split('/').count() <= 8
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && !path.chars().any(|c| c.is_control() || c == '\\')
}

pub(super) fn parse(raw: &str) -> Result<(SkillManifest, &str)> {
    let (delimiter, remainder) = raw.split_once('\n').context("missing skill frontmatter")?;
    let delimiter = delimiter.trim_end();
    ensure!(
        matches!(delimiter, "---" | "+++"),
        "SKILL.md requires YAML or TOML frontmatter"
    );
    let mut offset = 0;
    for line in remainder.split_inclusive('\n') {
        if line.trim_end() == delimiter {
            let header = &remainder[..offset];
            let manifest = if delimiter == "+++" {
                toml::from_str(header)?
            } else {
                serde_yaml::from_str(header)?
            };
            return Ok((manifest, &remainder[offset + line.len()..]));
        }
        offset += line.len();
    }
    bail!("unterminated SKILL.md frontmatter")
}

pub(super) fn token_counts(manifest: &SkillManifest, body: &str) -> (usize, usize) {
    // Keep this byte-based budget consistent with the WP-21 catalog builder.
    (
        (manifest.name.len() + manifest.description.len() + 14).div_ceil(4),
        body.trim().len().div_ceil(4),
    )
}

fn check_size(raw: &str, files: &Files) -> Result<()> {
    ensure!(
        files.len() < MAX_FILES
            && raw.len() <= MAX_FILE
            && files.values().all(|text| text.len() <= MAX_FILE)
            && raw.len() + files.values().map(String::len).sum::<usize>() <= MAX_PACK,
        "skill pack exceeds file count or byte limits"
    );
    Ok(())
}

pub(super) fn validate(slug: &str, raw: &str, files: &Files) -> Result<()> {
    ensure!(crate::skills::valid_slug(slug), "invalid skill slug");
    check_size(raw, files)?;
    let (manifest, body) = parse(raw)?;
    ensure!(
        manifest.name == slug,
        "frontmatter name must match the skill slug"
    );
    ensure!(
        !manifest.description.trim().is_empty()
            && manifest.description.chars().count() <= 160
            && !manifest.description.contains(['\n', '\r', '<', '>']),
        "skill description must be a single line of 1 to 160 characters without markup"
    );
    ensure!(!body.trim().is_empty(), "skill body must not be empty");
    ensure!(
        token_counts(&manifest, body).1 <= 2500,
        "skill body exceeds 2500 tokens"
    );
    for path in files.keys() {
        ensure!(
            valid_support_path(path) || matches!(path.as_str(), "README.md" | "LICENSE"),
            "invalid skill support path '{path}'"
        );
        ensure!(
            !Path::new(path).ancestors().skip(1).any(|ancestor| ancestor
                .to_str()
                .is_some_and(|ancestor| files.contains_key(ancestor))),
            "conflicting skill file and directory '{path}'"
        );
    }
    Ok(())
}

fn read_support(
    dir: &impl AsFd,
    prefix: &str,
    files: &mut Files,
    remaining: &mut usize,
    entries: &mut usize,
) -> Result<()> {
    for entry in unix::Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_str()?;
        if matches!(name, "." | "..") {
            continue;
        }
        *entries = entries
            .checked_sub(1)
            .context("too many skill tree entries")?;
        let path = format!("{prefix}/{name}");
        ensure!(
            valid_support_path(&path),
            "invalid skill support path '{path}'"
        );
        let stat = unix::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
            let child = unix::openat(dir, name, DIR_FLAGS, Mode::empty())?;
            read_support(&child, &path, files, remaining, entries)?;
        } else {
            ensure!(files.len() + 1 < MAX_FILES, "too many skill support files");
            let text = read_regular(dir, name, MAX_FILE.min(*remaining))?;
            *remaining -= text.len();
            files.insert(path, text);
        }
    }
    Ok(())
}

pub(super) fn read(root: &File, slug: &str) -> Result<(String, Files)> {
    ensure!(crate::skills::valid_slug(slug), "invalid skill slug");
    let dir = unix::openat(root, slug, DIR_FLAGS, Mode::empty())?;
    let raw = read_regular(&dir, "SKILL.md", MAX_FILE)?;
    let mut files = BTreeMap::new();
    let mut entries = 1024;
    let mut remaining = MAX_PACK - raw.len();
    for kind in ["scripts", "references"] {
        match unix::openat(&dir, kind, DIR_FLAGS, Mode::empty()) {
            Ok(child) => read_support(&child, kind, &mut files, &mut remaining, &mut entries)?,
            Err(Errno::NOENT) => {}
            Err(err) => return Err(err.into()),
        }
    }
    for name in ["README.md", "LICENSE"] {
        match read_regular(&dir, name, MAX_FILE.min(remaining)) {
            Ok(content) => {
                remaining -= content.len();
                files.insert(name.into(), content);
            }
            Err(error) if error.downcast_ref::<Errno>() == Some(&Errno::NOENT) => {}
            Err(error) => return Err(error),
        }
    }
    Ok((raw, files))
}

enum Rename {
    NoReplace,
    Exchange,
}

fn rename(root: &File, source: &str, target: &str, op: Rename) -> rustix::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let flags = match op {
            Rename::NoReplace => unix::RenameFlags::NOREPLACE,
            Rename::Exchange => unix::RenameFlags::EXCHANGE,
        };
        unix::renameat_with(root, source, root, target, flags)
    }
    #[cfg(target_os = "macos")]
    {
        use std::{ffi::CString, os::fd::AsRawFd};
        let source = CString::new(source).map_err(|_| Errno::INVAL)?;
        let target = CString::new(target).map_err(|_| Errno::INVAL)?;
        let flags = match op {
            Rename::NoReplace => libc::RENAME_EXCL,
            Rename::Exchange => libc::RENAME_SWAP,
        };
        // The file descriptor and both C strings outlive this call.
        let status = unsafe {
            libc::renameatx_np(
                root.as_raw_fd(),
                source.as_ptr(),
                root.as_raw_fd(),
                target.as_ptr(),
                flags,
            )
        };
        if status == 0 {
            Ok(())
        } else {
            Err(Errno::last_os_error())
        }
    }
}

fn remove_tree(dir: &impl AsFd, name: &CStr, depth: usize) -> rustix::io::Result<()> {
    if depth > 64 {
        return Err(Errno::NAMETOOLONG);
    }
    match unix::openat(dir, name, DIR_FLAGS, Mode::empty()) {
        Ok(child) => {
            for entry in unix::Dir::read_from(&child)? {
                let entry = entry?;
                let name = entry.file_name();
                if !matches!(name.to_bytes(), b"." | b"..") {
                    remove_tree(&child, name, depth + 1)?;
                }
            }
            unix::unlinkat(dir, name, AtFlags::REMOVEDIR)
        }
        Err(Errno::NOTDIR | Errno::LOOP) => unix::unlinkat(dir, name, AtFlags::empty()),
        Err(err) => Err(err),
    }
}

struct Staging<'a> {
    root: &'a File,
    name: std::ffi::CString,
}

impl Drop for Staging<'_> {
    fn drop(&mut self) {
        match remove_tree(self.root, &self.name, 0) {
            Ok(()) | Err(Errno::NOENT) => {}
            Err(error) => tracing::warn!(%error, "failed cleaning up staged skill files"),
        }
    }
}

fn write_file(dir: &impl AsFd, path: &str, body: &str) -> Result<()> {
    let mut dir = dir.as_fd().try_clone_to_owned()?;
    let mut parts = path.split('/').peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            let mode = if path.starts_with("scripts/") {
                0o755
            } else {
                0o644
            };
            let fd = unix::openat(
                &dir,
                part,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
                Mode::from_bits_truncate(mode),
            )?;
            let mut file = File::from(fd);
            file.write_all(body.as_bytes())?;
            file.sync_all()?;
            break;
        }
        match unix::mkdirat(&dir, part, Mode::from_bits_truncate(0o755)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(err) => return Err(err.into()),
        }
        dir = unix::openat(&dir, part, DIR_FLAGS, Mode::empty())?;
    }
    Ok(())
}

pub(super) fn publish(
    root: &File,
    slug: &str,
    raw: &str,
    files: &Files,
    replace: bool,
) -> Result<()> {
    validate(slug, raw, files)?;
    publish_pack(root, slug, raw, files, replace)
}

pub(super) fn readonly_snapshot(
    root: &File,
    slug: &str,
    script: &str,
) -> Result<tempfile::TempDir> {
    let (raw, files) = read(root, slug)?;
    check_size(&raw, &files)?;
    let (manifest, _) = parse(&raw)?;
    ensure!(manifest.name == slug, "skill name changed on disk");
    ensure!(
        manifest
            .allowed_modes
            .contains(&feno_protocol::RunMode::Readonly),
        "skill does not allow readonly mode"
    );
    ensure!(files.contains_key(script), "skill script not found");

    // Existing packs can have older frontmatter or token budgets. Testing them
    // copies only the bounded, regular files returned by the skill tree reader.
    let snapshot = tempfile::tempdir()?;
    let dir = open_root(snapshot.path(), &[], false)?;
    publish_pack(&dir, slug, &raw, &files, false)?;
    Ok(snapshot)
}

fn publish_pack(root: &File, slug: &str, raw: &str, files: &Files, replace: bool) -> Result<()> {
    let name = format!(".studio-{}", ulid::Ulid::new());
    unix::mkdirat(root, name.as_str(), Mode::from_bits_truncate(0o755))?;
    let _staging = Staging {
        root,
        name: std::ffi::CString::new(name.as_str())?,
    };
    let dir = unix::openat(root, name.as_str(), DIR_FLAGS, Mode::empty())?;
    write_file(&dir, "SKILL.md", raw)?;
    for (path, text) in files {
        write_file(&dir, path, text)?;
    }
    match rename(root, &name, slug, Rename::NoReplace) {
        Err(Errno::EXIST) if replace => {
            // Never replace a symlink or a non-skill directory target.
            let existing = unix::openat(root, slug, DIR_FLAGS, Mode::empty())?;
            read_regular(&existing, "SKILL.md", MAX_FILE)?;
            for entry in unix::Dir::read_from(&existing)? {
                let entry = entry?;
                ensure!(
                    matches!(
                        entry.file_name().to_bytes(),
                        b"." | b".."
                            | b"SKILL.md"
                            | b"README.md"
                            | b"LICENSE"
                            | b"scripts"
                            | b"references"
                    ),
                    "skill directory contains an unsupported file: {}",
                    entry.file_name().to_string_lossy(),
                );
            }
            rename(root, &name, slug, Rename::Exchange)?;
        }
        outcome => outcome?,
    }
    Ok(())
}

pub(super) fn delete(root: &File, slug: &str) -> Result<()> {
    ensure!(crate::skills::valid_slug(slug), "invalid skill slug");
    let dir = unix::openat(root, slug, DIR_FLAGS, Mode::empty())?;
    read_regular(&dir, "SKILL.md", MAX_FILE)?;
    let name = format!(".studio-{}", ulid::Ulid::new());
    rename(root, slug, &name, Rename::NoReplace)?;
    let _staging = Staging {
        root,
        name: std::ffi::CString::new(name)?,
    };
    Ok(())
}
