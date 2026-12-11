use crate::HearthResult;
use std::path::{Path, PathBuf};
use ulid::Ulid;

pub const MAX_INLINE_BYTES: usize = 12 * 1024;
pub const HEAD_BYTES: usize = 4 * 1024;
pub const TAIL_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone)]
pub struct TruncatedOutput {
    pub text: String,
    pub artifact_path: PathBuf,
    pub was_truncated: bool,
}

/// Sanitizes an arbitrary `call_id` into a safe single-component filename stem,
/// generating a fresh ULID if `call_id` is absent or empty after sanitization.
pub fn sanitize_call_id(call_id: Option<&str>) -> String {
    if let Some(raw) = call_id {
        let mut cleaned = String::with_capacity(raw.len().min(128));
        for ch in raw.chars() {
            if cleaned.len() >= 128 {
                break;
            }
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                cleaned.push(ch);
            } else {
                cleaned.push('_');
            }
        }
        let trimmed = cleaned.trim_matches(['.', '_']);
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    Ulid::new().to_string()
}

/// Persists full raw tool output to `{artifact_dir}/{call_id}.log` and applies the 12 KiB
/// head (4 KiB) + tail (8 KiB) UTF-8-safe truncation policy.
pub async fn persist_and_truncate(
    artifact_dir: &Path,
    call_id: Option<&str>,
    raw_output: &str,
    avoid_clobber_path: Option<&Path>,
) -> HearthResult<TruncatedOutput> {
    tokio::fs::create_dir_all(artifact_dir).await?;

    let safe_id = sanitize_call_id(call_id);
    let mut artifact_path = artifact_dir.join(format!("{safe_id}.log"));
    if let Some(avoid) = avoid_clobber_path
        && same_path(&artifact_path, avoid)
    {
        artifact_path = artifact_dir.join(format!("{safe_id}-{}.log", Ulid::new()));
    }

    tokio::fs::write(&artifact_path, raw_output.as_bytes()).await?;

    let text = truncate_in_memory(raw_output, &artifact_path);
    let was_truncated = raw_output.len() > MAX_INLINE_BYTES;

    Ok(TruncatedOutput {
        text,
        artifact_path,
        was_truncated,
    })
}

/// Pure formatting helper applying the `<= 12_288` verbatim / `> 12_288` 4 KiB head + 8 KiB tail rule.
pub fn truncate_in_memory(raw_output: &str, artifact_path: &Path) -> String {
    if raw_output.len() <= MAX_INLINE_BYTES {
        return raw_output.to_string();
    }

    let head_end = raw_output.floor_char_boundary(HEAD_BYTES);
    let tail_start = raw_output.ceil_char_boundary(raw_output.len() - TAIL_BYTES);
    let omitted_bytes = tail_start.saturating_sub(head_end);

    let head = &raw_output[..head_end];
    let tail = &raw_output[tail_start..];
    let artifact_file_path = artifact_path.display();

    format!(
        "{head}\n\n[... TRUNCATED {omitted_bytes} bytes; full log at {artifact_file_path} — inspect with fs.read_range ...]\n\n{tail}"
    )
}

fn same_path(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_output_returned_verbatim() {
        let exact = "x".repeat(MAX_INLINE_BYTES);
        let out = truncate_in_memory(&exact, Path::new("/tmp/artifacts/call-1.log"));
        assert_eq!(out, exact);
    }

    #[test]
    fn large_multibyte_utf8_truncates_on_char_boundaries() {
        // Shift by 1 ASCII byte at start and 1 at end (len = 20_002) so BOTH 4096
        // (inside 4093..4097) and len - 8192 = 11_810 (inside 11_809..11_813) straddle
        // 4-byte UTF-8 codepoint boundaries.
        let raw = format!("A{}Z", "🦀".repeat(5000));
        assert_eq!(raw.len(), 20_002);
        let out = truncate_in_memory(&raw, Path::new("/tmp/artifacts/utf8.log"));
        assert!(out.contains(
            "[... TRUNCATED 7720 bytes; full log at /tmp/artifacts/utf8.log — inspect with fs.read_range ...]"
        ));
        assert!(out.starts_with("A🦀🦀"));
        assert!(out.ends_with("🦀🦀Z"));
    }

    #[test]
    fn sanitizes_unsafe_call_ids() {
        assert_eq!(sanitize_call_id(Some("../../etc/passwd")), "etc_passwd");
        assert_eq!(sanitize_call_id(Some("call_42-a.1")), "call_42-a.1");
        assert!(!sanitize_call_id(None).is_empty());
        assert!(!sanitize_call_id(Some("...")).is_empty());
    }
}
