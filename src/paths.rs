//! Path safety checks for output locations.
//!
//! `nc-snapshot` must never write archives, checkpoints, or scratch files
//! inside the blockchain directory it is reading. The CLI is normally driven
//! by the node operator, but a wrong `--output`/`--output-dir` (or a scripted
//! invocation with a user-supplied path) could otherwise drop files into the
//! live RocksDB store. Every user-provided output path goes through
//! [`ensure_outside_source`].

use anyhow::{bail, Context, Result};
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

/// Resolves `.` and `..` lexically, keeping a leading `..` for relative paths.
fn normalize_lexically(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() && !out.is_absolute() {
                    out.push("..");
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Absolute + lexically normalized, with symlinks resolved for the part that
/// already exists. Missing trailing components are re-appended as-is.
fn resolve(path: &Path) -> Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("cannot resolve the current directory")?
            .join(path)
    };
    let normalized = normalize_lexically(&abs);

    let mut cur = normalized.as_path();
    let mut missing: Vec<OsString> = Vec::new();
    loop {
        if let Ok(canon) = cur.canonicalize() {
            let mut out = canon;
            for name in missing.iter().rev() {
                out.push(name);
            }
            return Ok(out);
        }
        let Some(name) = cur.file_name() else {
            bail!("cannot resolve path: {}", path.display());
        };
        missing.push(name.to_os_string());
        cur = cur
            .parent()
            .with_context(|| format!("cannot resolve path: {}", path.display()))?;
    }
}

/// Fails when `target` resolves inside `source` (the live blockchain dir).
///
/// `flag` is the CLI flag that produced `target`, used in the error message.
pub fn ensure_outside_source(target: &Path, source: &Path, flag: &str) -> Result<()> {
    let source = resolve(source)?;
    let target = resolve(target)?;
    if target.starts_with(&source) {
        bail!(
            "{flag} resolves inside the source blockchain directory ({}); \
             refusing to write there — choose a path outside {}",
            target.display(),
            source.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source_and_parent() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("chain");
        std::fs::create_dir_all(&source).unwrap();
        let parent = dir.path().to_path_buf();
        (dir, source, parent)
    }

    #[test]
    fn accepts_output_outside_source() {
        let (_dir, source, parent) = source_and_parent();
        let out = parent.join("snapshots");
        assert!(ensure_outside_source(&out, &source, "--output-dir").is_ok());
        assert!(ensure_outside_source(&out.join("state.tar.zst"), &source, "--output").is_ok());
    }

    #[test]
    fn rejects_output_inside_source() {
        let (_dir, source, _parent) = source_and_parent();
        let err = ensure_outside_source(&source.join("state.tar.zst"), &source, "--output")
            .unwrap_err()
            .to_string();
        assert!(err.contains("inside the source"), "{err}");
        assert!(ensure_outside_source(&source, &source, "--output-dir").is_err());
    }

    #[test]
    fn rejects_parent_traversal_into_source() {
        let (_dir, source, parent) = source_and_parent();
        let sneaky = parent
            .join("snapshots")
            .join("..")
            .join("chain")
            .join("x.tar.zst");
        assert!(ensure_outside_source(&sneaky, &source, "--output").is_err());
    }

    #[test]
    fn accepts_parent_traversal_that_stays_outside() {
        let (_dir, source, _parent) = source_and_parent();
        let sneaky = source.join("..").join("snapshots").join("x.tar.zst");
        assert!(ensure_outside_source(&sneaky, &source, "--output").is_ok());
    }
}
