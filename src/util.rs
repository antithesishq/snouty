//! Small cross-cutting utilities with no better home.

use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::Path;

use color_eyre::eyre::{Context, Result};
use log::debug;
use rustix::fs::{CWD, RenameFlags, renameat_with};

/// The first error of type `T` in `err`'s source chain, if any.
pub fn source_error<'a, T: std::error::Error + 'static>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    let mut source = err.source();
    while let Some(err) = source {
        if let Some(err) = err.downcast_ref::<T>() {
            return Some(err);
        }
        source = err.source();
    }
    None
}

/// The last error in `err`'s source chain.
pub fn root_cause<'a>(
    err: &'a (dyn std::error::Error + 'static),
) -> &'a (dyn std::error::Error + 'static) {
    let mut cause = err;
    while let Some(source) = cause.source() {
        cause = source;
    }
    cause
}

/// Recursively copy the contents of `src` into `dst` (which must already exist).
///
/// Symlinks are recreated as-is (not dereferenced), so the copied tree is
/// byte-for-byte what a `docker build` context would tar from `src`. The stdlib
/// has no recursive copy, and the common crates (`fs_extra`, `walkdir`-based
/// copies) dereference symlinks, which would change that content — hence this
/// small local implementation.
pub fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    for entry in
        std::fs::read_dir(src).wrap_err_with(|| format!("failed to read {}", src.display()))?
    {
        let entry = entry.wrap_err_with(|| format!("failed to read entry in {}", src.display()))?;
        let file_type = entry.file_type().wrap_err("failed to read file type")?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if file_type.is_dir() {
            std::fs::create_dir_all(&to)
                .wrap_err_with(|| format!("failed to create {}", to.display()))?;
            copy_dir_recursive(&from, &to)?;
        } else if file_type.is_symlink() {
            let target = std::fs::read_link(&from)
                .wrap_err_with(|| format!("failed to read symlink {}", from.display()))?;
            std::os::unix::fs::symlink(&target, &to)
                .wrap_err_with(|| format!("failed to create symlink {}", to.display()))?;
        } else {
            std::fs::copy(&from, &to).wrap_err_with(|| {
                format!("failed to copy {} to {}", from.display(), to.display())
            })?;
        }
    }
    Ok(())
}

/// Create `dir` and its parents with mode 0700, and set the mode of `dir`
/// to 0700 when it exists already.
pub fn create_private_dir(dir: &Path) -> Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    // The builder sets the mode only on a directory that it creates.
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// Remove the file at `path`, if it exists. Any other error is logged and
/// ignored, for a caller that cleans up best-effort.
pub fn try_remove_file(path: &Path) {
    if let Err(err) = fs::remove_file(path)
        && err.kind() != io::ErrorKind::NotFound
    {
        debug!("cannot remove {}: {err}", path.display());
    }
}

/// Swaps the directories `new` and `dest`, or moves `new` to `dest` when
/// `dest` does not exist.
///
/// The swap is atomic where the filesystem supports it. Elsewhere, a process
/// that stops partway can leave no `dest`, but never a part of one.
pub fn replace_dir(new: &Path, dest: &Path) -> io::Result<()> {
    if renameat_with(CWD, new, CWD, dest, RenameFlags::EXCHANGE).is_ok() {
        return Ok(());
    }
    // `dest` does not exist, or the filesystem cannot swap.
    let old = new.with_extension("old");
    match fs::rename(dest, &old) {
        Ok(()) => {
            fs::rename(new, dest)?;
            fs::rename(&old, new)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => fs::rename(new, dest),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn create_private_dir_creates_parents_and_fixes_an_existing_mode() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("a").join("b");
        create_private_dir(&dir).unwrap();
        assert_eq!(mode(&dir), 0o700);

        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        create_private_dir(&dir).unwrap();
        assert_eq!(mode(&dir), 0o700);
    }

    #[test]
    fn replace_dir_creates_and_replaces_a_directory() {
        let tmp = TempDir::new().unwrap();
        let (new, dest) = (tmp.path().join("new"), tmp.path().join("dest"));
        for file in ["first", "second"] {
            fs::create_dir(&new).unwrap();
            fs::write(new.join(file), b"x").unwrap();
            replace_dir(&new, &dest).unwrap();
            assert!(dest.join(file).exists());
        }
        assert!(!dest.join("first").exists());
        assert!(new.join("first").exists());
    }

    #[test]
    fn try_remove_file_removes_a_file_and_ignores_a_missing_one() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("file");
        fs::write(&file, b"x").unwrap();
        try_remove_file(&file);
        assert!(!file.exists());
        try_remove_file(&file);
    }
}
