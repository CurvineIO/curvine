use clap::Subcommand;
use curvine_core_error::CommonResult;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{CurvineURI, FileSystem};
use curvine_model::RenameFlags;
use curvine_unified_fs::UnifiedFileSystem;

#[derive(Subcommand, Debug)]
pub enum MvCommand {
    /// Move a file or directory, or move it into an existing directory
    Mv {
        #[clap(help = "Source path to move")]
        source: String,

        #[clap(help = "Destination path")]
        destination: String,
    },
}

impl MvCommand {
    pub async fn execute(&self, client: UnifiedFileSystem) -> CommonResult<()> {
        match self {
            MvCommand::Mv {
                source: src_arg,
                destination,
            } => {
                let source = CurvineURI::new(src_arg)?;
                let destination = CurvineURI::new(destination)?;

                if !source.is_cv() || !destination.is_cv() {
                    return Err("Source and destination must both be curvine URIs".into());
                }
                let src_status = client
                    .get_status(&source)
                    .await
                    .map_err(|e| format!("Cannot access source '{}': {}", source, e))?;
                source_slash_check(src_arg, &source, src_status.is_dir)?;
                reject_same_path(&source, &destination)?;
                let lookup = client.get_status(&destination).await.map(|s| s.is_dir);
                let is_dir = dest_is_dir(&destination, lookup)?;
                let target = resolve_target(&source, &destination, is_dir)?;
                if target.full_path() == destination.full_path() {
                    let renamed = client.rename(&source, &destination).await?;
                    rename_outcome(renamed, &source, &destination)?;
                } else if !rename_no_replace(&client, &source, &target).await? {
                    return Err(format!("'{}' already exists", target).into());
                }
                eprintln!("Renamed {} to {} successfully", source, target);
                Ok(())
            }
        }
    }
}

/// Whether the destination is a directory; a missing one is not, other errors fail.
fn dest_is_dir(dst: &CurvineURI, lookup: FsResult<bool>) -> CommonResult<bool> {
    match lookup {
        Ok(is_dir) => Ok(is_dir),
        Err(FsError::FileNotFound(_)) => Ok(false),
        Err(e) => Err(format!("Cannot access destination '{}': {}", dst, e).into()),
    }
}

/// Returns `<dst>/<name of src>` when `dst` is a directory, else `dst`.
fn resolve_target(src: &CurvineURI, dst: &CurvineURI, is_dir: bool) -> CommonResult<CurvineURI> {
    if !is_dir || src.name().is_empty() {
        return CurvineURI::new(dst.full_path());
    }
    // `CurvineURI` collapses the `//` this makes when `dst` is a root.
    CurvineURI::new(format!("{}/{}", dst.full_path(), src.name()))
}

/// A trailing slash on the source asserts a directory, as in mv(1); the path
/// normalisation would otherwise drop it. A bare root has no slash to check.
fn source_slash_check(raw: &str, src: &CurvineURI, is_dir: bool) -> CommonResult<()> {
    if raw.ends_with('/') && !src.is_root() && !is_dir {
        return Err(format!("Cannot move '{}': Not a directory", raw).into());
    }
    Ok(())
}

/// `mv a a` moves nothing. Checked before the rename because unified mounts
/// report a same-path rename as success.
fn reject_same_path(src: &CurvineURI, dst: &CurvineURI) -> CommonResult<()> {
    if src.full_path() == dst.full_path() {
        return Err(format!(
            "'{}' and '{}' are the same path; nothing was moved",
            src, dst
        )
        .into());
    }
    Ok(())
}

/// A plain rename that reports `false` moved nothing, so it must not look like success.
fn rename_outcome(renamed: bool, src: &CurvineURI, dst: &CurvineURI) -> CommonResult<()> {
    if renamed {
        Ok(())
    } else {
        Err(format!("'{}' was not moved to '{}'", src, dst).into())
    }
}

/// Maps a no-replace rename result: `Some(renamed)` is final, `None` means the
/// backend takes no rename flags and the caller must fall back.
fn no_replace_outcome(res: FsResult<bool>) -> FsResult<Option<bool>> {
    match res {
        Err(FsError::FileAlreadyExists(_)) => Ok(Some(false)),
        Err(FsError::Unsupported(_)) => Ok(None),
        res => res.map(Some),
    }
}

/// Renames `src` to `dst` unless `dst` exists. Returns false when it exists.
async fn rename_no_replace(
    fs: &UnifiedFileSystem,
    src: &CurvineURI,
    dst: &CurvineURI,
) -> FsResult<bool> {
    let flags = RenameFlags::NO_REPLACE;
    match no_replace_outcome(fs.rename_with_flags(src, dst, flags).await)? {
        Some(renamed) => Ok(renamed),
        // Unified mounts take no rename flags, so check first (not atomic).
        None if fs.exists(dst).await? => Ok(false),
        None => fs.rename(src, dst).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(src: &str, dst: &str, is_dir: bool) -> String {
        let (src, dst) = (CurvineURI::new(src).unwrap(), CurvineURI::new(dst).unwrap());
        resolve_target(&src, &dst, is_dir).unwrap().to_string()
    }

    #[test]
    fn resolve_target_cases() {
        let cases = [
            ("/data/a.log", "/archive", true, "/archive/a.log"),
            ("/data/a.log", "/archive/", true, "/archive/a.log"),
            ("/data/a.log", "/", true, "/a.log"),
            ("/data/a.log", "cv:///", true, "cv:///a.log"),
            ("cv://ns/a.log", "cv://ns/d", true, "cv://ns/d/a.log"),
            ("/data/a.log", "/new.log", false, "/new.log"),
            ("/", "/dir", true, "/dir"),
        ];
        for (src, dst, is_dir, want) in cases {
            assert_eq!(resolve(src, dst, is_dir), want, "{src} -> {dst}");
        }
    }

    #[test]
    fn dest_is_dir_cases() {
        let dst = CurvineURI::new("/d").unwrap();
        assert!(dest_is_dir(&dst, Ok(true)).unwrap());
        assert!(!dest_is_dir(&dst, Ok(false)).unwrap());
        assert!(!dest_is_dir(&dst, Err(FsError::file_not_found("/d"))).unwrap());
        let err = dest_is_dir(&dst, Err(FsError::common("boom"))).unwrap_err();
        assert!(err.to_string().contains("Cannot access destination"));
    }

    #[test]
    fn no_replace_outcome_cases() {
        // Same canonical path (own-parent move): rename reports false, not success.
        assert_eq!(no_replace_outcome(Ok(false)).unwrap(), Some(false));
        assert_eq!(no_replace_outcome(Ok(true)).unwrap(), Some(true));
        let exists = Err(FsError::file_exists("/d"));
        assert_eq!(no_replace_outcome(exists).unwrap(), Some(false));
        let unsupported = Err(FsError::unsupported("flags"));
        assert_eq!(no_replace_outcome(unsupported).unwrap(), None);
        let err = no_replace_outcome(Err(FsError::common("boom"))).unwrap_err();
        assert!(err.to_string().contains("boom"));
    }

    #[test]
    fn rename_outcome_cases() {
        let (a, b) = (
            CurvineURI::new("/d/a").unwrap(),
            CurvineURI::new("/d/b").unwrap(),
        );
        assert!(rename_outcome(true, &a, &b).is_ok());
        let err = rename_outcome(false, &a, &b).unwrap_err().to_string();
        assert!(err.contains("was not moved"), "{err}");
    }

    #[test]
    fn reject_same_path_cases() {
        let a = CurvineURI::new("/d/a").unwrap();
        let err = reject_same_path(&a, &a).unwrap_err().to_string();
        assert!(err.contains("same path"), "{err}");
        let b = CurvineURI::new("/d/b").unwrap();
        assert!(reject_same_path(&a, &b).is_ok());
    }

    #[test]
    fn source_slash_check_cases() {
        let check = |raw: &str, is_dir: bool| {
            let src = CurvineURI::new(raw).unwrap();
            source_slash_check(raw, &src, is_dir)
        };
        for raw in ["/a/f/", "cv://ns/a/f/", "/a/f//"] {
            let err = check(raw, false).unwrap_err().to_string();
            assert!(err.contains("Not a directory"), "{raw}: {err}");
            assert!(check(raw, true).is_ok(), "{raw} as a directory");
        }
        assert!(check("/a/f", false).is_ok());
        for raw in ["/", "cv:///", "cv://ns/"] {
            assert!(check(raw, true).is_ok(), "{raw}");
        }
    }
}
