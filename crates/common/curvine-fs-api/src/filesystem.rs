// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::fs::{FsKind, ListStream, Path};
use crate::proto::{GetFileStatusResponse, ListOptionsResponse, ListStatusResponse};
use crate::state::{DeleteResult, FileStatus, ListOptions, SetAttrOpts};
use crate::utils::ProtoUtils;
use crate::FsResult;
use curvine_core_error::err_box;
use curvine_model::OpenFlags;
use prost::bytes::BytesMut;
use std::future::Future;

fn list_status_bytes_from(statuses: Vec<FileStatus>) -> FsResult<BytesMut> {
    let statuses = statuses
        .into_iter()
        .map(ProtoUtils::file_status_to_pb)
        .collect::<Vec<_>>();

    let rep = ListStatusResponse { statuses };
    Ok(ProtoUtils::encode(rep)?)
}

pub trait FileSystem<Writer, Reader> {
    fn fs_kind(&self) -> FsKind;

    fn mkdir(&self, path: &Path, create_parent: bool) -> impl Future<Output = FsResult<bool>>;

    /// Create a new file, or open an existing file for overwrite.
    ///
    /// Contract: when `overwrite` is false, implementations MUST reject an
    /// existing path (best-effort; TOCTOU races remain allowed) using at most
    /// one metadata round trip. Callers must not pre-check with `exists()`
    /// before calling this method -- the check is owned by the implementation.
    fn create(&self, path: &Path, overwrite: bool) -> impl Future<Output = FsResult<Writer>>;

    /// Open a path for writing the way `open(2)` does.
    ///
    /// [`Self::create`] answers "create a new object, or overwrite it", so it
    /// rejects an existing path when `overwrite` is false. A POSIX open is
    /// narrower: an existing path is only an error when `O_EXCL` was passed,
    /// and `O_CREAT` on an existing path must leave the object's content
    /// untouched.
    ///
    /// The default delegates to [`Self::create`], which is all a backend that
    /// cannot express the difference can do: such backends keep rejecting a
    /// plain `open(O_WRONLY)` on an existing path. Object stores override it so
    /// that open costs no metadata round trip at all.
    fn open_for_write(
        &self,
        path: &Path,
        flags: OpenFlags,
    ) -> impl Future<Output = FsResult<Writer>> {
        async move { self.create(path, flags.overwrite()).await }
    }

    fn append(&self, path: &Path) -> impl Future<Output = FsResult<Writer>>;

    fn exists(&self, path: &Path) -> impl Future<Output = FsResult<bool>>;

    fn open(&self, path: &Path) -> impl Future<Output = FsResult<Reader>>;

    fn rename(&self, src: &Path, dst: &Path) -> impl Future<Output = FsResult<bool>>;

    fn delete(&self, path: &Path, recursive: bool) -> impl Future<Output = FsResult<DeleteResult>>;

    fn get_status(&self, path: &Path) -> impl Future<Output = FsResult<FileStatus>>;

    fn get_status_bytes(&self, path: &Path) -> impl Future<Output = FsResult<BytesMut>> {
        async move {
            let status = self.get_status(path).await?;
            let rep = GetFileStatusResponse {
                status: ProtoUtils::file_status_to_pb(status),
            };
            Ok(ProtoUtils::encode(rep)?)
        }
    }

    fn list_status(&self, path: &Path) -> impl Future<Output = FsResult<Vec<FileStatus>>>;

    /// Expands a glob pattern into matching paths. The default rejects it:
    /// only filesystems with pattern support override this.
    fn glob_status(&self, _path: &Path) -> impl Future<Output = FsResult<Vec<FileStatus>>> {
        async move { err_box!("glob_status is not supported") }
    }

    /// Expands a glob pattern into the matched entries themselves. The default
    /// rejects it: only filesystems with pattern support override this.
    fn glob_entries(&self, _path: &Path) -> impl Future<Output = FsResult<Vec<FileStatus>>> {
        async move { err_box!("glob_entries is not supported") }
    }

    fn list_status_bytes(&self, path: &Path) -> impl Future<Output = FsResult<BytesMut>> {
        async move { list_status_bytes_from(self.list_status(path).await?) }
    }

    /// Serialized variant of [`Self::glob_status`]: the matched entries as a
    /// `ListStatusResponse`, the same shape `list_status_bytes` returns.
    /// Filesystems that keep the default `glob_status` reject this too.
    fn glob_status_bytes(&self, path: &Path) -> impl Future<Output = FsResult<BytesMut>> {
        async move { list_status_bytes_from(self.glob_status(path).await?) }
    }

    /// Serialized variant of [`Self::glob_entries`]: the matched entries as a
    /// `ListStatusResponse`, the same shape `list_status_bytes` returns.
    /// Filesystems that keep the default `glob_entries` reject this too.
    fn glob_entries_bytes(&self, path: &Path) -> impl Future<Output = FsResult<BytesMut>> {
        async move { list_status_bytes_from(self.glob_entries(path).await?) }
    }

    fn set_attr(&self, path: &Path, opts: SetAttrOpts) -> impl Future<Output = FsResult<()>>;

    /// One page of a directory listing. The page may be shorter than
    /// `opts.limit` while entries still follow, so use `list_stream` to walk
    /// every page instead of looping on this method.
    fn list_options(
        &self,
        _path: &Path,
        _opts: ListOptions,
    ) -> impl Future<Output = FsResult<Vec<FileStatus>>> + Send {
        async move { err_box!("not supported list_options") }
    }

    fn list_options_bytes(
        &self,
        path: &Path,
        opts: ListOptions,
    ) -> impl Future<Output = FsResult<BytesMut>> {
        async move {
            let statuses = self
                .list_options(path, opts)
                .await?
                .into_iter()
                .map(ProtoUtils::file_status_to_pb)
                .collect();

            let rep = ListOptionsResponse {
                statuses,
                has_more: None,
            };
            Ok(ProtoUtils::encode(rep)?)
        }
    }

    fn list_stream(
        &self,
        _path: &Path,
        _options: ListOptions,
    ) -> impl Future<Output = FsResult<ListStream>> {
        async move { err_box!("not supported list_stream") }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn list_status_bytes_from_encodes_every_status() {
        let statuses = vec![
            FileStatus {
                name: "a.txt".to_string(),
                path: "/dir/a.txt".to_string(),
                len: 3,
                ..Default::default()
            },
            FileStatus {
                name: "sub".to_string(),
                path: "/dir/sub".to_string(),
                is_dir: true,
                ..Default::default()
            },
        ];

        let bytes = list_status_bytes_from(statuses).unwrap();
        let rep = ListStatusResponse::decode(bytes).unwrap();

        assert_eq!(rep.statuses.len(), 2);
        assert_eq!(rep.statuses[0].name, "a.txt");
        assert_eq!(rep.statuses[0].path, "/dir/a.txt");
        assert!(rep.statuses[1].is_dir);
    }

    /// Distinguishes the two glob dialects: `glob_status` expands a literal
    /// directory to its children, `glob_entries` returns the entry itself.
    struct EntrySemanticsFs;

    fn entry(path: &str, is_dir: bool) -> FileStatus {
        FileStatus {
            name: path.rsplit('/').next().unwrap().to_string(),
            path: path.to_string(),
            is_dir,
            ..Default::default()
        }
    }

    impl FileSystem<(), ()> for EntrySemanticsFs {
        fn fs_kind(&self) -> FsKind {
            FsKind::File
        }

        async fn mkdir(&self, _: &Path, _: bool) -> FsResult<bool> {
            err_box!("unused")
        }

        async fn create(&self, _: &Path, _: bool) -> FsResult<()> {
            err_box!("unused")
        }

        async fn append(&self, _: &Path) -> FsResult<()> {
            err_box!("unused")
        }

        async fn exists(&self, _: &Path) -> FsResult<bool> {
            err_box!("unused")
        }

        async fn open(&self, _: &Path) -> FsResult<()> {
            err_box!("unused")
        }

        async fn rename(&self, _: &Path, _: &Path) -> FsResult<bool> {
            err_box!("unused")
        }

        async fn delete(&self, _: &Path, _: bool) -> FsResult<DeleteResult> {
            err_box!("unused")
        }

        async fn get_status(&self, _: &Path) -> FsResult<FileStatus> {
            err_box!("unused")
        }

        async fn list_status(&self, _: &Path) -> FsResult<Vec<FileStatus>> {
            err_box!("unused")
        }

        async fn set_attr(&self, _: &Path, _: SetAttrOpts) -> FsResult<()> {
            err_box!("unused")
        }

        async fn glob_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
            if path.path().ends_with('*') {
                Ok(vec![entry("/dir/sub/child.txt", false)])
            } else {
                Ok(vec![entry("/dir/a.txt", false)])
            }
        }

        async fn glob_entries(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
            if path.path().ends_with('*') {
                Ok(vec![entry("/dir/sub", true)])
            } else {
                Ok(vec![entry("/dir", true)])
            }
        }
    }

    #[test]
    fn glob_entries_bytes_returns_a_literal_entry_not_its_children() {
        use futures::executor::block_on;

        let fs = EntrySemanticsFs;
        let bytes = block_on(fs.glob_entries_bytes(&Path::from_str("/dir").unwrap())).unwrap();
        let rep = ListStatusResponse::decode(bytes).unwrap();

        assert_eq!(rep.statuses.len(), 1);
        assert_eq!(rep.statuses[0].name, "dir");
        assert_eq!(rep.statuses[0].path, "/dir");
        assert!(rep.statuses[0].is_dir);
    }

    #[test]
    fn glob_entries_bytes_returns_matched_directories_themselves() {
        use futures::executor::block_on;

        let fs = EntrySemanticsFs;
        let bytes = block_on(fs.glob_entries_bytes(&Path::from_str("/dir/*").unwrap())).unwrap();
        let rep = ListStatusResponse::decode(bytes).unwrap();

        assert_eq!(rep.statuses.len(), 1);
        assert_eq!(rep.statuses[0].name, "sub");
        assert_eq!(rep.statuses[0].path, "/dir/sub");
        assert!(rep.statuses[0].is_dir);
    }
}
