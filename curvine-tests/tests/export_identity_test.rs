// Copyright 2026 OPPO.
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

//! Identity guarantees behind a read-only NFS export (#782), against a live
//! master: a node id names one inode for its whole life, and an old handle
//! never reads the bytes of an object that replaced it.

#![recursion_limit = "256"]

use curvine_client::unified::UnifiedFileSystem;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{FileSystem, Path, Reader, Writer};
use curvine_model::FileStatus;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_tests::Testing;
use std::sync::{Arc, OnceLock};

fn shared_testing() -> &'static Testing {
    static TESTING: OnceLock<Testing> = OnceLock::new();
    TESTING.get_or_init(|| {
        let testing = Testing::builder().workers(1).build().unwrap();
        testing.start_cluster().unwrap();
        testing
    })
}

fn setup() -> UnifiedFileSystem {
    let rt = Arc::new(AsyncRuntime::single());
    shared_testing().get_unified_fs_with_rt(rt).unwrap()
}

fn path(value: &str) -> Path {
    Path::from_str(value).unwrap()
}

async fn put(fs: &UnifiedFileSystem, at: &str, data: &str) -> FileStatus {
    let target = path(at);
    let mut writer = fs.create(&target, true).await.unwrap();
    writer.write(data.as_bytes()).await.unwrap();
    writer.complete().await.unwrap();
    fs.get_status(&target).await.unwrap()
}

async fn read_pinned(fs: &UnifiedFileSystem, at: &str, id: i64) -> FsResult<String> {
    let mut reader = fs.open_by_id(&path(at), id).await?;
    let data = reader.read_as_string().await?;
    reader.complete().await?;
    Ok(data)
}

async fn resolve(
    fs: &UnifiedFileSystem,
    id: i64,
    scope: &FileStatus,
    scope_path: &str,
) -> FsResult<Vec<FileStatus>> {
    fs.fs_client()
        .resolve_export_inode(id, Some(scope.id), Some(scope_path))
        .await
}

fn is_stale_verdict(error: &FsError) -> bool {
    matches!(error, FsError::Expired(_) | FsError::FileNotFound(_))
}

/// A handle outlives a rename inside the export: the master names the node by
/// its new location, and a pinned open still reads the original bytes without
/// the caller knowing the new name.
#[test]
fn rename_within_the_export_keeps_the_node_and_the_bytes() {
    let fs = setup();
    fs.clone_runtime().block_on(async {
        fs.mkdir(&path("/xid-rename/a/b"), true).await.unwrap();
        let scope = fs.get_status(&path("/xid-rename")).await.unwrap();
        let file = put(&fs, "/xid-rename/a/b/leaf.bin", "original").await;

        let chain = resolve(&fs, file.id, &scope, "/xid-rename").await.unwrap();
        assert_eq!(chain.first().unwrap().id, scope.id);
        assert_eq!(chain.last().unwrap().id, file.id);
        assert_eq!(chain.last().unwrap().path, "/xid-rename/a/b/leaf.bin");
        assert_eq!(chain.len(), 4);

        fs.rename(
            &path("/xid-rename/a/b/leaf.bin"),
            &path("/xid-rename/a/moved.bin"),
        )
        .await
        .unwrap();

        let chain = resolve(&fs, file.id, &scope, "/xid-rename").await.unwrap();
        assert_eq!(chain.last().unwrap().id, file.id);
        assert_eq!(chain.last().unwrap().path, "/xid-rename/a/moved.bin");
        assert_eq!(chain.len(), 3);

        // The path the handle was resolved under is gone; the inode is not.
        let data = read_pinned(&fs, "/xid-rename/a/b/leaf.bin", file.id)
            .await
            .unwrap();
        assert_eq!(data, "original");
    });
}

/// A new object at the same name has a new inode: neither the resolver nor a
/// pinned open may hand the old handle the replacement.
#[test]
fn a_replacement_at_the_same_name_is_never_served_to_the_old_handle() {
    let fs = setup();
    fs.clone_runtime().block_on(async {
        fs.mkdir(&path("/xid-replace"), true).await.unwrap();
        let scope = fs.get_status(&path("/xid-replace")).await.unwrap();
        let first = put(&fs, "/xid-replace/f", "first").await;

        fs.delete(&path("/xid-replace/f"), false).await.unwrap();
        let second = put(&fs, "/xid-replace/f", "second").await;
        assert_ne!(first.id, second.id, "the replacement must be a new inode");

        let error = resolve(&fs, first.id, &scope, "/xid-replace")
            .await
            .unwrap_err();
        assert!(is_stale_verdict(&error), "unexpected verdict: {error:?}");

        let error = read_pinned(&fs, "/xid-replace/f", first.id)
            .await
            .unwrap_err();
        assert!(is_stale_verdict(&error), "unexpected verdict: {error:?}");

        let data = read_pinned(&fs, "/xid-replace/f", second.id).await.unwrap();
        assert_eq!(data, "second");
        let chain = resolve(&fs, second.id, &scope, "/xid-replace")
            .await
            .unwrap();
        assert_eq!(chain.last().unwrap().id, second.id);
    });
}

/// A path that resolves to another inode than the handle names fails the
/// pinned open instead of reading whatever lives there.
#[test]
fn a_pinned_open_does_not_follow_the_path_to_another_inode() {
    let fs = setup();
    fs.clone_runtime().block_on(async {
        fs.mkdir(&path("/xid-pinned"), true).await.unwrap();
        let wanted = put(&fs, "/xid-pinned/wanted", "wanted").await;
        let other = put(&fs, "/xid-pinned/other", "other").await;

        let data = read_pinned(&fs, "/xid-pinned/other", wanted.id)
            .await
            .unwrap();
        assert_eq!(data, "wanted", "the blocks come from the pinned inode");

        let data = read_pinned(&fs, "/xid-pinned/wanted", other.id)
            .await
            .unwrap();
        assert_eq!(data, "other");

        let error = read_pinned(&fs, "/xid-pinned/wanted", 0).await.unwrap_err();
        assert!(matches!(error, FsError::Expired(_)), "{error:?}");
    });
}

/// Moving a subtree out of the export takes its nodes out of scope.
#[test]
fn a_node_moved_out_of_the_export_is_out_of_scope() {
    let fs = setup();
    fs.clone_runtime().block_on(async {
        fs.mkdir(&path("/xid-scope/inside"), true).await.unwrap();
        fs.mkdir(&path("/xid-elsewhere"), true).await.unwrap();
        let scope = fs.get_status(&path("/xid-scope")).await.unwrap();
        let file = put(&fs, "/xid-scope/inside/f", "data").await;
        resolve(&fs, file.id, &scope, "/xid-scope").await.unwrap();

        fs.rename(&path("/xid-scope/inside"), &path("/xid-elsewhere/inside"))
            .await
            .unwrap();

        let error = resolve(&fs, file.id, &scope, "/xid-scope")
            .await
            .unwrap_err();
        assert!(matches!(error, FsError::Expired(_)), "{error:?}");
    });
}

/// A dataset replaced at the export root is a different export: the pinned
/// root id no longer matches the path.
#[test]
fn a_replaced_export_root_is_stale() {
    let fs = setup();
    fs.clone_runtime().block_on(async {
        fs.mkdir(&path("/xid-root/d"), true).await.unwrap();
        let scope = fs.get_status(&path("/xid-root")).await.unwrap();
        let file = put(&fs, "/xid-root/d/f", "data").await;
        resolve(&fs, file.id, &scope, "/xid-root").await.unwrap();

        fs.delete(&path("/xid-root"), true).await.unwrap();
        fs.mkdir(&path("/xid-root/d"), true).await.unwrap();
        let replacement = put(&fs, "/xid-root/d/f", "data").await;

        let error = resolve(&fs, replacement.id, &scope, "/xid-root")
            .await
            .unwrap_err();
        assert!(matches!(error, FsError::Expired(_)), "{error:?}");
    });
}

/// Hard links share one inode. While the canonical name is unlinked and an
/// alias survives, a pinned open through the alias still reads the original
/// bytes; the resolver either names the alias or declines, and never names
/// another object.
#[test]
fn a_surviving_hard_link_keeps_the_original_object() {
    let fs = setup();
    fs.clone_runtime().block_on(async {
        fs.mkdir(&path("/xid-link"), true).await.unwrap();
        let scope = fs.get_status(&path("/xid-link")).await.unwrap();
        let file = put(&fs, "/xid-link/canonical", "linked").await;
        fs.link(&path("/xid-link/canonical"), &path("/xid-link/alias"))
            .await
            .unwrap();
        fs.delete(&path("/xid-link/canonical"), false)
            .await
            .unwrap();

        let data = read_pinned(&fs, "/xid-link/alias", file.id).await.unwrap();
        assert_eq!(data, "linked");

        match resolve(&fs, file.id, &scope, "/xid-link").await {
            Ok(chain) => {
                assert_eq!(chain.last().unwrap().id, file.id);
                assert_eq!(chain.last().unwrap().path, "/xid-link/alias");
            }
            Err(error) => assert!(is_stale_verdict(&error), "{error:?}"),
        }

        // A different object at the unlinked name is never the old inode.
        let replacement = put(&fs, "/xid-link/canonical", "different").await;
        assert_ne!(replacement.id, file.id);
        let error = read_pinned(&fs, "/xid-link/canonical", file.id)
            .await
            .unwrap_err();
        assert!(is_stale_verdict(&error), "{error:?}");
    });
}
