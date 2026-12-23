//  Copyright 2025 OPPO.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::io::ErrorKind;

use super::LocalStatusUtils;
use super::{LocalReader, LocalWriter};
use crate::{FileSystem, FsKind, ListStream, Path};
use async_stream::stream;
use curvine_core_error::err_box;
use curvine_error::FsError;
use curvine_error::FsResult;
use curvine_model::{DeleteResult, FileStatus, ListOptions, SetAttrOpts};
use std::fs;

#[derive(Clone)]
pub struct LocalFilesystem {
    chunk_size: usize,
}

impl LocalFilesystem {
    pub fn new(chunk_size: usize) -> Self {
        Self { chunk_size }
    }

    // Object stores have no directories, so a UFS path may name a file whose
    // parent does not exist yet. Create it, as the OpenDAL fs backend did.
    fn create_parent(path: &Path) -> FsResult<()> {
        if let Some(parent) = std::path::Path::new(path.path()).parent() {
            fs::create_dir_all(parent)?;
        }
        Ok(())
    }
}

impl FileSystem<LocalWriter, LocalReader> for LocalFilesystem {
    fn fs_kind(&self) -> FsKind {
        FsKind::File
    }

    async fn mkdir(&self, path: &Path, create_parent: bool) -> FsResult<bool> {
        if create_parent {
            fs::create_dir_all(path.path())?;
            Ok(true)
        } else {
            match fs::create_dir(path.path()) {
                Ok(()) => Ok(true),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(false),
                Err(e) => Err(e.into()),
            }
        }
    }

    async fn create(&self, path: &Path, overwrite: bool) -> FsResult<LocalWriter> {
        Self::create_parent(path)?;
        LocalWriter::open_write(path, overwrite, self.chunk_size)
    }

    async fn append(&self, path: &Path) -> FsResult<LocalWriter> {
        LocalWriter::open_append(path, self.chunk_size)
    }

    async fn exists(&self, path: &Path) -> FsResult<bool> {
        Ok(fs::exists(path.path())?)
    }

    async fn open(&self, path: &Path) -> FsResult<LocalReader> {
        LocalReader::new(path, self.chunk_size)
    }

    async fn rename(&self, src: &Path, dst: &Path) -> FsResult<bool> {
        Self::create_parent(dst)?;
        fs::rename(src.path(), dst.path())?;
        Ok(true)
    }

    async fn delete(&self, path: &Path, recursive: bool) -> FsResult<DeleteResult> {
        if path.path() == Path::SEPARATOR {
            return err_box!("Cannot delete root directory.");
        }

        let meta = fs::metadata(path.path())?;
        if meta.is_dir() {
            if recursive {
                fs::remove_dir_all(path.path())?;
            } else {
                fs::remove_dir(path.path())?;
            }
        } else {
            fs::remove_file(path.path())?;
        }
        Ok(DeleteResult::default())
    }

    async fn get_status(&self, path: &Path) -> FsResult<FileStatus> {
        let meta = fs::metadata(path.path())?;
        Ok(LocalStatusUtils::metadata_to_file_status(path, &meta))
    }

    async fn list_status(&self, path: &Path) -> FsResult<Vec<FileStatus>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(path.path())? {
            let entry = entry?;
            let os_path = entry.path();
            let meta = entry.metadata()?;
            let child_path = Path::from_str(format!(
                "{}://{}",
                FsKind::SCHEME_FILE,
                os_path.to_string_lossy()
            ))?;
            out.push(LocalStatusUtils::metadata_to_file_status(
                &child_path,
                &meta,
            ));
        }
        Ok(out)
    }

    async fn set_attr(&self, _: &Path, _: SetAttrOpts) -> FsResult<()> {
        Ok(())
    }

    async fn list_stream(&self, path: &Path, _options: ListOptions) -> FsResult<ListStream> {
        let path = path.clone();
        let rd = fs::read_dir(path.path())?;

        let stream = stream! {
            for entry in rd {
                let entry = match entry {
                    Ok(e) => e,
                    Err(e) => {
                        yield Err(FsError::from(e));
                        break;
                    }
                };

                let meta = match entry.metadata() {
                    Ok(m) => m,
                    Err(e) => {
                        yield Err(FsError::from(e));
                        break;
                    }
                };

                let os_path = format!("{}://{}", FsKind::SCHEME_FILE, entry.path().to_string_lossy());
                let child_path = match Path::from_str(os_path) {
                    Ok(p) => p,
                    Err(e) => {
                        yield Err(FsError::from(e));
                        break;
                    }
                };

                let status = LocalStatusUtils::metadata_to_file_status(&child_path, &meta);
                yield Ok(status);
            }
        };

        Ok(ListStream::new(stream))
    }
}

#[cfg(test)]
mod tests {
    use super::LocalFilesystem;
    use crate::{FileSystem, Path};
    use curvine_runtime::common::Utils;
    use futures::executor::block_on;
    use std::fs;

    fn base(name: &str) -> String {
        Utils::test_sub_dir(format!("local-ufs-{}-{}", name, Utils::rand_id()))
    }

    fn ufs_path(path: &str) -> Path {
        Path::from_str(format!("file://{}", path)).unwrap()
    }

    #[test]
    fn create_makes_missing_parent_dirs() {
        let dir = base("create");
        let file = format!("{}/a/b/obj.txt", dir);
        let fs = LocalFilesystem::new(1024);

        let writer = block_on(fs.create(&ufs_path(&file), true)).unwrap();
        drop(writer);

        assert!(fs::metadata(&file).unwrap().is_file());
    }

    #[test]
    fn create_without_overwrite_still_refuses_an_existing_file() {
        let dir = base("no-overwrite");
        let file = format!("{}/obj.txt", dir);
        fs::write(&file, b"keep").unwrap();
        let fs = LocalFilesystem::new(1024);

        assert!(block_on(fs.create(&ufs_path(&file), false)).is_err());
        assert_eq!(fs::read(&file).unwrap(), b"keep");
    }

    #[test]
    fn rename_makes_missing_destination_parent_dirs() {
        let dir = base("rename");
        let src = format!("{}/src.txt", dir);
        let dst = format!("{}/x/y/dst.txt", dir);
        fs::write(&src, b"data").unwrap();
        let fs = LocalFilesystem::new(1024);

        assert!(block_on(fs.rename(&ufs_path(&src), &ufs_path(&dst))).unwrap());

        assert_eq!(fs::read(&dst).unwrap(), b"data");
        assert!(fs::metadata(&src).is_err());
    }
}
