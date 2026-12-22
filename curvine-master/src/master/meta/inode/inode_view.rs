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

#![allow(clippy::large_enum_variant)]

use crate::master::meta::feature::AclFeature;
use crate::master::meta::inode::InodeView::{Dir, File, FileEntry};
use crate::master::meta::inode::{
    Inode, InodeDir, InodeFile, InodePtr, PATH_SEPARATOR, ROOT_INODE_ID,
};
use crate::master::MetadataCodec;
use curvine_codec::{CodecError, CodecResult, Decode, Encode, Reader, Writer};
use curvine_core_error::{err_box, CommonResult};
use curvine_model::{
    FileStatus, FileType, SetAttrOpts, StoragePolicy, TtlAction, INTERNAL_CTIME_XATTR,
};
use curvine_runtime::common::{LocalTime, Utils};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, LinkedList};
use std::fmt::{Debug, Formatter};
use std::ops::{Deref, DerefMut};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedFile {
    pub name: String,
    pub file: InodeFile,
}

impl NamedFile {
    pub fn new(name: String, file: InodeFile) -> Self {
        NamedFile { name, file }
    }
}

impl Deref for NamedFile {
    type Target = InodeFile;

    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl DerefMut for NamedFile {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.file
    }
}

impl Encode for NamedFile {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.put_str(&self.name)?;
        self.file.encode(writer)
    }
}

impl Decode for NamedFile {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        Ok(Self {
            name: reader.get_str()?,
            file: InodeFile::decode(reader)?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedDir {
    pub name: String,
    pub dir: InodeDir,
}

impl NamedDir {
    pub fn new(name: String, dir: InodeDir) -> Self {
        NamedDir { name, dir }
    }
}

impl Deref for NamedDir {
    type Target = InodeDir;

    fn deref(&self) -> &Self::Target {
        &self.dir
    }
}

impl DerefMut for NamedDir {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.dir
    }
}

impl Encode for NamedDir {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.put_str(&self.name)?;
        self.dir.encode(writer)
    }
}

impl Decode for NamedDir {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        Ok(Self {
            name: reader.get_str()?,
            dir: InodeDir::decode(reader)?,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedEntry {
    pub name: String,
    pub id: i64,
}

impl NamedEntry {
    pub fn new(name: String, id: i64) -> Self {
        NamedEntry { name, id }
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Encode for NamedEntry {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        writer.put_str(&self.name)?;
        writer.put_i64(self.id)
    }
}

impl Decode for NamedEntry {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        Ok(Self {
            name: reader.get_str()?,
            id: reader.get_i64()?,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[repr(i8)]
pub enum InodeView {
    File(Box<NamedFile>) = 1,
    Dir(Box<NamedDir>) = 2,
    FileEntry(Box<NamedEntry>) = 3,
}

impl InodeView {
    /// Copy an inode for persistence; directory edges are stored separately.
    /// Its children are empty: adopt the live children before it replaces the live directory.
    pub(crate) fn clone_metadata(&self) -> Self {
        match self {
            Dir(dir) => Self::new_dir(dir.name.clone(), dir.dir.clone_metadata()),
            _ => self.clone(),
        }
    }

    pub(crate) fn adopt_directory_children(&mut self, detached: Self) {
        debug_assert_eq!(self.is_dir(), detached.is_dir());
        if let (Dir(updated), Dir(original)) = (self, detached) {
            updated.dir.adopt_children(original.dir);
        }
    }

    pub fn new_dir(name: String, dir: InodeDir) -> Self {
        Dir(Box::new(NamedDir::new(name, dir)))
    }

    pub fn new_file(name: String, file: InodeFile) -> Self {
        File(Box::new(NamedFile::new(name, file)))
    }

    pub fn new_entry(name: String, id: i64) -> Self {
        FileEntry(Box::new(NamedEntry::new(name, id)))
    }

    pub fn is_dir(&self) -> bool {
        matches!(self, Dir(_))
    }

    pub fn is_file(&self) -> bool {
        !self.is_dir()
    }

    pub fn is_file_entry(&self) -> bool {
        matches!(self, FileEntry(_))
    }

    pub fn is_link(&self) -> bool {
        matches!(self, File(v) if v.file_type == FileType::Link)
    }

    pub fn id(&self) -> i64 {
        match self {
            File(f) => f.id(),
            Dir(d) => d.id(),
            FileEntry(e) => e.id,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            File(f) => &f.name,
            Dir(d) => &d.name,
            FileEntry(e) => &e.name,
        }
    }

    pub fn path_components(path: &str) -> CommonResult<Vec<String>> {
        if !Self::is_full_path(path) {
            return err_box!("Absolute path required, but got {}", path);
        }

        if path == PATH_SEPARATOR {
            Ok(vec![PATH_SEPARATOR.to_string()])
        } else {
            let components: Vec<String> = path.split(PATH_SEPARATOR).map(String::from).collect();

            if components.is_empty() {
                return err_box!("Path parsing failed: {}", path);
            }

            Ok(components)
        }
    }

    pub fn is_full_path(path: &str) -> bool {
        path.starts_with(PATH_SEPARATOR)
    }

    pub fn get_child(&self, name: &str) -> Option<&InodeView> {
        match self {
            File(_) => None,
            Dir(d) => d.get_child(name),
            FileEntry(_) => None,
        }
    }

    pub fn get_child_ptr(&mut self, name: &str) -> Option<InodePtr> {
        match self {
            File(_) => None,
            Dir(d) => d.get_child_ptr(name),
            FileEntry(_) => None,
        }
    }

    // Test and print for use. Memory copying occurs.
    pub fn children(&self) -> Vec<&InodeView> {
        let mut vec = Vec::with_capacity(8);
        if let Dir(d) = self {
            for item in d.children_iter() {
                vec.push(item)
            }
        }

        vec
    }

    pub fn child_len(&self) -> usize {
        match self {
            File(_) => 0,
            Dir(d) => d.children_iter().len(),
            FileEntry(..) => 0,
        }
    }

    // Add child nodes.
    pub fn add_child(&mut self, child: InodeView) -> CommonResult<InodePtr> {
        match self {
            File(f) => err_box!("Path not a dir: {}", f.name),
            Dir(d) => d.add_child(child),
            _ => err_box!("Inode type error: {}", self.name()),
        }
    }

    pub fn delete_child(&mut self, id: i64, name: &str) -> CommonResult<InodeView> {
        match self {
            File(f) => err_box!("Path not a dir: {}", f.name),
            Dir(d) => d.delete_child(id, name),
            _ => err_box!("Inode type error: {}", self.name()),
        }
    }

    pub fn mtime(&self) -> i64 {
        match self {
            File(f) => f.mtime(),
            Dir(d) => d.mtime(),
            FileEntry(..) => 0,
        }
    }

    pub fn ctime(&self) -> i64 {
        match self {
            File(f) => f.ctime(),
            Dir(d) => d.ctime(),
            FileEntry(..) => 0,
        }
    }

    pub fn update_mtime(&mut self, time: i64) {
        match self {
            File(f) => f.update_mtime(time),
            Dir(d) => d.update_mtime(time),
            FileEntry(..) => (),
        }
    }

    pub fn update_ctime(&mut self, time: i64) {
        match self {
            File(f) => f.update_ctime(time),
            Dir(d) => d.update_ctime(time),
            FileEntry(..) => (),
        }
    }

    pub fn incr_nlink(&mut self, ctime: i64) {
        match self {
            File(f) => {
                f.nlink += 1;
                f.update_ctime(ctime);
            }
            Dir(d) => {
                d.nlink += 1;
                d.update_ctime(ctime);
            }
            FileEntry(..) => (),
        }
    }

    pub fn dec_nlink(&mut self, ctime: i64) {
        match self {
            File(f) => {
                if f.nlink > 0 {
                    f.nlink -= 1;
                    f.update_ctime(ctime);
                }
            }
            Dir(d) => {
                if d.nlink > 0 {
                    d.nlink -= 1;
                    d.update_ctime(ctime);
                }
            }
            FileEntry(..) => (),
        }
    }

    pub fn set_parent_id(&mut self, parent_id: i64) {
        match self {
            File(f) => f.parent_id = parent_id,
            Dir(d) => d.parent_id = parent_id,
            FileEntry(..) => (),
        }
    }

    pub fn change_name(&mut self, new_name: String) {
        match self {
            File(f) => f.name = new_name,
            Dir(d) => d.name = new_name,
            FileEntry(e) => e.name = new_name,
        }
    }

    pub fn atime(&self) -> i64 {
        match self {
            File(f) => f.atime(),
            Dir(d) => d.atime(),
            FileEntry(..) => 0,
        }
    }

    pub fn as_dir_mut(&mut self) -> CommonResult<&mut InodeDir> {
        match self {
            File(_) => err_box!("Not a dir"),
            Dir(d) => Ok(d),
            _ => err_box!("Inode type error: {}", self.name()),
        }
    }

    pub fn as_dir_ref(&self) -> CommonResult<&InodeDir> {
        match self {
            File(_) => err_box!("Not a dir"),
            Dir(d) => Ok(d),
            _ => err_box!("Inode type error: {}", self.name()),
        }
    }

    /// Client ids marked as writing this inode; empty for anything but a file.
    pub fn writer_clients(&self) -> Vec<String> {
        match self {
            InodeView::File(file) => file.writer_clients(),
            _ => Vec::new(),
        }
    }

    pub fn as_file_ref(&self) -> CommonResult<&InodeFile> {
        match self {
            File(f) => Ok(f),
            Dir(_) => err_box!("Not a file"),
            _ => err_box!("Inode type error: {}", self.name()),
        }
    }

    pub fn as_file_mut(&mut self) -> CommonResult<&mut InodeFile> {
        match self {
            File(f) => Ok(f),
            Dir(_) => err_box!("Not a file"),
            _ => err_box!("FileEntry is cannot be mutated: {}", self.name()),
        }
    }

    pub fn acl(&self) -> CommonResult<&AclFeature> {
        match self {
            File(f) => Ok(&f.features.acl),
            Dir(d) => Ok(&d.features.acl),
            FileEntry(..) => err_box!("FileEntry does not support ACL access: {}", self.name()),
        }
    }

    pub fn acl_mut(&mut self) -> CommonResult<&mut AclFeature> {
        match self {
            File(f) => Ok(&mut f.features.acl),
            Dir(d) => Ok(&mut d.features.acl),
            FileEntry(..) => err_box!("FileEntry does not support mutable ACL access"),
        }
    }

    pub fn storage_policy(&self) -> CommonResult<&StoragePolicy> {
        match self {
            File(f) => Ok(&f.storage_policy),
            Dir(d) => Ok(&d.storage_policy),
            FileEntry(..) => {
                err_box!(
                    "FileEntry does not support storage policy access: {}",
                    self.name()
                )
            }
        }
    }

    pub fn storage_policy_mut(&mut self) -> CommonResult<&mut StoragePolicy> {
        match self {
            File(f) => Ok(&mut f.storage_policy),
            Dir(d) => Ok(&mut d.storage_policy),
            FileEntry(..) => err_box!("FileEntry does not support mutable storage policy access"),
        }
    }

    /// Trash entries are governed by trash retention, not by TTL cleanup.
    ///
    /// `FileEntry` is a directory edge rather than a stored inode, so it never
    /// carries the marker and is reported as a non-trash entry.
    pub fn is_trash_entry(&self) -> bool {
        if self.is_file_entry() {
            return false;
        }
        self.x_attr()
            .map(|x_attr| x_attr.contains_key(crate::master::meta::trash::TRASH_XATTR_ORIGIN))
            .unwrap_or(false)
    }

    pub fn expiration_ms(&self) -> CommonResult<Option<i64>> {
        if self.is_trash_entry() {
            return Ok(None);
        }
        let sp = self.storage_policy()?;
        // Releasing a `Free` file drops its Curvine copy, so an UFS-only file
        // has no TTL work left. Keep indexing it until the release completes,
        // otherwise a cached file would be evicted from the scan too early.
        if matches!(self, File(_)) && sp.ttl_action == TtlAction::Free && !sp.cv_exists() {
            return Ok(None);
        }
        if sp.ttl_ms > 0 && sp.ttl_action != TtlAction::None {
            Ok(Some(self.mtime().saturating_add(sp.ttl_ms)))
        } else {
            Ok(None)
        }
    }

    pub fn is_expired(&self) -> CommonResult<bool> {
        Ok(match self.expiration_ms()? {
            Some(expiration_ms) => LocalTime::mills() as i64 > expiration_ms,
            None => false,
        })
    }

    pub(crate) fn cache_quota(&self) -> Option<u64> {
        let Dir(dir) = self else { return None };
        let bytes = dir
            .features
            .x_attr
            .get(curvine_model::USER_QUOTA_BYTES_XATTR)?;
        curvine_model::parse_cache_quota(bytes).ok()
    }

    pub fn x_attr(&self) -> CommonResult<&HashMap<String, Vec<u8>>> {
        match self {
            File(f) => Ok(&f.features.x_attr),
            Dir(d) => Ok(&d.features.x_attr),
            FileEntry(..) => err_box!("FileEntry does not support x_attr access: {}", self.name()),
        }
    }

    pub fn x_attr_mut(&mut self) -> CommonResult<&mut HashMap<String, Vec<u8>>> {
        match self {
            File(f) => Ok(&mut f.features.x_attr),
            Dir(d) => Ok(&mut d.features.x_attr),
            FileEntry(..) => err_box!("FileEntry does not support mutable x_attr access"),
        }
    }

    pub fn nlink(&self) -> CommonResult<u32> {
        match self {
            File(f) => Ok(f.nlink()),
            Dir(d) => Ok(d.nlink()),
            FileEntry(_) => err_box!("FileEntry does not support nlink: {}", self.name()),
        }
    }

    pub fn as_ptr(&mut self) -> InodePtr {
        InodePtr::from_ref(self)
    }

    pub fn set_attr(&mut self, opts: SetAttrOpts) -> CommonResult<()> {
        if let Some(owner) = opts.owner {
            self.acl_mut()?.owner = owner;
        }

        if let Some(group) = opts.group {
            self.acl_mut()?.group = group;
        }

        if let Some(mode) = opts.mode {
            self.acl_mut()?.mode = mode;
        }

        // Handle time modifications
        if let Some(atime) = opts.atime {
            match self {
                File(f) => f.atime = atime,
                Dir(d) => d.atime = atime,
                _ => (),
            }
        }

        if let Some(mtime) = opts.mtime {
            match self {
                File(f) => f.mtime = mtime,
                Dir(d) => d.mtime = mtime,
                _ => (),
            }
        }

        if let Some(ttl_ms) = opts.ttl_ms {
            self.storage_policy_mut()?.ttl_ms = ttl_ms;
        }

        if let Some(ttl_action) = opts.ttl_action {
            let storage_policy = self.storage_policy_mut()?;
            if storage_policy.ttl_action != TtlAction::Free {
                storage_policy.ttl_action = ttl_action;
            }
        }

        for attr in opts.add_x_attr {
            self.x_attr_mut()?.insert(attr.0, attr.1);
        }

        for key in opts.remove_x_attr {
            if key != INTERNAL_CTIME_XATTR {
                let _ = self.x_attr_mut()?.remove(&key);
            }
        }

        if let Some(ufs_mtime) = opts.ufs_mtime {
            if self.is_file() {
                self.storage_policy_mut()?.save_ufs(ufs_mtime);
            }
        }

        Ok(())
    }

    pub fn to_file_status(&self, path: &str) -> CommonResult<FileStatus> {
        match self {
            File(f) => {
                let acl = &f.features.acl;
                Ok(FileStatus {
                    id: self.id(),
                    path: path.to_owned(),
                    name: self.name().to_owned(),
                    is_dir: false,
                    mtime: self.mtime(),
                    atime: self.atime(),
                    children_num: 0,
                    is_complete: f.is_complete(),
                    len: f.len,
                    replicas: f.replicas as i32,
                    block_size: f.block_size as i64,
                    file_type: f.file_type,
                    x_attr: f.features.x_attr.clone(),
                    storage_policy: f.storage_policy.clone(),
                    owner: acl.owner.to_owned(),
                    group: acl.group.to_owned(),
                    mode: acl.mode,
                    nlink: f.nlink(),
                    target: f.target.clone(),
                })
            }

            Dir(d) => {
                let acl = &d.features.acl;
                Ok(FileStatus {
                    id: self.id(),
                    path: path.to_owned(),
                    name: self.name().to_owned(),
                    is_dir: true,
                    mtime: self.mtime(),
                    atime: self.atime(),
                    children_num: self.child_len() as i32,
                    is_complete: false,
                    len: d.children_len() as i64,
                    replicas: 0,
                    block_size: 0,
                    file_type: FileType::Dir,
                    x_attr: d.features.x_attr.clone(),
                    storage_policy: d.storage_policy.clone(),
                    owner: acl.owner.to_owned(),
                    group: acl.group.to_owned(),
                    mode: acl.mode,
                    nlink: d.nlink(),
                    target: None,
                })
            }

            FileEntry(_) => err_box!("FileEntry does not support to_file_status: {}", self.name()),
        }
    }

    /// Print directory structure, output is the same as the linux tree command
    /// example:
    /// .
    // ├── a1
    // ├── a2
    // └── a3
    //     └── b
    //         └── c
    pub fn print_tree(&self) {
        Self::print_tree0(self, "".to_string(), 0)
    }

    pub fn is_root(&self) -> bool {
        self.id() == ROOT_INODE_ID
    }

    fn print_tree0(inode: &InodeView, prefix: String, level: usize) {
        if level == 0 {
            println!(".")
        }

        let children = inode.children();
        for (index, item) in children.iter().enumerate() {
            if index == children.len() - 1 {
                println!("{}└── {}", prefix, item.name());
                if item.is_dir() {
                    let prefix_new = format!("{}    ", prefix);
                    Self::print_tree0(item, prefix_new, level + 1);
                }
            } else {
                println!("{}├── {}", prefix, item.name());
                if item.is_dir() {
                    let prefix_new = format!("{}│   ", prefix);
                    Self::print_tree0(item, prefix_new, level + 1);
                }
            }
        }
    }

    pub fn sum_hash(&self) -> CommonResult<u128> {
        let mut res: u128 = 0;
        let mut stack = LinkedList::new();
        stack.push_back(self);

        while let Some(v) = stack.pop_front() {
            let bytes = MetadataCodec::encode(v)?;
            if !v.is_root() {
                let hash = Utils::crc32(&bytes) as u128;
                res += hash
            }

            for child in v.children() {
                stack.push_front(child)
            }
        }

        Ok(res)
    }
}

impl Clone for InodeView {
    fn clone(&self) -> Self {
        match self {
            File(f) => File(f.clone()),
            Dir(d) => Dir(d.clone()),
            FileEntry(e) => FileEntry(e.clone()),
        }
    }
}

impl Debug for InodeView {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            File(v) => write!(f, "File(name={}, x={:?})", v.name, v.file),
            Dir(v) => write!(f, "Dir(name={}, x={:?})", v.name, v.dir),
            FileEntry(v) => write!(f, "FileEntry(name={}, id={})", v.name, v.id),
        }
    }
}

impl PartialEq for InodeView {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}

const TAG_FILE: u8 = 1;
const TAG_DIR: u8 = 2;
const TAG_ENTRY: u8 = 3;

impl Encode for InodeView {
    #[inline(always)]
    fn encode(&self, writer: &mut Writer) -> CodecResult<()> {
        match self {
            File(file) => {
                writer.put_u8(TAG_FILE)?;
                file.encode(writer)
            }
            Dir(dir) => {
                writer.put_u8(TAG_DIR)?;
                dir.encode(writer)
            }
            FileEntry(entry) => {
                writer.put_u8(TAG_ENTRY)?;
                entry.encode(writer)
            }
        }
    }
}

impl Decode for InodeView {
    #[inline(always)]
    fn decode(reader: &mut Reader<'_>) -> CodecResult<Self> {
        match reader.get_u8()? {
            TAG_FILE => Ok(File(Box::new(NamedFile::decode(reader)?))),
            TAG_DIR => Ok(Dir(Box::new(NamedDir::decode(reader)?))),
            TAG_ENTRY => Ok(FileEntry(Box::new(NamedEntry::decode(reader)?))),
            other => Err(CodecError::invalid_tag("InodeView", other as i64)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_clone_preserves_persisted_fields_without_copying_children() {
        let mut inode = InodeView::new_dir("parent".into(), InodeDir::new(7001, 42));
        inode.set_parent_id(7000);
        inode.incr_nlink(43);
        inode
            .set_attr(SetAttrOpts {
                owner: Some("owner".into()),
                group: Some("group".into()),
                mode: Some(0o2750),
                atime: Some(45),
                mtime: Some(46),
                ttl_ms: Some(10_000),
                add_x_attr: HashMap::from([("user.research".into(), vec![1, 2, 3])]),
                ..Default::default()
            })
            .unwrap();
        inode
            .add_child(InodeView::new_dir("child".into(), InodeDir::new(7002, 44)))
            .unwrap();
        let copy = inode.clone_metadata();
        assert_eq!(inode.child_len(), 1);
        assert_eq!(copy.child_len(), 0);
        assert_eq!(
            MetadataCodec::encode(&inode).unwrap(),
            MetadataCodec::encode(&copy).unwrap()
        );
    }

    #[test]
    fn setattr_updates_ctime_when_mtime_is_omitted() {
        let mut inode = InodeView::new_file("file".to_string(), InodeFile::new(1, 1));
        inode
            .set_attr(SetAttrOpts {
                atime: Some(2),
                mtime: None,
                add_x_attr: HashMap::from([(
                    INTERNAL_CTIME_XATTR.to_string(),
                    3_i64.to_le_bytes().to_vec(),
                )]),
                ..Default::default()
            })
            .unwrap();

        let status = inode.to_file_status("/file").unwrap();
        assert_eq!(status.atime, 2);
        assert_eq!(status.mtime, 1);
        assert_eq!(status.ctime(), 3);
    }

    #[test]
    fn legacy_setattr_replay_keeps_ctime_fallback_deterministic() {
        let mut inode = InodeView::new_file("file".to_string(), InodeFile::new(1, 1));
        inode
            .set_attr(SetAttrOpts {
                atime: Some(2),
                ..Default::default()
            })
            .unwrap();

        let status = inode.to_file_status("/file").unwrap();
        assert_eq!(status.ctime(), status.mtime);
        assert!(!status.x_attr.contains_key(INTERNAL_CTIME_XATTR));
    }

    #[test]
    fn setattr_cannot_remove_internal_ctime() {
        let mut inode = InodeView::new_file("file".to_string(), InodeFile::new(1, 1));
        inode
            .set_attr(SetAttrOpts {
                add_x_attr: HashMap::from([(
                    INTERNAL_CTIME_XATTR.to_string(),
                    3_i64.to_le_bytes().to_vec(),
                )]),
                ..Default::default()
            })
            .unwrap();
        inode
            .set_attr(SetAttrOpts {
                remove_x_attr: vec![INTERNAL_CTIME_XATTR.to_string()],
                ..Default::default()
            })
            .unwrap();

        assert_eq!(inode.ctime(), 3);
    }

    #[test]
    fn mtime_and_nlink_updates_advance_persisted_ctime() {
        let mut inode = InodeView::new_file("file".to_string(), InodeFile::new(1, 1));
        inode
            .set_attr(SetAttrOpts {
                add_x_attr: HashMap::from([(
                    INTERNAL_CTIME_XATTR.to_string(),
                    2_i64.to_le_bytes().to_vec(),
                )]),
                ..Default::default()
            })
            .unwrap();

        inode.update_mtime(3);
        assert_eq!(inode.ctime(), 3);

        inode.incr_nlink(4);
        assert_eq!(inode.ctime(), 4);

        inode.dec_nlink(5);
        assert_eq!(inode.ctime(), 5);
    }

    #[test]
    fn setattr_reuses_persisted_ctime_during_replay() {
        let mut inode = InodeView::new_file("file".to_string(), InodeFile::new(1, 1));
        inode
            .set_attr(SetAttrOpts {
                atime: Some(2),
                add_x_attr: HashMap::from([(
                    INTERNAL_CTIME_XATTR.to_string(),
                    3_i64.to_le_bytes().to_vec(),
                )]),
                ..Default::default()
            })
            .unwrap();

        assert_eq!(inode.ctime(), 3);
    }

    use crate::master::meta::feature::WriteFeature;
    use crate::master::meta::BlockMeta;
    use curvine_codec::{Codec, CURRENT_VERSION};
    use curvine_model::{StorageState, StorageType};
    use std::collections::HashSet;

    fn frozen_file_inode() -> InodeView {
        let mut file = InodeFile::new(0x21, 0x0102);
        file.parent_id = 0x20;
        file.len = 0x0304;
        file.block_size = 0x1000;
        file.replicas = 2;
        file.nlink = 3;
        file.next_seq = 4;
        file.target = Some("ufs:/k".to_string());
        file.storage_policy = StoragePolicy {
            storage_type: StorageType::Disk,
            ttl_ms: 0x0506,
            ttl_action: TtlAction::Delete,
            ufs_mtime: 0x0708,
            state: StorageState::Cv,
        };
        file.features.x_attr = HashMap::from([("user.k".to_string(), vec![1u8, 2, 3])]);
        file.features.file_write = Some(WriteFeature {
            clients: HashSet::from(["w".to_string()]),
        });
        file.features.acl = AclFeature {
            owner: "o".to_string(),
            group: "g".to_string(),
            mode: 0o644,
        };
        file.blocks.push(BlockMeta::new(0x31, 0x0506));
        InodeView::new_file("f".to_string(), file)
    }

    fn frozen_dir_inode() -> InodeView {
        let mut dir = InodeDir::new(0x22, 0x0203);
        dir.parent_id = 0x20;
        dir.nlink = 2;
        dir.features.x_attr = HashMap::from([("user.k".to_string(), vec![9u8])]);
        dir.features.acl = AclFeature {
            owner: "o".to_string(),
            group: "g".to_string(),
            mode: 0o755,
        };
        dir.add_child(InodeView::new_entry("c".to_string(), 0x23))
            .unwrap();
        InodeView::new_dir("d".to_string(), dir)
    }

    fn frozen_entry_inode() -> InodeView {
        InodeView::new_entry("e".to_string(), 0x24)
    }

    // Frozen v1 record: header, TAG_FILE, name, InodeFile(id .. target).
    const FROZEN_FILE_RECORD: &[u8] = &[
        0x81, 0x01, 0x01, 0x00, 0x00, 0x00, 0x66, 0x21, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x03, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x02, 0x04, 0x06, 0x05, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x01, 0x08, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00,
        0x00, 0x06, 0x00, 0x00, 0x00, 0x75, 0x73, 0x65, 0x72, 0x2e, 0x6b, 0x03, 0x00, 0x00, 0x00,
        0x01, 0x02, 0x03, 0x01, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x77, 0x01, 0x00,
        0x00, 0x00, 0x6f, 0x01, 0x00, 0x00, 0x00, 0x67, 0xa4, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00,
        0x00, 0x31, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06, 0x05, 0x00, 0x00, 0x01, 0x00,
        0x00, 0x03, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x01, 0x06, 0x00, 0x00, 0x00, 0x75,
        0x66, 0x73, 0x3a, 0x2f, 0x6b,
    ];

    // Frozen v1 record: header, TAG_DIR, name, InodeDir. The live child is
    // dropped because directory edges are persisted separately.
    const FROZEN_DIR_RECORD: &[u8] = &[
        0x81, 0x02, 0x01, 0x00, 0x00, 0x00, 0x64, 0x22, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x03, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x04, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x75, 0x73, 0x65, 0x72, 0x2e,
        0x6b, 0x01, 0x00, 0x00, 0x00, 0x09, 0x01, 0x00, 0x00, 0x00, 0x6f, 0x01, 0x00, 0x00, 0x00,
        0x67, 0xed, 0x01, 0x00, 0x00,
    ];

    // Frozen v1 record: header, TAG_FILE_ENTRY, name, id.
    const FROZEN_ENTRY_RECORD: &[u8] = &[
        0x81, 0x03, 0x01, 0x00, 0x00, 0x00, 0x65, 0x24, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];

    #[test]
    fn v1_file_record_bytes_are_frozen() {
        let bytes = Codec::encode(CURRENT_VERSION, &frozen_file_inode()).unwrap();
        assert_eq!(bytes.as_slice(), FROZEN_FILE_RECORD);
        assert_eq!(bytes[0], 0x81);

        let decoded: InodeView = Codec::decode(FROZEN_FILE_RECORD).unwrap();
        let InodeView::File(file) = decoded else {
            panic!("expected a File record");
        };
        assert_eq!(file.name, "f");
        assert_eq!(file.id, 0x21);
        assert_eq!(file.parent_id, 0x20);
        assert_eq!(file.len, 0x0304);
        assert_eq!(file.target.as_deref(), Some("ufs:/k"));
        assert_eq!(file.blocks.len(), 1);
    }

    #[test]
    fn v1_dir_record_bytes_are_frozen_and_carry_no_children() {
        let bytes = Codec::encode(CURRENT_VERSION, &frozen_dir_inode()).unwrap();
        assert_eq!(bytes.as_slice(), FROZEN_DIR_RECORD);

        let decoded: InodeView = Codec::decode(FROZEN_DIR_RECORD).unwrap();
        assert_eq!(decoded.child_len(), 0);
        let InodeView::Dir(dir) = &decoded else {
            panic!("expected a Dir record");
        };
        assert_eq!(dir.name, "d");
        assert_eq!(dir.id, 0x22);
    }

    #[test]
    fn v1_file_entry_record_bytes_are_frozen() {
        let bytes = Codec::encode(CURRENT_VERSION, &frozen_entry_inode()).unwrap();
        assert_eq!(bytes.as_slice(), FROZEN_ENTRY_RECORD);

        let decoded: InodeView = Codec::decode(FROZEN_ENTRY_RECORD).unwrap();
        assert_eq!(decoded.name(), "e");
        assert_eq!(decoded.id(), 0x24);
    }
}
