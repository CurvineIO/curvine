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

use crate::master::meta::inode::{InodePtr, InodeView};
use curvine_core_error::{err_box, CommonResult};
use curvine_model::ListOptions;
use glob::Pattern;
use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::{btree_set, BTreeSet};
use std::ops::{Bound, Deref};

/// A child ordered and looked up by its own name, so the name is stored once.
/// Keying a set by a separate `String` kept a second copy of every name in the
/// namespace.
///
/// A child's name must not change while it sits in the set: renames remove the
/// child and insert an updated copy, they never rename a stored node in place.
#[derive(Debug, Clone)]
pub struct NamedChild(Box<InodeView>);

impl NamedChild {
    fn new(inode: Box<InodeView>) -> Self {
        Self(inode)
    }

    fn into_inner(self) -> Box<InodeView> {
        self.0
    }
}

impl Deref for NamedChild {
    type Target = InodeView;

    fn deref(&self) -> &InodeView {
        &self.0
    }
}

impl Borrow<str> for NamedChild {
    fn borrow(&self) -> &str {
        self.0.name()
    }
}

impl PartialEq for NamedChild {
    fn eq(&self, other: &Self) -> bool {
        self.0.name() == other.0.name()
    }
}

impl Eq for NamedChild {}

impl PartialOrd for NamedChild {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// Must agree with `str`'s order: lookups and ranges borrow the set as `&str`.
impl Ord for NamedChild {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.name().cmp(other.0.name())
    }
}

/// Children of one directory, ordered and looked up by name.
#[derive(Debug, Clone)]
pub struct InodeChildren {
    children: BTreeSet<NamedChild>,
}

impl InodeChildren {
    pub fn new() -> Self {
        Self {
            children: BTreeSet::new(),
        }
    }

    /// Children of one directory built in a single pass from entries already
    /// sorted by name without duplicates, the order a restore reads the edges
    /// column family in. Also returns pointers to the directories among them.
    ///
    /// Bulk construction builds the tree from the whole input at once, where
    /// per-entry inserts walk the tree for every child and leave nodes partly
    /// empty.
    pub fn from_sorted(children: Vec<InodeView>) -> (Self, Vec<InodePtr>) {
        let mut dirs = Vec::new();
        let set: BTreeSet<NamedChild> = children
            .into_iter()
            .map(|child| {
                let child = Box::new(child);
                if child.is_dir() {
                    // The boxed node keeps its address when the box moves.
                    dirs.push(InodePtr::from_ref(child.as_ref()));
                }
                NamedChild::new(child)
            })
            .collect();
        (Self { children: set }, dirs)
    }

    /// Get children matching glob pattern (e.g., "*.txt", "dir*")
    pub fn get_child_by_glob_pattern(&self, glob_pattern: &Pattern) -> Vec<&InodeView> {
        self.children
            .iter()
            .filter(|child| glob_pattern.matches(child.name()))
            .map(|child| &**child)
            .collect()
    }

    pub fn get_child_ptr_by_glob_pattern(&self, glob_pattern: &Pattern) -> Vec<InodePtr> {
        self.get_child_by_glob_pattern(glob_pattern)
            .iter()
            .map(|child_ref| InodePtr::from_ref(*child_ref)) // Deref &&InodeView -> &InodeView
            .collect()
    }

    pub fn get_child(&self, name: &str) -> Option<&InodeView> {
        self.children.get(name).map(|child| &**child)
    }

    pub fn get_child_ptr(&self, name: &str) -> Option<InodePtr> {
        self.get_child(name).map(InodePtr::from_ref)
    }

    pub fn delete_child(&mut self, child_id: i64, child_name: &str) -> CommonResult<InodeView> {
        match self.children.take(child_name).map(NamedChild::into_inner) {
            None => err_box!("Child {} not exists", child_name),
            Some(r) => {
                if r.id() != child_id {
                    err_box!(
                        "Inode status error, expect id {}, actually delete {}",
                        child_id,
                        r.id()
                    )
                } else {
                    Ok(*r)
                }
            }
        }
    }

    /// One page of children plus whether the directory holds more past it, so
    /// callers never infer the end from a short page: hidden entries can make a
    /// page shorter than `limit` while entries still follow.
    pub fn list_options(&self, opts: &ListOptions) -> (Vec<&InodeView>, bool) {
        let mut iter = opts.start_after.as_ref().map_or(
            self.children
                .range::<str, _>((Bound::Unbounded, Bound::Unbounded)),
            |a| {
                self.children
                    .range::<str, _>((Bound::Excluded(a.as_str()), Bound::Unbounded))
            },
        );
        let n = opts.limit.unwrap_or(usize::MAX);
        let page = iter.by_ref().take(n).map(|child| &**child).collect();
        (page, iter.next().is_some())
    }

    pub fn add_child(&mut self, inode: InodeView) -> CommonResult<InodePtr> {
        let inode = Box::new(inode);
        if inode.is_file() {
            // Store a lightweight FileEntry, but return an owned pointer
            // to the complete object.
            let entry = InodeView::new_entry(inode.name().to_string(), inode.id());
            if !self.children.insert(NamedChild::new(Box::new(entry))) {
                return err_box!("Child {} already exists", inode.name());
            }
            Ok(InodePtr::from_owned(*inode))
        } else {
            // Directory: move it into the set. The boxed node does not
            // move when the set rebalances, so the pointer stays valid.
            if self.children.contains(inode.name()) {
                return err_box!("Child {} already exists", inode.name());
            }
            let ptr = InodePtr::from_ref(inode.as_ref());
            self.children.insert(NamedChild::new(inode));
            Ok(ptr)
        }
    }

    pub fn iter(&self) -> ChildrenIter<'_> {
        ChildrenIter {
            len: self.children.len(),
            inner: self.children.iter(),
        }
    }

    pub fn len(&self) -> usize {
        self.children.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for InodeChildren {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ChildrenIter<'a> {
    len: usize,
    inner: btree_set::Iter<'a, NamedChild>,
}

impl ChildrenIter<'_> {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<'a> Iterator for ChildrenIter<'a> {
    type Item = &'a InodeView;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|child| &**child)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::master::meta::inode::{InodeDir, InodeFile};

    fn file(name: &str, id: i64) -> InodeView {
        InodeView::new_file(name.to_string(), InodeFile::new(id, 0))
    }

    fn dir(name: &str, id: i64) -> InodeView {
        InodeView::new_dir(name.to_string(), InodeDir::new(id, 0))
    }

    fn names(children: &InodeChildren) -> Vec<String> {
        children.iter().map(|c| c.name().to_string()).collect()
    }

    // Lookups, ordering, paging and removal go through the child's own name.
    #[test]
    fn children_are_found_ordered_and_removed_by_name() {
        let mut children = InodeChildren::new();
        for (i, name) in ["b", "a", "c.txt", "ab"].iter().enumerate() {
            children.add_child(file(name, 10 + i as i64)).unwrap();
        }
        children.add_child(dir("d", 20)).unwrap();

        assert_eq!(names(&children), vec!["a", "ab", "b", "c.txt", "d"]);
        assert!(children.get_child("ab").unwrap().is_file_entry());
        assert!(children.get_child("d").unwrap().is_dir());
        assert!(children.get_child("zz").is_none());
        assert!(children.add_child(file("b", 99)).is_err());

        let opts = ListOptions {
            start_after: Some("ab".to_string()),
            limit: Some(2),
        };
        let (page, more) = children.list_options(&opts);
        let page: Vec<_> = page.iter().map(|c| c.name()).collect();
        assert_eq!(page, vec!["b", "c.txt"]);
        assert!(more);

        let pattern = Pattern::new("*.txt").unwrap();
        let globbed = children.get_child_by_glob_pattern(&pattern);
        assert_eq!(globbed.len(), 1);

        let removed = children.delete_child(11, "a").unwrap();
        assert_eq!(removed.name(), "a");
        assert_eq!(names(&children), vec!["ab", "b", "c.txt", "d"]);
        assert_eq!(children.len(), 4);
    }

    // A directory pointer handed out by `add_child` must stay valid while the
    // set grows and rebalances around it.
    #[test]
    fn directory_pointer_survives_rebalancing() {
        let mut children = InodeChildren::new();
        let dir_ptr = children.add_child(dir("m", 1)).unwrap();
        for i in 0..10_000 {
            children
                .add_child(file(&format!("f{i:05}"), 100 + i))
                .unwrap();
        }
        assert_eq!(dir_ptr.as_ref().name(), "m");
        assert_eq!(dir_ptr.as_ref().id(), 1);
        let found = InodePtr::from_ref(children.get_child("m").unwrap());
        assert_eq!(found.as_ref().id(), 1);
    }

    // The restore builds a directory's children from its sorted edge list in
    // one pass: order is kept, only directories are returned as pointers, and
    // those pointers stay valid once the children sit in the set.
    #[test]
    fn from_sorted_keeps_order_and_returns_valid_directory_pointers() {
        let sorted = vec![file("a.txt", 10), dir("b", 11), file("c", 12), dir("d", 13)];
        let (children, dirs) = InodeChildren::from_sorted(sorted);

        assert_eq!(names(&children), vec!["a.txt", "b", "c", "d"]);
        assert_eq!(children.len(), 4);
        assert!(!children.get_child("a.txt").unwrap().is_dir());

        let dir_ids: Vec<_> = dirs.iter().map(|ptr| ptr.as_ref().id()).collect();
        assert_eq!(dir_ids, vec![11, 13]);
        for ptr in &dirs {
            let found = children.get_child(ptr.as_ref().name()).unwrap();
            assert_eq!(found.id(), ptr.as_ref().id());
        }
    }
}
