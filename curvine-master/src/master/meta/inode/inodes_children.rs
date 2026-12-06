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
use std::slice::Iter;
use std::vec;

/// A child ordered and looked up by its own name, so the name is stored once.
/// Keying a map by a separate `String` kept a second copy of every name in the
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

#[derive(Debug, Clone)]
pub enum InodeChildren {
    List(Vec<Box<InodeView>>),
    Map(BTreeSet<NamedChild>),
}

impl InodeChildren {
    pub fn new_list() -> Self {
        InodeChildren::List(vec![])
    }

    pub fn new_map() -> Self {
        InodeChildren::Map(BTreeSet::new())
    }

    /// Children of one directory built in a single pass from entries already
    /// sorted by name without duplicates, the order a restore reads the edges
    /// column family in. Also returns pointers to the directories among them.
    ///
    /// Bulk construction sorts nothing (the input is ordered) and packs the
    /// tree nodes full, where per-entry inserts walk the tree for every child
    /// and leave nodes partly empty.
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
        (InodeChildren::Map(set), dirs)
    }

    // Search for whether the current inode name exists.
    fn search_by_name(list: &[Box<InodeView>], name: &str) -> Result<usize, usize> {
        list.binary_search_by(|f| f.name().cmp(name))
    }

    /// Get children matching glob pattern (e.g., "*.txt", "dir*")
    pub fn get_child_by_glob_pattern<'a>(
        &'a self,
        glob_pattern: &'a Pattern,
    ) -> Option<Vec<&'a InodeView>> {
        let matches = self
            .iter()
            .filter(|child| glob_pattern.matches(child.name()))
            .collect();
        Some(matches)
    }

    pub fn get_child_ptr_by_glob_pattern(&self, glob_pattern: &Pattern) -> Option<Vec<InodePtr>> {
        self.get_child_by_glob_pattern(glob_pattern)
            .map(|children| {
                children
                    .iter()
                    .map(|child_ref| InodePtr::from_ref(*child_ref)) // Deref &&InodeView -> &InodeView
                    .collect()
            })
    }

    pub fn get_child(&self, name: &str) -> Option<&InodeView> {
        match self {
            InodeChildren::List(list) => {
                let index = Self::search_by_name(list, name);
                match index {
                    Err(_) => None,
                    Ok(v) => Some(&list[v]),
                }
            }
            InodeChildren::Map(set) => set.get(name).map(|child| &**child),
        }
    }

    pub fn get_child_ptr(&self, name: &str) -> Option<InodePtr> {
        self.get_child(name).map(InodePtr::from_ref)
    }

    pub fn delete_child(&mut self, child_id: i64, child_name: &str) -> CommonResult<InodeView> {
        let removed = match self {
            InodeChildren::List(list) => {
                let index = Self::search_by_name(list, child_name);
                match index {
                    Ok(v) => Some(list.remove(v)),
                    Err(_) => None,
                }
            }

            InodeChildren::Map(set) => set.take(child_name).map(NamedChild::into_inner),
        };

        match removed {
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
        match self {
            InodeChildren::List(list) => {
                let start = opts
                    .start_after
                    .as_ref()
                    .map(|a| match Self::search_by_name(list, a) {
                        Ok(i) => i + 1,
                        Err(i) => i,
                    })
                    .unwrap_or(0);
                let slice = &list[start..];
                let n = opts.limit.unwrap_or(slice.len());
                let page = slice.iter().take(n).map(|b| b.as_ref()).collect();
                (page, slice.len() > n)
            }

            InodeChildren::Map(set) => {
                let mut iter = opts.start_after.as_ref().map_or(
                    set.range::<str, _>((Bound::Unbounded, Bound::Unbounded)),
                    |a| set.range::<str, _>((Bound::Excluded(a.as_str()), Bound::Unbounded)),
                );
                let n = opts.limit.unwrap_or(usize::MAX);
                let page = iter.by_ref().take(n).map(|child| &**child).collect();
                (page, iter.next().is_some())
            }
        }
    }

    pub fn add_child(&mut self, inode: InodeView) -> CommonResult<InodePtr> {
        let inode = Box::new(inode);
        // Assert that it should not be FileEntry
        match self {
            InodeChildren::List(list) => {
                let index = Self::search_by_name(list, inode.name());
                match index {
                    Err(v) => {
                        list.insert(v, inode);
                        let cur_node = list[v].as_ref();
                        Ok(InodePtr::from_ref(cur_node))
                    }

                    Ok(_) => {
                        err_box!("Child {} already exists", inode.name())
                    }
                }
            }

            InodeChildren::Map(set) => {
                if inode.is_file() {
                    // Store a lightweight FileEntry, but return an owned pointer
                    // to the complete object.
                    let entry = InodeView::new_entry(inode.name().to_string(), inode.id());
                    if !set.insert(NamedChild::new(Box::new(entry))) {
                        return err_box!("Child {} already exists", inode.name());
                    }
                    Ok(InodePtr::from_owned(*inode))
                } else {
                    // Directory: move it into the set. The boxed node does not
                    // move when the set rebalances, so the pointer stays valid.
                    if set.contains(inode.name()) {
                        return err_box!("Child {} already exists", inode.name());
                    }
                    let ptr = InodePtr::from_ref(inode.as_ref());
                    set.insert(NamedChild::new(inode));
                    Ok(ptr)
                }
            }
        }
    }

    pub fn iter(&self) -> ChildrenIter<'_> {
        match self {
            InodeChildren::List(list) => ChildrenIter {
                len: list.len(),
                inner: InnerIter::List(list.iter()),
            },

            InodeChildren::Map(set) => ChildrenIter {
                len: set.len(),
                inner: InnerIter::Map(set.iter()),
            },
        }
    }

    pub fn len(&self) -> usize {
        match self {
            InodeChildren::List(list) => list.len(),
            InodeChildren::Map(set) => set.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for InodeChildren {
    fn default() -> Self {
        Self::new_map()
    }
}

enum InnerIter<'a> {
    List(Iter<'a, Box<InodeView>>),
    Map(btree_set::Iter<'a, NamedChild>),
}

pub struct ChildrenIter<'a> {
    len: usize,
    inner: InnerIter<'a>,
}

impl ChildrenIter<'_> {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'a> Iterator for ChildrenIter<'a> {
    type Item = &'a InodeView;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            InnerIter::List(list) => list.next().map(|child| child.as_ref()),
            InnerIter::Map(set) => set.next().map(|child| &**child),
        }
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
        let mut children = InodeChildren::new_map();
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
        let globbed = children.get_child_by_glob_pattern(&pattern).unwrap();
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
        let mut children = InodeChildren::new_map();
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
        assert!(children.get_child("a.txt").unwrap().is_file_entry());

        let dir_ids: Vec<_> = dirs.iter().map(|ptr| ptr.as_ref().id()).collect();
        assert_eq!(dir_ids, vec![11, 13]);
        for ptr in &dirs {
            let found = children.get_child(ptr.as_ref().name()).unwrap();
            assert_eq!(found.id(), ptr.as_ref().id());
        }
    }
}
