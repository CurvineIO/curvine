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
use std::collections::btree_map::{Entry, Values};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::slice::Iter;
use std::vec;

#[derive(Debug, Clone)]
pub enum InodeChildren {
    List(Vec<Box<InodeView>>),
    Map(BTreeMap<String, Box<InodeView>>),
}

impl InodeChildren {
    pub fn new_list() -> Self {
        InodeChildren::List(vec![])
    }

    pub fn new_map() -> Self {
        InodeChildren::Map(BTreeMap::new())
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
        let map: BTreeMap<String, Box<InodeView>> = children
            .into_iter()
            .map(|child| {
                let child = Box::new(child);
                if child.is_dir() {
                    // The boxed node keeps its address when the box moves.
                    dirs.push(InodePtr::from_ref(child.as_ref()));
                }
                (child.name().to_owned(), child)
            })
            .collect();
        (InodeChildren::Map(map), dirs)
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
        match self {
            InodeChildren::List(list) => {
                let mut matches: Vec<&'a InodeView> = Vec::new();
                for child in list {
                    if glob_pattern.matches(child.name()) {
                        matches.push(child.as_ref());
                    }
                }
                Some(matches)
            }
            InodeChildren::Map(map) => {
                let mut matches: Vec<&'a InodeView> = Vec::new();
                for child in map.values() {
                    if glob_pattern.matches(child.name()) {
                        matches.push(child.as_ref());
                    }
                }
                Some(matches)
            }
        }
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
            InodeChildren::Map(map) => map.get(name).map(|x| x.as_ref()),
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

            InodeChildren::Map(map) => map.remove(child_name),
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

            InodeChildren::Map(map) => {
                let range = opts.start_after.as_ref().map_or(
                    map.range::<str, _>((Bound::Unbounded, Bound::Unbounded)),
                    |a| map.range::<str, _>((Bound::Excluded(a.as_str()), Bound::Unbounded)),
                );
                let n = opts.limit.unwrap_or(usize::MAX);
                let mut iter = range;
                let page = iter.by_ref().take(n).map(|(_, v)| v.as_ref()).collect();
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

            InodeChildren::Map(map) => match map.entry(inode.name().to_owned()) {
                Entry::Vacant(v) => {
                    if inode.is_file() {
                        // Store lightweight FileEntry in map
                        v.insert(Box::new(InodeView::new_entry(
                            inode.name().to_string(),
                            inode.id(),
                        )));
                        // But return owned pointer to complete object
                        Ok(InodePtr::from_owned(*inode))
                    } else {
                        // Directory: move ownership into the map and return a reference.
                        let inserted = v.insert(inode);
                        Ok(InodePtr::from_ref(inserted.as_ref()))
                    }
                }

                Entry::Occupied(_) => {
                    err_box!("Child {} already exists", inode.name())
                }
            },
        }
    }

    pub fn iter(&self) -> ChildrenIter<'_> {
        match self {
            InodeChildren::List(list) => ChildrenIter {
                len: list.len(),
                inner: InnerIter::List(list.iter()),
            },

            InodeChildren::Map(map) => ChildrenIter {
                len: map.len(),
                inner: InnerIter::Map(map.values()),
            },
        }
    }

    pub fn len(&self) -> usize {
        match self {
            InodeChildren::List(list) => list.len(),
            InodeChildren::Map(map) => map.len(),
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
    Map(Values<'a, String, Box<InodeView>>),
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
        let next = match &mut self.inner {
            InnerIter::List(list) => list.next(),
            InnerIter::Map(map) => map.next(),
        };
        next.map(|x| x.as_ref())
    }
}
