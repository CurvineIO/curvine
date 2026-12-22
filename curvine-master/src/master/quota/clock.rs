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

use std::sync::{
    atomic::{AtomicU64, Ordering},
    OnceLock,
};

// Lazy pages cap even sparse IDs at 128 MiB of bits. Folding high bits may
// share a second chance, never eligibility, accounting or inode identity.
const PAGE_WORDS: usize = 1024;
const PAGES: usize = 1 << 14;
pub(crate) struct Clock(Box<[OnceLock<Box<[AtomicU64; PAGE_WORDS]>>]>);

impl Clock {
    pub(crate) fn new() -> Self {
        Self((0..PAGES).map(|_| OnceLock::new()).collect())
    }

    fn slot(&self, id: i64) -> (&OnceLock<Box<[AtomicU64; PAGE_WORDS]>>, usize, u64) {
        let id = id as u64;
        let bit = (id ^ (id >> 30) ^ (id >> 60)) as usize;
        (
            &self.0[(bit >> 16) % PAGES],
            (bit >> 6) % PAGE_WORDS,
            1 << (bit % 64),
        )
    }

    pub(crate) fn touch(&self, id: i64) {
        let (page, word, mask) = self.slot(id);
        let bits = page.get_or_init(|| Box::new([const { AtomicU64::new(0) }; PAGE_WORDS]));
        if bits[word].load(Ordering::Relaxed) & mask == 0 {
            bits[word].fetch_or(mask, Ordering::Relaxed);
        }
    }

    pub(crate) fn take(&self, id: i64) -> bool {
        let (page, word, mask) = self.slot(id);
        page.get()
            .is_some_and(|bits| bits[word].fetch_and(!mask, Ordering::Relaxed) & mask != 0)
    }
}
