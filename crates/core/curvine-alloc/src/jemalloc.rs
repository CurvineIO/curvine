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

use std::ffi::{CStr, CString};

pub type Allocator = tikv_jemallocator::Jemalloc;

pub const fn allocator() -> Allocator {
    tikv_jemallocator::Jemalloc
}

/// How long freed pages stay dirty (then muzzy) before being returned.
/// jemalloc's 10 s default lets a burst of frees pile up: with background
/// threads enabled, application threads stop purging inline, so a restore
/// peaked higher than without them.
const DECAY_MS: isize = 1_000;

/// Starts jemalloc's background purge threads, which return freed pages to the
/// OS on a timer, and shortens the decay they purge on. Without the threads a
/// page is purged only when its arena allocates again, so memory freed by a
/// burst (a master restore builds and drops a copy of the namespace) stays
/// resident while the process idles.
///
/// Leaves everything alone when `MALLOC_CONF` / `_RJEM_MALLOC_CONF` already
/// sets `background_thread` or a decay. Returns whether it changed anything.
pub fn enable_background_purge() -> Result<bool, String> {
    let operator_chose = ["MALLOC_CONF", "_RJEM_MALLOC_CONF"]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|conf| sets_purge_option(&conf)));
    if operator_chose {
        return Ok(false);
    }

    // Default for arenas created from now on, then every arena that exists.
    write(c"arenas.dirty_decay_ms", DECAY_MS)?;
    write(c"arenas.muzzy_decay_ms", DECAY_MS)?;
    let narenas: u32 = read(c"arenas.narenas")?;
    for index in 0..narenas {
        for kind in ["dirty", "muzzy"] {
            let name = CString::new(format!("arena.{index}.{kind}_decay_ms"))
                .map_err(|e| e.to_string())?;
            // An arena not created yet refuses; it starts with the new default.
            let _ = write(&name, DECAY_MS);
        }
    }
    write(c"background_thread", true)?;
    Ok(true)
}

/// Whether a jemalloc `name:value,...` option string sets one of the options
/// `enable_background_purge` would. Names are matched whole, so for instance
/// `max_background_threads` does not count as `background_thread`.
fn sets_purge_option(conf: &str) -> bool {
    conf.split(',').any(|option| {
        let name = option.split(':').next().unwrap_or_default().trim();
        matches!(
            name,
            "background_thread" | "dirty_decay_ms" | "muzzy_decay_ms"
        )
    })
}

fn write<T>(name: &CStr, mut value: T) -> Result<(), String> {
    // SAFETY: `name` is NUL-terminated and `value` is a live `T` of the size
    // the named mallctl takes (bool for flags, ssize_t for decay times).
    let rc = unsafe {
        tikv_jemalloc_sys::mallctl(
            name.as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            (&raw mut value).cast(),
            std::mem::size_of::<T>(),
        )
    };
    match rc {
        0 => Ok(()),
        rc => Err(format!("mallctl({}) returned {rc}", name.to_string_lossy())),
    }
}

fn read<T: Default>(name: &CStr) -> Result<T, String> {
    let mut value = T::default();
    let mut len = std::mem::size_of::<T>();
    // SAFETY: reads a mallctl of type `T` into a `T` of the reported size.
    let rc = unsafe {
        tikv_jemalloc_sys::mallctl(
            name.as_ptr(),
            (&raw mut value).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    match rc {
        0 => Ok(value),
        rc => Err(format!("mallctl({}) returned {rc}", name.to_string_lossy())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn background_purge_turns_on_the_threads_and_short_decay() {
        if std::env::var("MALLOC_CONF").is_ok() || std::env::var("_RJEM_MALLOC_CONF").is_ok() {
            return;
        }
        assert_eq!(enable_background_purge(), Ok(true));
        assert!(read::<bool>(c"background_thread").unwrap());
        assert_eq!(read::<isize>(c"arenas.dirty_decay_ms").unwrap(), DECAY_MS);
        assert_eq!(read::<isize>(c"arenas.muzzy_decay_ms").unwrap(), DECAY_MS);
        assert_eq!(read::<isize>(c"arena.0.dirty_decay_ms").unwrap(), DECAY_MS);
    }

    #[test]
    fn only_whole_purge_option_names_leave_the_settings_alone() {
        assert!(sets_purge_option("background_thread:false"));
        assert!(sets_purge_option("narenas:4, dirty_decay_ms:5000"));
        assert!(sets_purge_option("prof:true,muzzy_decay_ms:0"));
        assert!(!sets_purge_option("max_background_threads:1"));
        assert!(!sets_purge_option("narenas:4,abort_conf:true"));
        assert!(!sets_purge_option(""));
    }
}
