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

use crate::common::LocalTime;
use crate::runtime::LoopTask;
use crate::CommonResult;
use log::warn;
use std::thread;
use std::time::Duration;

// Schedules execution threads
pub struct ScheduledExecutor {
    interval_ms: u64,
    thread_name: String,
}

impl ScheduledExecutor {
    pub fn new(thread_name: impl Into<String>, interval_ms: u64) -> Self {
        Self {
            thread_name: thread_name.into(),
            interval_ms,
        }
    }

    pub fn start<T>(self, task: T) -> CommonResult<()>
    where
        T: LoopTask + Send + 'static,
    {
        let name = self.thread_name.to_string();
        let builder = thread::Builder::new().name(name.clone());
        let interval_ms = self.interval_ms;
        builder.spawn(move || {
            Self::loop0(interval_ms, name, task);
        })?;

        Ok(())
    }

    /// Longest single sleep while idle.
    ///
    /// The idle wait is sliced so a terminate request is observed within this
    /// bound instead of after a whole interval, which can be tens of seconds.
    const IDLE_SLICE: Duration = Duration::from_millis(50);

    pub fn loop0<T>(interval_ms: u64, name: String, task: T)
    where
        T: LoopTask + Send + 'static,
    {
        let mut next_ms = LocalTime::mills() + interval_ms;
        while !task.terminate() {
            if LocalTime::mills() >= next_ms {
                if let Err(e) = task.run() {
                    // An error occurs only logging.
                    warn!("Scheduler thread {}, run fail: {}", name, e);
                }
                next_ms = LocalTime::mills() + interval_ms;
            }

            let mut remaining = Duration::from_millis(next_ms.saturating_sub(LocalTime::mills()));
            while remaining >= Duration::from_millis(1) && !task.terminate() {
                let slice = remaining.min(Self::IDLE_SLICE);
                thread::sleep(slice);
                remaining -= slice;
            }
        }
    }
}
