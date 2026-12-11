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

//! Shared UFS config, context, and transfer primitives for clients and adapters.

pub use curvine_core_error;

pub mod fs;

mod ufs_utils;
pub use self::ufs_utils::UfsUtils;

mod conf;
pub use self::conf::*;

mod egress;
pub use self::egress::{
    egress_retries_total, record_egress_retry, ufs_crosses_egress, EGRESS_GROUP_NONE,
    EGRESS_GROUP_PROPERTY,
};

pub const FOLDER_SUFFIX: &str = "/";

#[macro_export]
macro_rules! err_ufs {
    ($e:expr) => ({
        Err($crate::curvine_core_error::err_msg!($e).into())
    });

    ($f:tt, $($arg:expr),+) => ({
        $crate::curvine_core_error::err_box!(format!($f, $($arg),+))
    });
}
