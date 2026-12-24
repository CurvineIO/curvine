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

use crate::ffi;
use curvine_rdma::RdmaError;
use std::io;
use std::os::raw::{c_char, c_int};

pub(crate) fn map_fi_error(fi_err: c_int) -> RdmaError {
    let code = fi_err.checked_abs().unwrap_or(i32::MAX);
    let mut buf = [0 as c_char; 256];
    let kind = unsafe {
        ffi::cvfi_error_message(code, buf.as_mut_ptr(), buf.len());
        ffi::cvfi_error_kind(code)
    };
    let msg = unsafe { std::ffi::CStr::from_ptr(buf.as_ptr()) }
        .to_string_lossy()
        .into_owned();
    match kind {
        ffi::CVFI_ERR_UNSUPPORTED => RdmaError::Unsupported(msg),
        ffi::CVFI_ERR_INVALID_CONFIG => RdmaError::InvalidConfig(msg),
        ffi::CVFI_ERR_MEMORY => RdmaError::Memory(msg),
        ffi::CVFI_ERR_PERMISSION_DENIED => RdmaError::PermissionDenied(msg),
        ffi::CVFI_ERR_NOT_CONNECTED => RdmaError::NotConnected,
        ffi::CVFI_ERR_QUEUE_FULL => RdmaError::QueueFull,
        ffi::CVFI_ERR_TIMEOUT => RdmaError::Timeout,
        ffi::CVFI_ERR_OK => RdmaError::Io(io::Error::other("unknown libfabric error")),
        _ => {
            if code > 0 && code < 256 {
                RdmaError::Io(io::Error::from_raw_os_error(code))
            } else {
                RdmaError::Io(io::Error::other(format!("libfabric error {code}: {msg}")))
            }
        }
    }
}
