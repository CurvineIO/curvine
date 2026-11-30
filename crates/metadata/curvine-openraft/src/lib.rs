// Copyright 2026 OPPO.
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

//! Standalone openraft capability lab.
//!
//! The crate is a workspace member but intentionally excluded from
//! `default-members`, so normal workspace builds do not compile it.

mod lab_error;
pub use lab_error::LabError;

mod types;
pub use types::*;

pub type LabResult<T> = std::result::Result<T, LabError>;
