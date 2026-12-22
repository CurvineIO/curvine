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

use curvine_core_error::CommonResult;
use curvine_fs_api::Path;
use curvine_model::{parse_cache_quota, SetAttrOptsBuilder, USER_QUOTA_BYTES_XATTR as KEY};
use curvine_unified_fs::UnifiedFileSystem;
use std::num::NonZeroU64;

#[derive(Debug)]
pub enum QuotaCommand {
    Quota {
        paths: Vec<String>,
        set: Option<NonZeroU64>,
        clear: bool,
    },
}

pub fn parse_quota(value: &str) -> Result<NonZeroU64, &'static str> {
    use curvine_runtime::common::ByteUnit;

    const INVALID: &str =
        "expected a positive size in bytes or KB, MB, GB, TB, PB within u64 range";
    let value = value.trim();
    let number = value.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    // Use ByteUnit's binary scales without its lossy, saturating f64 conversion.
    let scale = match value[number.len()..].to_ascii_uppercase().as_str() {
        "" | "B" => ByteUnit::B,
        "K" | "KB" | "KIB" => ByteUnit::KB,
        "M" | "MB" | "MIB" => ByteUnit::MB,
        "G" | "GB" | "GIB" => ByteUnit::GB,
        "T" | "TB" | "TIB" => ByteUnit::TB,
        "P" | "PB" | "PIB" => ByteUnit::PB,
        _ => return Err(INVALID),
    };
    let number = number.trim_end();
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let whole = whole.parse::<u64>().map_err(|_| INVALID)?;
    let mut extra = 0;
    // Fold from the right so extra stays below scale. The product is aligned
    // to a power of two, so adding the fractional bytes cannot overflow.
    for digit in fraction.bytes().rev() {
        if !digit.is_ascii_digit() {
            return Err(INVALID);
        }
        extra = (u64::from(digit - b'0') * scale + extra) / 10;
    }
    let bytes = whole.checked_mul(scale).ok_or(INVALID)?;
    NonZeroU64::new(bytes + extra).ok_or(INVALID)
}

impl QuotaCommand {
    pub async fn execute(&self, client: UnifiedFileSystem) -> CommonResult<()> {
        match self {
            QuotaCommand::Quota { paths, set, clear } => {
                let rpc = client.fs_client();
                let update = set.is_some() || *clear;
                if update && paths.len() != 1 {
                    return Err("quota changes require exactly one path".into());
                }
                for raw in paths {
                    let path = Path::from_str(raw)?;
                    if !path.is_cv() {
                        return Err("use a Curvine directory path".into());
                    }
                    let status = if update {
                        let opts = SetAttrOptsBuilder::new();
                        let opts = match set {
                            Some(bytes) => opts.add_x_attr(KEY, bytes.to_string().into_bytes()),
                            None => opts.remove_x_attr(KEY),
                        };
                        rpc.set_attr(&path, opts.build()).await?
                    } else {
                        rpc.file_status(&path).await?
                    };
                    if !status.is_dir {
                        return Err(format!("expected a directory: {raw}").into());
                    }
                    let limit = status
                        .x_attr
                        .get(KEY)
                        .map(|v| parse_cache_quota(v))
                        .transpose()?;
                    let label = limit.map_or_else(|| "unset".to_string(), |v| v.to_string());
                    if update || limit.is_none() {
                        println!("{raw} quota_bytes={label}");
                        continue;
                    }
                    let summary = match client.get_content_summary_cv(&path).await {
                        Ok(s) => s,
                        Err(curvine_error::FsError::SnapshotNotReady(_)) => {
                            println!(
                                "{raw} quota_bytes={label} cache_bytes=unknown snapshot=pending quota_available=false"
                            );
                            continue;
                        }
                        Err(e) => return Err(e.into()),
                    };
                    let display = |bytes: Option<u64>| {
                        bytes.map_or_else(|| "unknown".to_string(), |v| v.to_string())
                    };
                    let excess = summary
                        .cache_bytes
                        .zip(limit)
                        .map(|(used, limit)| used.saturating_sub(limit));
                    let generation = summary.snapshot.as_ref().map(|s| s.generation);
                    let quota_available = summary.snapshot.is_some() && !summary.is_degraded();
                    println!(
                        "{raw} quota_bytes={label} cache_bytes={} reserved_bytes={} releasing_bytes={} excess_bytes={} generation={} degraded={} quota_available={}",
                        display(summary.cache_bytes),
                        display(summary.cache_reserved_bytes),
                        display(summary.cache_releasing_bytes),
                        display(excess),
                        display(generation),
                        summary.is_degraded(),
                        quota_available
                    );
                }
                Ok(())
            }
        }
    }
}
