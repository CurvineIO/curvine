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

#![allow(clippy::should_implement_trait)]

use crate::CommonResult;
use serde::de::{Unexpected, Visitor};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

// The latest units supported are milliseconds, so DurationUnit saves the number of milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Default)]
pub struct DurationUnit(u64);

impl DurationUnit {
    pub const MILLISECONDS: u64 = 1;
    pub const SECONDS: u64 = 1000 * Self::MILLISECONDS;
    pub const MINUTE: u64 = 60 * Self::SECONDS;
    pub const HOUR: u64 = 60 * Self::MINUTE;
    pub const DAY: u64 = 24 * Self::HOUR;

    pub fn new(ms: u64) -> Self {
        DurationUnit(ms)
    }
    pub fn duration_to_ms(d: Duration) -> u64 {
        let nanos = u64::from(d.subsec_nanos());
        d.as_secs() * 1_000 + (nanos / 1_000_000)
    }

    pub fn as_millis(&self) -> u64 {
        self.0
    }

    pub fn as_duration(&self) -> Duration {
        Duration::from_millis(self.0)
    }

    pub fn as_seconds(&self) -> u64 {
        self.0 / Self::SECONDS
    }

    pub fn as_minutes(&self) -> u64 {
        self.0 / Self::MINUTE
    }

    pub fn as_hours(&self) -> u64 {
        self.0 / Self::HOUR
    }

    pub fn as_days(&self) -> u64 {
        self.0 / Self::DAY
    }

    pub fn from_str(dur_str: &str) -> CommonResult<Self> {
        let dur_str = dur_str.trim().to_lowercase();
        if dur_str.is_empty() || dur_str.starts_with('-') {
            return err_box!("invalid duration string: {}", dur_str);
        }
        if !dur_str.is_ascii() {
            return err_box!("unexpect ascii string: {}", dur_str);
        }

        let size_len = dur_str
            .to_string()
            .chars()
            .take_while(|c| char::is_ascii_digit(c) || ['.', 'e', 'E', '-', '+'].contains(c))
            .count();

        let (size, unit) = dur_str.split_at(size_len);

        let unit = match unit.trim() {
            "s" | "second" => Self::SECONDS,
            "m" | "minute" => Self::MINUTE,
            "h" | "hour" => Self::HOUR,
            "d" | "day" => Self::DAY,
            "ms" | "" => {
                if size.chars().all(|c| char::is_ascii_digit(&c)) {
                    return match size.parse::<u64>() {
                        Ok(n) => Ok(DurationUnit::new(n)),
                        Err(_) => err_box!("invalid duration string: {}", dur_str),
                    };
                }
                Self::MILLISECONDS
            }
            _ => {
                return err_box!(
                    "valid duration {}, only d, h, m, s, ms are supported",
                    dur_str
                );
            }
        };

        // u64::MAX rounds up to 2^64 in IEEE-754 f64, so require strict < 2^64.
        const MAX_U64_EXCLUSIVE_F64: f64 = 18_446_744_073_709_551_616.0;
        match size.parse::<f64>() {
            Ok(n) if n.is_finite() && !n.is_sign_negative() => {
                let scaled = n * unit as f64;
                if !scaled.is_finite() || scaled < 0.0 || scaled >= MAX_U64_EXCLUSIVE_F64 {
                    return err_box!("invalid duration string: {}", dur_str);
                }
                Ok(DurationUnit::new(scaled as u64))
            }
            _ => err_box!("invalid duration string: {}", dur_str),
        }
    }
}

impl FromStr for DurationUnit {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        DurationUnit::from_str(s).map_err(|e| e.to_string())
    }
}

impl fmt::Display for DurationUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ms = self.0;
        if ms == 0 {
            write!(f, "{}ms", ms)
        } else if ms.is_multiple_of(Self::DAY) {
            write!(f, "{}d", ms / Self::DAY)
        } else if ms.is_multiple_of(Self::HOUR) {
            write!(f, "{}h", ms / Self::HOUR)
        } else if ms.is_multiple_of(Self::MINUTE) {
            write!(f, "{}m", ms / Self::MINUTE)
        } else if ms.is_multiple_of(Self::SECONDS) {
            write!(f, "{}s", ms / Self::SECONDS)
        } else {
            write!(f, "{}ms", ms)
        }
    }
}

impl<'de> Deserialize<'de> for DurationUnit {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct SizeVisitor;

        impl Visitor<'_> for SizeVisitor {
            type Value = DurationUnit;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("valid string")
            }

            fn visit_i64<E>(self, size: i64) -> Result<DurationUnit, E>
            where
                E: de::Error,
            {
                if size >= 0 {
                    self.visit_u64(size as u64)
                } else {
                    Err(E::invalid_value(Unexpected::Signed(size), &self))
                }
            }

            fn visit_u64<E>(self, size: u64) -> Result<DurationUnit, E>
            where
                E: de::Error,
            {
                Ok(DurationUnit(size))
            }

            fn visit_str<E>(self, size_str: &str) -> Result<DurationUnit, E>
            where
                E: de::Error,
            {
                DurationUnit::from_str(size_str).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(SizeVisitor)
    }
}

impl Serialize for DurationUnit {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

#[cfg(test)]
mod test {
    use crate::common::DurationUnit;
    use serde::{Deserialize, Serialize};

    #[test]
    fn duration_unit() {
        let legal_cases = vec![
            (1, "1ms"),
            (2 * DurationUnit::SECONDS, "2s"),
            (4 * DurationUnit::MINUTE, "4m"),
            (5 * DurationUnit::HOUR, "5h"),
            (DurationUnit::DAY, "1d"),
        ];

        for (ms, exp) in legal_cases {
            let d = DurationUnit::new(ms);
            let res_str = d.to_string();
            println!("res_str = {}, mills = {}", res_str, d.as_millis());
            assert_eq!(res_str, exp);

            let res_dur: DurationUnit = DurationUnit::from_str(exp).unwrap();
            assert_eq!(res_dur.as_millis(), d.as_millis());
        }
    }

    #[test]
    fn from_str_trait_parses_units() {
        let parsed: DurationUnit = "90s".parse().unwrap();
        assert_eq!(parsed.as_millis(), 90 * DurationUnit::SECONDS);
        let millis: DurationUnit = "500".parse().unwrap();
        assert_eq!(millis.as_millis(), 500);
    }

    #[test]
    fn rejects_negative_and_overflowing_durations() {
        for input in [
            "",
            "   ",
            "-1",
            "-0",
            "-1s",
            " -1h ",
            "-7d",
            "-0.5m",
            "-1e-3s",
            "1e309s",
            "1e20ms",
            "1e20",
            "18446744073709551616ms",
        ] {
            assert!(
                DurationUnit::from_str(input).is_err(),
                "expected error for {input:?}"
            );
        }

        assert_eq!(DurationUnit::from_str("0").unwrap().as_millis(), 0);
        assert_eq!(DurationUnit::from_str("0ms").unwrap().as_millis(), 0);
        assert_eq!(DurationUnit::from_str("1.5s").unwrap().as_millis(), 1_500);
        assert_eq!(DurationUnit::from_str("5e-1s").unwrap().as_millis(), 500);
        assert_eq!(
            DurationUnit::from_str("18446744073709551615ms")
                .unwrap()
                .as_millis(),
            u64::MAX
        );

        #[derive(Debug, Deserialize)]
        struct Config {
            #[allow(dead_code)]
            time: DurationUnit,
        }
        assert!(toml::from_str::<Config>(r#"time = "-7d""#).is_err());
        assert!(toml::from_str::<Config>(r#"time = "1e309s""#).is_err());
    }

    #[test]
    fn toml_serde() {
        let toml = r#"
        time = "1m"
        "#;

        #[derive(Debug, Serialize, Deserialize)]
        struct Config {
            time: DurationUnit,
        }

        let conf: Config = toml::from_str(toml).unwrap();
        println!("conf = {:?}", conf);
        println!("conf = {:?}", toml::to_string_pretty(&conf).unwrap());
    }
}
