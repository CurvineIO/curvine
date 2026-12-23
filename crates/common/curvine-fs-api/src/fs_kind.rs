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

/// Identifies the kind of filesystem / storage for a path (e.g. cv, s3, oss).
#[repr(i8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FsKind {
    Cv,
    S3,
    Oss,
    OssHdfs,
    Hdfs,
    Gcs,
    Azblob,
    Cos,
    Cosn,
    Unknown,
    File,
}

impl FsKind {
    // Scheme string constants for each filesystem kind.
    pub const SCHEME_CV: &'static str = "cv";
    pub const SCHEME_S3: &'static str = "s3";
    pub const SCHEME_S3A: &'static str = "s3a";
    pub const SCHEME_OSS: &'static str = "oss";
    pub const SCHEME_HDFS: &'static str = "hdfs";
    pub const SCHEME_GCS: &'static str = "gcs";
    pub const SCHEME_GS: &'static str = "gs";
    pub const SCHEME_AZBLOB: &'static str = "azblob";
    pub const SCHEME_COS: &'static str = "cos";
    /// Tencent COS accessed through the Hadoop-compatible COSN connector, which
    /// unlike `cos` exposes real directory semantics (including atomic rename).
    pub const SCHEME_COSN: &'static str = "cosn";
    pub const SCHEME_UNKNOWN: &'static str = "unknown";
    pub const SCHEME_FILE: &'static str = "file";

    /// Returns the filesystem kind for the given scheme string (e.g. from `Path::scheme()`).
    pub fn from_scheme(scheme: &str) -> Self {
        let lower = scheme.to_lowercase();
        match lower.as_str() {
            Self::SCHEME_CV => Self::Cv,
            Self::SCHEME_S3 | Self::SCHEME_S3A => Self::S3,
            Self::SCHEME_OSS => Self::Oss,
            Self::SCHEME_HDFS => Self::Hdfs,
            Self::SCHEME_GCS | Self::SCHEME_GS => Self::Gcs,
            Self::SCHEME_AZBLOB => Self::Azblob,
            Self::SCHEME_COS => Self::Cos,
            Self::SCHEME_COSN => Self::Cosn,
            Self::SCHEME_FILE => Self::File,
            _ => Self::Unknown,
        }
    }

    /// Returns the kind when the path may have no scheme (treated as Cv).
    pub fn from_scheme_opt(scheme: Option<&str>) -> Self {
        match scheme {
            None => Self::Cv,
            Some(s) => Self::from_scheme(s),
        }
    }

    /// Returns true if this is Curvine native / local.
    pub fn is_cv(self) -> bool {
        self == Self::Cv
    }

    /// Returns the canonical scheme string (e.g. for display).
    pub fn as_scheme_str(self) -> &'static str {
        match self {
            Self::Cv => Self::SCHEME_CV,
            Self::S3 => Self::SCHEME_S3,
            Self::Oss => Self::SCHEME_OSS,
            Self::OssHdfs => Self::SCHEME_OSS,
            Self::Hdfs => Self::SCHEME_HDFS,
            Self::Gcs => Self::SCHEME_GCS,
            Self::Azblob => Self::SCHEME_AZBLOB,
            Self::Cos => Self::SCHEME_COS,
            Self::Cosn => Self::SCHEME_COSN,
            Self::Unknown => Self::SCHEME_UNKNOWN,
            Self::File => Self::SCHEME_FILE,
        }
    }

    /// Whether journal apply may issue a direct UFS `rename` instead of falling
    /// back to delete-and-re-export.
    ///
    /// `Cosn` is included because the native libhdfs backend calls
    /// `FileSystem.rename` directly (including directories). The phase-1 OpenDAL
    /// path that rejected directory renames is removed in T8.
    pub fn support_rename(&self) -> bool {
        matches!(
            self,
            Self::Cv | Self::Hdfs | Self::OssHdfs | Self::Cosn | Self::File
        )
    }
}

#[cfg(test)]
mod tests {
    use super::FsKind;

    const ALL_KINDS: [FsKind; 11] = [
        FsKind::Cv,
        FsKind::S3,
        FsKind::Oss,
        FsKind::OssHdfs,
        FsKind::Hdfs,
        FsKind::Gcs,
        FsKind::Azblob,
        FsKind::Cos,
        FsKind::Cosn,
        FsKind::Unknown,
        FsKind::File,
    ];

    #[test]
    fn from_scheme_maps_every_scheme_constant() {
        let cases = [
            (FsKind::SCHEME_CV, FsKind::Cv),
            (FsKind::SCHEME_S3, FsKind::S3),
            (FsKind::SCHEME_S3A, FsKind::S3),
            (FsKind::SCHEME_OSS, FsKind::Oss),
            (FsKind::SCHEME_HDFS, FsKind::Hdfs),
            (FsKind::SCHEME_GCS, FsKind::Gcs),
            (FsKind::SCHEME_GS, FsKind::Gcs),
            (FsKind::SCHEME_AZBLOB, FsKind::Azblob),
            (FsKind::SCHEME_COS, FsKind::Cos),
            (FsKind::SCHEME_COSN, FsKind::Cosn),
            (FsKind::SCHEME_UNKNOWN, FsKind::Unknown),
            (FsKind::SCHEME_FILE, FsKind::File),
        ];
        for (scheme, expected) in cases {
            assert_eq!(FsKind::from_scheme(scheme), expected, "scheme {scheme}");
        }
    }

    #[test]
    fn from_scheme_is_case_insensitive() {
        assert_eq!(FsKind::from_scheme("S3"), FsKind::S3);
        assert_eq!(FsKind::from_scheme("Hdfs"), FsKind::Hdfs);
        assert_eq!(FsKind::from_scheme("COSN"), FsKind::Cosn);
        assert_eq!(FsKind::from_scheme("GS"), FsKind::Gcs);
    }

    #[test]
    fn from_scheme_unrecognized_is_unknown() {
        assert_eq!(FsKind::from_scheme("ftp"), FsKind::Unknown);
        assert_eq!(FsKind::from_scheme(""), FsKind::Unknown);
    }

    #[test]
    fn from_scheme_opt_defaults_to_cv() {
        assert_eq!(FsKind::from_scheme_opt(None), FsKind::Cv);
        for scheme in ["cv", "s3a", "gs", "COSN", "ftp"] {
            assert_eq!(
                FsKind::from_scheme_opt(Some(scheme)),
                FsKind::from_scheme(scheme)
            );
        }
    }

    #[test]
    fn as_scheme_str_covers_every_variant() {
        assert_eq!(FsKind::Cv.as_scheme_str(), "cv");
        assert_eq!(FsKind::S3.as_scheme_str(), "s3");
        assert_eq!(FsKind::Oss.as_scheme_str(), "oss");
        // OssHdfs reports the same scheme as Oss, so it does not round-trip.
        assert_eq!(FsKind::OssHdfs.as_scheme_str(), "oss");
        assert_eq!(FsKind::Hdfs.as_scheme_str(), "hdfs");
        assert_eq!(FsKind::Gcs.as_scheme_str(), "gcs");
        assert_eq!(FsKind::Azblob.as_scheme_str(), "azblob");
        assert_eq!(FsKind::Cos.as_scheme_str(), "cos");
        assert_eq!(FsKind::Cosn.as_scheme_str(), "cosn");
        assert_eq!(FsKind::Unknown.as_scheme_str(), "unknown");
        assert_eq!(FsKind::File.as_scheme_str(), "file");
    }

    #[test]
    fn scheme_round_trips_except_oss_hdfs() {
        for kind in ALL_KINDS {
            if kind == FsKind::OssHdfs {
                assert_eq!(FsKind::from_scheme(kind.as_scheme_str()), FsKind::Oss);
            } else {
                assert_eq!(FsKind::from_scheme(kind.as_scheme_str()), kind);
            }
        }
    }

    #[test]
    fn support_rename_only_for_directory_capable_kinds() {
        for kind in ALL_KINDS {
            let expected = matches!(
                kind,
                FsKind::Cv | FsKind::Hdfs | FsKind::OssHdfs | FsKind::Cosn | FsKind::File
            );
            assert_eq!(kind.support_rename(), expected, "kind {kind:?}");
        }
    }

    #[test]
    fn is_cv_only_for_cv() {
        for kind in ALL_KINDS {
            assert_eq!(kind.is_cv(), kind == FsKind::Cv, "kind {kind:?}");
        }
    }
}
