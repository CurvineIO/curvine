// src/master/meta/glob_utils.rs
use glob::Pattern;

/// Returns `true` + the compiled `Pattern` when `s` contains an unescaped
/// metacharacter, `false` + `None` otherwise. Backslash escapes make the next
/// character literal (see [`curvine_fs_api::glob`]).
pub fn parse_glob_pattern(s: &str) -> (bool, Option<Pattern>) {
    let (is_pattern, pattern, _) = curvine_fs_api::glob::parse_glob(s);
    (is_pattern, pattern)
}
