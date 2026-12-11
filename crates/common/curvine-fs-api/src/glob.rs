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

//! Curvine path patterns: glob syntax with backslash escapes.
//!
//! The metacharacters are `*`, `?` and `[`. A backslash escapes a
//! metacharacter or another backslash (`\*`, `\?`, `\[`, `\]`, `\\`), so a
//! file name that contains a metacharacter can be addressed by the glob entry
//! point only through an escaped spelling. A backslash before any other
//! character is a literal backslash in the name. The literal listing APIs do
//! not need escapes.

use glob::Pattern;

/// Parses a path (or one path component) as a glob.
///
/// Returns `(is_pattern, compiled_pattern, unescaped_literal)`.
/// `compiled_pattern` is `Some` only when `is_pattern` is true and the glob
/// crate accepts the pattern; `unescaped_literal` is the name with escapes
/// removed, for a literal lookup when `is_pattern` is false.
pub fn parse_glob(s: &str) -> (bool, Option<Pattern>, String) {
    let mut escaped = String::with_capacity(s.len());
    let mut literal = String::with_capacity(s.len());
    let mut has_meta = false;
    let mut chars = s.chars().peekable();

    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some(next) if matches!(next, '*' | '?' | '[' | ']' | '\\') => {
                    literal.push(next);
                    // The glob crate has no escape character; express a
                    // literal metacharacter with a single-character class.
                    match next {
                        '?' => escaped.push_str("[?]"),
                        '*' => escaped.push_str("[*]"),
                        '[' => escaped.push_str("[[]"),
                        ']' => escaped.push_str("[]]"),
                        _ => escaped.push('\\'),
                    }
                }
                Some(other) => {
                    // Only a metacharacter (or a backslash) can be escaped; a
                    // backslash before any other character is a literal
                    // backslash in the name and stays in the pattern.
                    literal.push('\\');
                    literal.push(other);
                    escaped.push('\\');
                    escaped.push(other);
                }
                None => {
                    // A trailing backslash is a literal backslash.
                    literal.push('\\');
                    escaped.push('\\');
                }
            }
            continue;
        }

        literal.push(c);
        if matches!(c, '*' | '?' | '[') {
            has_meta = true;
        }
        escaped.push(c);
    }

    if has_meta {
        match Pattern::new(&escaped) {
            Ok(pattern) => (true, Some(pattern), literal),
            Err(_) => (false, None, literal),
        }
    } else {
        (false, None, literal)
    }
}

/// Whether `s` contains an unescaped glob metacharacter.
pub fn is_glob_pattern(s: &str) -> bool {
    parse_glob(s).0
}

/// The literal spelling of `s`: backslash escapes removed.
pub fn unescape_glob(s: &str) -> String {
    parse_glob(s).2
}

#[cfg(test)]
mod tests {
    use super::{is_glob_pattern, parse_glob, unescape_glob};

    #[test]
    fn escapes_make_metacharacters_literal() {
        assert!(is_glob_pattern("/data/*.log"));
        assert!(is_glob_pattern("/data/run[1]"));

        assert!(!is_glob_pattern("/data/run1"));
        assert!(!is_glob_pattern(r"/data/run\[1\]"));
        assert!(!is_glob_pattern(r"/data/a\*b"));

        assert_eq!(unescape_glob(r"/data/run\[1\]"), "/data/run[1]");
        assert_eq!(unescape_glob(r"/data/a\*b"), "/data/a*b");
    }

    #[test]
    fn escaped_literals_and_patterns_mix() {
        let (is, pattern, literal) = parse_glob(r"/data/run\[1\]/*.log");
        assert!(is);
        assert_eq!(literal, "/data/run[1]/*.log");
        assert!(pattern.unwrap().matches("/data/run[1]/a.log"));
    }

    // A backslash is legal in a name; only a metacharacter (or a backslash)
    // can be escaped, so `\d` must keep its backslash instead of silently
    // rewriting the name to `d`.
    #[test]
    fn a_backslash_before_an_ordinary_character_is_literal() {
        assert!(!is_glob_pattern(r"/data/win\dir"));
        assert_eq!(unescape_glob(r"/data/win\dir"), r"/data/win\dir");

        let (is, pattern, literal) = parse_glob(r"/data/a\b");
        assert!(!is);
        assert!(pattern.is_none());
        assert_eq!(literal, r"/data/a\b");
    }

    #[test]
    fn a_literal_backslash_mixes_with_metacharacters() {
        let (is, pattern, literal) = parse_glob(r"/data/win\dir/*.log");
        assert!(is);
        assert_eq!(literal, r"/data/win\dir/*.log");

        let pattern = pattern.unwrap();
        assert!(pattern.matches(r"/data/win\dir/a.log"));
        assert!(!pattern.matches("/data/windir/a.log"));
    }
}
