#!/usr/bin/env python3
# Copyright 2025 OPPO.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check that a Java test class still declares at least one test method.

Usage: check-java-test-class.py <file> <ClassName>

Exit codes:
  0  the class declares a test method
  1  the class declares no test method
  2  operational error: unreadable file, or no `class <ClassName>` in it

This is a smoke gate for the Java SDK unit-test workflow, not a Java parser.
String/char literals and comments are removed in one left-to-right pass, so a
`/*` inside a string or a line comment cannot start a block comment. Only
annotations declared directly in the listed class body count: JUnit 4 does not
run test methods of a nested class as part of its outer class. A class whose
tests are all @Ignore'd still passes; that is deliberate for a smoke gate.
"""

import re
import sys

# String literal, char literal, block comment, line comment. One pass keeps the
# delimiters of each form from being reinterpreted inside another.
TOKENS = re.compile(
    r'"(?:\\.|[^"\\\n])*"'
    r"|'(?:\\.|[^'\\\n])+'"
    r"|/\*.*?\*/"
    r"|//[^\n]*",
    re.S,
)
# The module runs JUnit 4 only (junit:junit in pom.xml, no Jupiter engine).
TEST_ANNOTATION = re.compile(r"@(?:org\.junit\.)?Test\b")


def strip_literals_and_comments(src):
    return TOKENS.sub(" ", src)


def class_body_top_level(src, name):
    """Return the text directly inside `class <name> { ... }`, without the
    bodies of anything nested in it, or None when the class is not found."""
    match = re.search(r"\bclass\s+" + re.escape(name) + r"\b", src)
    if not match:
        return None
    start = src.find("{", match.end())
    if start < 0:
        return None
    depth = 0
    top_level = []
    for ch in src[start:]:
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                break
        elif depth == 1:
            top_level.append(ch)
    return "".join(top_level)


def main(argv):
    if len(argv) != 3:
        print("usage: check-java-test-class.py <file> <ClassName>", file=sys.stderr)
        return 2
    path, name = argv[1], argv[2]
    try:
        with open(path, encoding="utf-8") as f:
            src = f.read()
    except (OSError, UnicodeDecodeError) as e:
        print("cannot read {}: {}".format(path, e), file=sys.stderr)
        return 2
    body = class_body_top_level(strip_literals_and_comments(src), name)
    if body is None:
        print("no `class {}` found in {}".format(name, path), file=sys.stderr)
        return 2
    return 0 if TEST_ANNOTATION.search(body) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
