# Copyright The etcd-operator Authors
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

import os
import re
import subprocess
import sys
from itertools import islice
from pathlib import Path


BOILERPLATE_DIR = Path(__file__).resolve().parent
COPYRIGHT = "Copyright The etcd-operator Authors"
GO_BUILD_CONSTRAINT = re.compile(r"^[ \t]*//(?:go:build|[ \t]*\+build)[ \t]")


def comment_lines(lines, prefix):
    return [f"{prefix} {line}" if line else prefix for line in lines]


def matches_header(path, go_block, go_lines, shell_header):
    is_go = path.name.endswith(".go")
    with path.open(encoding="utf-8", errors="surrogateescape") as source:
        line = source.readline()
        if path.name.endswith((".sh", ".py")) and line.startswith("#!"):
            line = source.readline()
        while line and (
            not line.strip(" \t\n") or (is_go and GO_BUILD_CONSTRAINT.match(line))
        ):
            line = source.readline()

        is_block = is_go and line == "/*\n"
        if is_block:
            expected = go_block
        elif is_go:
            expected = go_lines
        else:
            expected = shell_header

        header = [line.rstrip("\n")]
        header.extend(line.rstrip("\n") for line in islice(source, len(expected) - 1))
        if is_block:
            # Allow a tab for the license URL indentation in Go block headers.
            header = [
                "    " + line[1:] if line.startswith("\t") else line for line in header
            ]
        return header == expected


def main():
    go_template = BOILERPLATE_DIR / "boilerplate.go.txt"
    shell_template = BOILERPLATE_DIR / "boilerplate.sh.txt"
    go_block = go_template.read_text(encoding="utf-8").splitlines()
    if go_block[:2] != ["/*", COPYRIGHT] or go_block[-1:] != ["*/"]:
        raise ValueError(f"Incorrect header in {go_template}")
    license_lines = go_block[1:-1]
    go_lines = comment_lines(license_lines, "//")
    shell_header = shell_template.read_text(encoding="utf-8").splitlines()
    if shell_header != comment_lines(license_lines, "#"):
        raise ValueError(f"{shell_template} must match the license in {go_template}")

    # Include tracked files and new, non-ignored files. Skip dependencies and fixtures.
    root = BOILERPLATE_DIR.parents[1]
    files = subprocess.check_output(
        [
            "git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--",
            "*.go", "*.sh", "*.py", ":(glob)**/Dockerfile", ":(glob)**/Makefile",
            ":(exclude,glob)**/vendor/**", ":(exclude,glob)**/third_party/**",
            ":(exclude,glob)**/testdata/**",
        ],
        cwd=root,
    )

    failed = False
    for name in files.split(b"\0"):
        if not name:
            continue
        filename = os.fsdecode(name)
        path = root / filename
        if path.is_symlink() or not path.is_file():
            continue
        if not matches_header(path, go_block, go_lines, shell_header):
            print(f"Missing or incorrect boilerplate: {filename}", file=sys.stderr)
            failed = True
    return int(failed)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Unable to verify boilerplate: {error}")
