#!/usr/bin/env bash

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

set -euo pipefail

CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

boilerplate=hack/boilerplate.go.txt
go_block=$(cat "$boilerplate")
if [[ $(sed -n '2p' "$boilerplate") != 'Copyright The etcd-operator Authors' ]]; then
  printf 'Incorrect copyright in %s\n' "$boilerplate" >&2
  exit 1
fi
go_lines=$(sed '1d;$d;s|^|// |;s|^// $|//|' "$boilerplate")
hash_lines=$(sed '1d;$d;s/^/# /;s/^# $/#/' "$boilerplate")
block_length=$(awk 'END { print NR }' "$boilerplate")

# Check tracked files and new, non-ignored files. Skip dependencies and fixtures.
git ls-files -z --cached --others --exclude-standard -- \
  '*.go' '*.sh' ':(glob)**/Dockerfile' ':(glob)**/Makefile' \
  ':(exclude,glob)**/vendor/**' ':(exclude,glob)**/third_party/**' \
  ':(exclude,glob)**/testdata/**' |
{
  failed=0
  while IFS= read -r -d '' file; do
    [[ -f "$file" && ! -L "$file" ]] || continue

    case "$file" in
      *.go) kind=go ;;
      *.sh) kind=sh ;;
      *) kind=hash ;;
    esac

    # Read only the header, after any leading build constraints or shebang.
    header=$(awk -v kind="$kind" -v block_length="$block_length" '
      NR == 1 && kind == "sh" && /^#!/ { next }
      !started && /^[[:blank:]]*$/ { next }
      !started && kind == "go" && /^[[:blank:]]*\/\/(go:build|[[:blank:]]*\+build)[[:blank:]]/ { next }
      !started {
        started = 1
        limit = block_length - 2
        if (kind == "go" && $0 == "/*") {
          limit = block_length
        }
      }
      {
        # Accept the existing tab indentation in Go block comments.
        sub(/^\t/, "    ")
        print
      }
      ++lines == limit { exit }
    ' "./$file")

    if [[ "$kind" == go ]]; then
      [[ "$header" == "$go_block" || "$header" == "$go_lines" ]] && continue
    elif [[ "$header" == "$hash_lines" ]]; then
      continue
    fi

    printf 'Missing or incorrect boilerplate: %s\n' "$file" >&2
    failed=1
  done
  exit "$failed"
}
