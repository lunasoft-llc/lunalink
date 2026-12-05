#!/usr/bin/env bash
# Prints the CHANGELOG.md section for one LunaLink version: from the "## " heading that names
# "LunaLink <version>" up to the next "## " heading. Exits with 1 when there is no such section.
#
#   .github/scripts/release-notes.sh 2.0.1 [CHANGELOG.md]
set -euo pipefail

version="${1:?usage: release-notes.sh <version> [changelog]}"
changelog="${2:-CHANGELOG.md}"

notes="$(awk -v v="$version" '
  /^## / {
    if (found) exit
    if (index($0 " ", "LunaLink " v " ") > 0) found = 1
    next
  }
  found { print }
' "$changelog")"

# Drop leading and trailing blank lines.
notes="$(printf '%s\n' "$notes" | sed -e '/./,$!d' | sed -e ':a' -e '/^\n*$/{$d;N;ba' -e '}')"

if [ -z "$notes" ]; then
  echo "No section for LunaLink $version in $changelog." >&2
  exit 1
fi
printf '%s\n' "$notes"
