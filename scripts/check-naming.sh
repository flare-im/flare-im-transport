#!/usr/bin/env bash
# Naming gate: no tracked file names the former product. Only the third-party names the rename
# table keeps pass, and this file, which has to spell the word to look for it.
set -euo pipefail
cd "$(dirname "$0")/.."

word='soc''ial'
self='scripts/check-naming.sh'
# The kept third-party names, matched case-sensitively and removed before the check.
kept=(
  # shields.io badge style.
  'style=soc''ial'
)

hits=$(git grep -I -n -i "$word" -- . ":(exclude)$self" || true)
for item in "${kept[@]}"; do
  hits=$(printf '%s\n' "$hits" | sed "s/${item//./\\.}//g")
done
left=$(printf '%s\n' "$hits" | grep -i "$word" || true)
# File names count as well.
names=$(git ls-files | grep -i "$word" || true)

if [[ -n "$left" || -n "$names" ]]; then
  echo "naming gate: the former product name is still in tracked files:" >&2
  [[ -n "$left" ]] && printf '%s\n' "$left" >&2
  [[ -n "$names" ]] && printf 'file name: %s\n' $names >&2
  exit 1
fi
echo "naming gate: clean"
