#!/usr/bin/env sh
# SPDX-License-Identifier: AGPL-3.0-or-later
set -eu

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <path to a comms.broker checkout or worktree>" >&2
  exit 2
fi

here="$(cd "$(dirname "$0")/.." && pwd)"
src="$(cd "$1" && pwd)"
from="runners/wa/conformance"
dirs="suite awstest"
dst="$here/conformance"
manifest="$dst/MIRROR"

for d in $dirs; do
  [ -d "$src/$from/$d" ] || { echo "$src/$from/$d does not exist: $src is not a comms.broker checkout" >&2; exit 1; }
done

commit="$(git -C "$src" rev-parse HEAD)"
if [ -n "$(git -C "$src" status --porcelain -- "$from/suite" "$from/awstest")" ]; then
  echo "$src has uncommitted changes under $from/suite or $from/awstest; commit them first so the manifest names their commit" >&2
  exit 1
fi

listed() {
  [ -d "$dst" ] || return 0
  (cd "$dst" && find $dirs -type f 2>/dev/null | LC_ALL=C sort)
}

if [ -f "$manifest" ]; then
  sums="$(grep -E '^[0-9a-f]{64}  ' "$manifest" || true)"
  if ! (cd "$dst" && printf '%s\n' "$sums" | sha256sum --check --status --strict); then
    echo "conformance/ has local modifications against conformance/MIRROR; the mirror is not edited here (see README.md)" >&2
    exit 1
  fi
  if [ "$(printf '%s\n' "$sums" | sed 's/^[0-9a-f]*  //' | LC_ALL=C sort)" != "$(listed)" ]; then
    echo "conformance/ holds files that conformance/MIRROR does not list, or lacks some it lists" >&2
    exit 1
  fi
elif [ -n "$(listed)" ]; then
  echo "conformance/suite or conformance/awstest exists without conformance/MIRROR; refusing to overwrite it" >&2
  exit 1
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
for d in $dirs; do
  cp -R "$src/$from/$d" "$tmp/$d"
done
(cd "$tmp" && find $dirs -type f) | while IFS= read -r f; do
  sed 's#github\.com/comms-broker/comms\.broker/runners/wa/#github.com/comms-broker/gm-runner/#g' "$tmp/$f" > "$tmp/$f.rewritten"
  mv "$tmp/$f.rewritten" "$tmp/$f"
done

mkdir -p "$dst"
for d in $dirs; do
  rm -rf "${dst:?}/$d"
  cp -R "$tmp/$d" "$dst/$d"
done
{
  echo "source github.com/comms-broker/comms.broker/$from"
  echo "commit $commit"
  (cd "$dst" && find $dirs -type f | LC_ALL=C sort | while IFS= read -r f; do sha256sum "$f"; done)
} > "$manifest"
echo "conformance/suite and conformance/awstest mirrored from $commit"
