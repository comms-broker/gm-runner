#!/usr/bin/env sh
# SPDX-License-Identifier: AGPL-3.0-or-later
set -eu

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <path to a comms.broker checkout>" >&2
  exit 2
fi

here="$(cd "$(dirname "$0")/.." && pwd)"
src="$1/proto"
[ -f "$src/gen.sh" ] || { echo "$src is not the comms.broker proto directory" >&2; exit 1; }

rm -rf "$here/proto" "$here/internal/gen"
cp -R "$src" "$here/proto"
"$here/proto/gen.sh" "$here/internal/gen" github.com/comms-broker/gm-runner/internal/gen
