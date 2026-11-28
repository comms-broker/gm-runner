#!/usr/bin/env sh
# SPDX-License-Identifier: Apache-2.0
set -eu

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <out_dir> <go_import_prefix>" >&2
  exit 2
fi

root="$(cd "$(dirname "$0")" && pwd)"
out="$1"
prefix="$2"
runner="commsbroker/runner/v1/runner.proto"
events="commsbroker/events/v1/events.proto"

mkdir -p "$out"
protoc -I "$root" \
  --go_out="$out" --go_opt=module="$prefix" \
  --go_opt=M"$runner"="$prefix/commsbroker/runner/v1;runnerv1" \
  --go_opt=M"$events"="$prefix/commsbroker/events/v1;eventsv1" \
  --go-grpc_out="$out" --go-grpc_opt=module="$prefix" \
  --go-grpc_opt=M"$runner"="$prefix/commsbroker/runner/v1;runnerv1" \
  --go-grpc_opt=M"$events"="$prefix/commsbroker/events/v1;eventsv1" \
  "$runner" "$events"
