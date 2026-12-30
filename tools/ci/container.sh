#!/usr/bin/env bash
# The tests on what a small container leaves: no io_uring (the default seccomp profile refuses it), one processor, few threads.
# The processor is reserved: a quota (--cpus) stops every thread for tens of milliseconds, and the tests see rings held.
set -euo pipefail
cd "$(dirname "$0")/../.."
image=mcr.microsoft.com/dotnet/runtime-deps:11.0-resolute@sha256:df0ffe61a018c67f82a4e12b9cf7197aa163ec5395e6ed8ecd9d4d6ac3dc3257
dotnet=${DOTNET_ROOT:-$(dirname "$(readlink -f "$(command -v dotnet)")")}
for project in Evariops.IO.Rings Evariops.IO.Rings.Transport Evariops.IO.Rings.Kestrel; do
  dotnet build "tests/$project.Tests" -c Release -nologo -v q
done
"${DOCKER:-docker}" run --rm --cpuset-cpus=0 --pids-limit=256 --volume "$PWD:/repo" --workdir /repo --volume "$dotnet:/dotnet:ro" \
  --env DOTNET_ROOT=/dotnet --env PATH=/dotnet:/usr/bin:/bin --env DOTNET_NOLOGO=1 --env DOTNET_CLI_TELEMETRY_OPTOUT=1 \
  --env NO_BUILD=1 --env ENGINES=threads "$image" tools/linux/test.sh "$@"
