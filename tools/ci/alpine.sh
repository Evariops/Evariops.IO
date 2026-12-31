#!/usr/bin/env bash
# The tests on musl, the C library of Alpine, with io_uring, which the default seccomp profile would refuse. The runtime for musl is that of the image,
# which has the one of .NET 11 alone.
set -euo pipefail
cd "$(dirname "$0")/../.."
image=mcr.microsoft.com/dotnet/sdk:11.0-alpine@sha256:92a0af16d2c12d44bcbac29e985153764654e7242a42f3627cb5e03aa0a71a73
for project in Evariops.IO.Rings Evariops.IO.Rings.Transport Evariops.IO.Rings.Kestrel; do
  dotnet build "tests/$project.Tests" -c Release -f net11.0 -nologo -v q
done
"${DOCKER:-docker}" run --rm --security-opt seccomp=unconfined --volume "$PWD:/repo" --workdir /repo \
  --env DOTNET_NOLOGO=1 --env DOTNET_CLI_TELEMETRY_OPTOUT=1 --env NO_BUILD=1 --env ENGINES=uring "$image" \
  sh -c 'apk add --quiet --no-cache bash coreutils grep && exec tools/linux/test.sh net11.0'
