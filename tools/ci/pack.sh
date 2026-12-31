#!/usr/bin/env bash
# Packs the libraries into artifacts/package, checks what is in each package, then installs them in an application
# (tests/Package) that is compiled ahead of time and run. A release has the version of its tag: 1.2.3 for rings/v1.2.3.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ ${GITHUB_EVENT_NAME:-} == release ]]; then
  if [[ ! $GITHUB_REF_NAME =~ ^rings/v([0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?)$ ]]; then
    echo "::error::$GITHUB_REF_NAME is not rings/v followed by a SemVer version" >&2
    exit 1
  fi
  export Version=${BASH_REMATCH[1]} # which MSBuild reads
fi
out=artifacts/package version=${Version:-1.0.0}

# pack <library> <the ones it depends on...>: each uses the internals of the others, so no other version will do
pack() {
  local library=$1 package=$out/$1.$version files nuspec
  shift
  dotnet pack "src/$library" -c Release -o "$out" -nologo -v q
  files=$(unzip -Z1 "$package.nupkg" && unzip -Z1 "$package.snupkg")
  nuspec=$(unzip -p "$package.nupkg" "$library.nuspec")
  for file in README.md LICENSE lib/net1{0,1}.0/"$library".{dll,xml,pdb}; do
    grep -qxF "$file" <<< "$files" || missing "$library" "$file"
  done
  for other in "$@"; do
    [[ $nuspec == *"id=\"$other\" version=\"[$version]\""* ]] || missing "$library" "its dependency on $other [$version]"
  done
}

missing() {
  echo "::error::the package of $1 lacks $2" >&2
  exit 1
}

pack Evariops.IO.Rings
pack Evariops.IO.Rings.Network Evariops.IO.Rings
pack Evariops.IO.Rings.Kestrel Evariops.IO.Rings Evariops.IO.Rings.Network

# With a cache of its own: the user's may have another package of the same version
export NUGET_PACKAGES=$PWD/artifacts/cache LibraryVersion=$version
rm -rf "${NUGET_PACKAGES:?}"/evariops.io.rings*
if dotnet build tests/Package -c Release -nologo -v q -p:Blocks=true > artifacts/blocks.log 2>&1 ||
  (($(grep -o 'Program.cs([0-9,]*): error EVA1001' artifacts/blocks.log | sort -u | wc -l) != 2)); then # a file's, and a connection's
  missing Evariops.IO.Rings "an analyzer that works"
fi
dotnet publish tests/Package -c Release -o artifacts/app -nologo -v q
artifacts/app/Package
