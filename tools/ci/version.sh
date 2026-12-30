#!/usr/bin/env bash
# The version of the release whose tag is being built, as the variable that MSBuild reads: Version=1.2.3 for rings/v1.2.3.
set -euo pipefail
if [[ ! "$GITHUB_REF_NAME" =~ ^rings/v([0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?)$ ]]; then
  echo "::error::$GITHUB_REF_NAME is not rings/v followed by a SemVer version" >&2
  exit 1
fi
echo "Version=${BASH_REMATCH[1]}"
