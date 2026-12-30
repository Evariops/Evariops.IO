#!/usr/bin/env bash
# tools/after-release.sh 0.1.0: once that release is on nuget.org. What it published is a contract from then on: the public API and the analyzer's rules go
# from the unshipped files to the shipped ones, and each package is compared with the published one as it is packed. Commit the result.
set -euo pipefail
cd "$(dirname "$0")/.."
version=${1:?the version that was released, 0.1.0 for instance}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "$version is not a released version" >&2; exit 1; }
export LC_ALL=C

for unshipped in src/*/PublicAPI.Unshipped.txt; do
  shipped=${unshipped/Unshipped/Shipped}
  api=$({ grep -vxFf <(sed -n 's/^\*REMOVED\*//p' "$unshipped"; echo '#nullable enable') "$shipped" || true; grep -vE '^(#nullable enable|\*REMOVED\*.*|)$' "$unshipped" || true; } | sort -u)
  printf '#nullable enable\n%s\n' "$api" > "$shipped"
  echo '#nullable enable' > "$unshipped"
done

rules=src/Evariops.IO.Rings.Analyzers/AnalyzerReleases
if grep -q '^###' "$rules.Unshipped.md"; then
  { echo; echo "## Release $version"; echo; sed -n '/^###/,$p' "$rules.Unshipped.md"; } >> "$rules.Shipped.md"
  sed -i '/^###/,$d' "$rules.Unshipped.md"
fi

props=src/Directory.Build.props
sed -i '/<PackageValidationBaselineVersion>/d' "$props"
sed -i "s|^\( *\)<EnablePackageValidation>true</EnablePackageValidation>|&\n\1<PackageValidationBaselineVersion>$version</PackageValidationBaselineVersion>|" "$props"
grep -q "<PackageValidationBaselineVersion>$version<" "$props"
