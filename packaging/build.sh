#!/bin/bash
# Builds the release archives for x86-64 and ARM64 from the last commit. Changes that are not committed are left out.
#
#   packaging/build.sh [FOLDER]    writes the archives and SHA256SUMS to FOLDER, or to target/dist
#   packaging/build.sh --check     builds twice, in two different folders. Exit code 0 only if every byte is the same
#
# Needs Docker with buildx.
set -euo pipefail
export LC_ALL=C
out=$(realpath -m -- "${1:-$(dirname "$0")/../target/dist}")
cd "$(dirname "$0")/.."
commit=$(git rev-parse HEAD)

# build RESULT FOLDER [OPTION...]: compiles in FOLDER, inside of the container, and writes to RESULT.
build() {
  git archive "$commit" | docker buildx build --platform linux/amd64 -f packaging/archives.Dockerfile -o "$1" \
    --build-arg "TOP=$2" --build-arg "SOURCE_DATE_EPOCH=$(git log -1 --format=%ct "$commit")" "${@:3}" -
}

if [ "${1-}" = --check ]; then
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  build "$work/one" /build --no-cache-filter build
  build "$work/two" /another/folder --no-cache-filter build
  diff -r "$work/one" "$work/two"
  echo "Both builds gave the same bytes."
  out=$work/one
else
  build "$out" /build
fi

cd "$out"
cat SHA256SUMS
while read -r _ archive; do
  glibc=$(tar -xzOf "$archive" "${archive%.tar.gz}/velocior" | grep -aoE 'GLIBC_[0-9.]+' | sort -uV | tail -n 1)
  echo "$archive needs $glibc or later"
done < SHA256SUMS
