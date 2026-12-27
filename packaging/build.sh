#!/bin/bash
# Builds the release files for x86-64 and ARM64 from the last commit. Changes that are not committed are left out.
#
#   packaging/build.sh [FOLDER]                 writes the archives, SHA256SUMS and the list of components to FOLDER, or to target/dist
#   packaging/build.sh --image NAME [FOLDER]    writes the container image for both as one OCI archive. Nothing is pushed
#   packaging/build.sh --check                  builds twice, in two different folders. Exit code 0 only if every byte is the same
#
# Needs Docker with buildx.
set -euo pipefail
export LC_ALL=C
image=
if [ "${1-}" = --image ]; then image=${2:?the name of the image}; shift 2; fi
out=$(realpath -m -- "${1:-$(dirname "$0")/../target/dist}")
cd "$(dirname "$0")/.."
commit=$(git rev-parse HEAD)

# build RESULT FOLDER [OPTION...]: compiles in FOLDER, inside of the container, and writes to RESULT.
build() {
  git archive "$commit" | docker buildx build -f packaging/archives.Dockerfile -o "$1" \
    --build-arg "TOP=$2" --build-arg "SOURCE_DATE_EPOCH=$(git log -1 --format=%ct "$commit")" "${@:3}" -
}

if [ -n "$image" ]; then
  file=velocior-$(git show "$commit:Cargo.toml" | sed -n 's/^version = "\(.*\)"/\1/p')-image.tar
  mkdir -p "$out"
  # The record of the build that buildx adds by itself has the time of today in it.
  build "type=oci,name=$image,dest=$out/$file,rewrite-timestamp=true" /build --target image --platform linux/amd64,linux/arm64 --provenance=false
  cd "$out"
  sha256sum "$file"
  exit
elif [ "${1-}" = --check ]; then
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
