#!/bin/bash
# Does random input break the parsers of velocior? Feeds the targets requests and batches for HOURS together, half of the time each.
#
#   JOBS=8 WORK=/path/to/folder fuzz/run.sh HOURS
#
# HOURS can be a fraction, such as 0.02 (72 seconds). Needs cargo +nightly and cargo-fuzz; both targets are built before the time starts. JOBS is the number of
# processes (half of the processors). WORK ($TMPDIR/velocior-fuzz) keeps the new inputs, with which the next run begins, and a log for each target.
# One line for each target, OK or WRONG. An input that shows a fault stays in fuzz/artifacts. Ends with the number of targets that have a fault.
set -u
stop() { echo "$1" >&2; exit 2; }

# Seconds for each target. 0 is refused: for the programs it means "without end".
share=$(LC_ALL=C awk -v hours="${1:-}" 'BEGIN {printf "%.0f", hours ~ /^[0-9]*\.?[0-9]+$/ ? hours * 1800 : 0}')
[ "$share" -gt 0 ] || stop "usage: fuzz/run.sh HOURS, for example 0.02 or 8"
cargo +nightly --version > /dev/null 2>&1 || stop "cargo +nightly is missing: rustup toolchain install nightly"
cargo +nightly fuzz --version > /dev/null 2>&1 || stop "cargo-fuzz is missing: cargo install cargo-fuzz"

jobs=${JOBS:-$(( ($(nproc) + 1) / 2 ))}
work=$(realpath -m "${WORK:-${TMPDIR:-/tmp}/velocior-fuzz}")
cd "$(dirname "$0")/.." || exit 2
for target in requests batches; do
  mkdir -p "$work/$target" "fuzz/corpus/$target" "fuzz/artifacts/$target" || exit 2
  cargo +nightly fuzz build -s none "$target" || stop "the target $target cannot be built"
done
programs=$(realpath "${CARGO_TARGET_DIR:-fuzz/target}")/$(rustc -vV | sed -n 's/^host: //p')/release

trap 'exit 130' INT  # otherwise Ctrl-C ends one target and starts the next
faults=0
for target in requests batches; do
  log=$work/$target.log
  start=$EPOCHSECONDS
  (cd fuzz && exec "$programs/$target" -fork="$jobs" -max_total_time="$share" -rss_limit_mb=4096 -max_len=4096 \
    -artifact_prefix="artifacts/$target/" "$work/$target" "corpus/$target") > "$log" 2>&1
  status=$?
  # With -fork an input that takes too much memory or time does not end the run, so a new file counts as much as the exit code.
  mapfile -t found < <(find "fuzz/artifacts/$target" -type f -newermt "@$start")
  inputs=$(sed -n 's/^#\([0-9]*\): .*/\1/p' "$log" | tail -1)
  if [ "$status" = 0 ] && [ ${#found[@]} = 0 ] && [ "${inputs:-0}" -gt 0 ]; then
    echo "OK  $target  $inputs inputs in $((EPOCHSECONDS - start)) seconds"
  else
    echo "WRONG  $target  see ${found[*]:-$log}"
    faults=$((faults + 1))
  fi
done
exit $faults
