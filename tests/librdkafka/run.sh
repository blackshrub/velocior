#!/bin/bash
# Do the tests of librdkafka pass with velocior? confluent-kafka for Python and Go, Confluent.Kafka for .NET and rdkafka for Rust are built on this library. Its
# tests that need a server run here, eight beside each other, each of the eight with a server of its own.
#
#   sudo LIBRDKAFKA=/path/to/librdkafka KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/librdkafka/run.sh [TEST...]
#
# LIBRDKAFKA is its source, version 2.16.0, built with `./configure && make && make -C tests build`. KAFKA is an unpacked release of Apache Kafka 4 (needs Java):
# some of the tests call its tools.
# missing.txt names each test that needs something velocior does not have yet, and what that is. Left out are the test of speed and the two that wait for a person.
# Everything runs in a network of its own. One line for each test with an unexpected result, the logs in $WORK/logs. Ends with 1 if a test fails that is not in
# missing.txt, or if one of those passes: then its line has to go.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export LIBRDKAFKA=$(realpath "${LIBRDKAFKA:?the source of librdkafka}") KAFKA_PATH=$(realpath "${KAFKA:?the folder of Apache Kafka}")
export VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") WORK=${WORK:-${TMPDIR:-/tmp}/velocior-librdkafka} KAFKA

# The server number $1, with an empty folder.
server() {
  local s=$WORK/$1; rm -rf "$s"; mkdir -p "$s"; echo "bootstrap.servers=127.0.0.1:$((19092 + $1))" > "$s/conf"
  "$VELOCIOR" --listen 127.0.0.1:$((19092 + $1)) --data "$s/data" --partitions 4 >> "$WORK/logs/server-$1" 2>&1 & echo $! > "$s/pid"
  for _ in $(seq 100); do (exec 3<> /dev/tcp/127.0.0.1/$((19092 + $1))) 2> /dev/null && return; sleep 0.1; done
  echo "server $1 does not answer"
}

# One test at the server number $LANE. Its name and PASSED, SKIPPED, FAILED or DIED (the server did) go into the list.
one() {
  local log=$WORK/logs/$1 s=$WORK/$LANE result
  cd "$LIBRDKAFKA/tests" || return
  { BROKERS=127.0.0.1:$((19092 + LANE)) RDKAFKA_TEST_CONF=$s/conf TESTS=$1 TEST_KAFKA_VERSION=4.4.0.0 LD_LIBRARY_PATH=../src:../src-cpp \
    timeout -k 3 150 ./test-runner -Q -L -p1 > "$log" 2>&1; } 2> /dev/null  # bash would report each test that aborts
  result=$(sed 's/\x1b\[[0-9;]*m//g' "$log" | awk -F'|' -v name="$1" '{ gsub(/ /, "") } $2 == name { r = $3 } END { print r }')
  [ "$result" = PASSED ] || [ "$result" = SKIPPED ] || result=FAILED
  kill -0 "$(cat "$s/pid")" 2> /dev/null || { result=DIED; server "$LANE"; }
  echo "$1 $result" >> "$WORK/list"
}

case ${INSIDE:-} in
one) one "$1"; exit;;
'') INSIDE=net exec unshare --net "$0" "$@";;
esac
ip link set lo up; ulimit -c 0; ulimit -n 65536; rm -rf "$WORK"; mkdir -p "$WORK/logs"; : > "$WORK/list"
trap 'kill $(cat "$WORK"/?/pid) 2> /dev/null' EXIT
for lane in 0 1 2 3 4 5 6 7; do server $lane & done; wait
[ $# -gt 0 ] || set -- $(sed -n '/^struct test tests\[\]/,/^};/p' "$LIBRDKAFKA/tests/test.c" | tr '\n' ' ' | grep -oE '_TEST\([^)]*\)' |
  grep -vE 'TEST_F_LOCAL|TEST_F_MANUAL|0038_performance|_TEST\(main' | sed -E 's/_TEST\(([0-9a-z_]+).*/\1/')
printf '%s\n' "$@" | INSIDE=one xargs -P 8 --process-slot-var=LANE -n 1 "$0"

sort "$WORK/list" | awk -v missing="$here/missing.txt" '
  BEGIN { while ((getline line < missing) > 0) if (line !~ /^#/) { split(line, w, " "); why[w[1]] = substr(line, length(w[1]) + 2) } }
  { n[$2]++ }
  $2 == "PASSED" && $1 in why { print $1 " passes now: its line in missing.txt has to go"; bad = 1 }
  $2 == "DIED" || $2 == "FAILED" && !($1 in why) { print $1 " " $2; bad = 1 }
  END { printf "%d passed, %d failed, %d skipped by librdkafka itself\n", n["PASSED"], n["FAILED"] + n["DIED"], n["SKIPPED"]; exit bad }'
