#!/bin/bash
# Do the tests of librdkafka pass with velocior? confluent-kafka for Python and Go, Confluent.Kafka for .NET and rdkafka for Rust are built on this library. Its
# tests that need a server run here, eight (LANES) beside each other, each of them with a server of its own.
#
#   sudo LIBRDKAFKA=/path/to/librdkafka KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/librdkafka/run.sh [TEST...]
#
# LIBRDKAFKA is its source, version 2.16.0, built with `./configure && make && make -C tests build`. KAFKA is an unpacked release of Apache Kafka 4 (needs Java):
# some of the tests call its tools. Install the RapidJSON headers before building librdkafka for the tests that read statistics.
# The tests about access rules have servers on which clients sign in, and on which everything is allowed that no rule is about.
# Four tests ask for topics with three replicas and do nothing with them. They run from a copy that asks for one.
# missing.txt names each test that needs something velocior does not have yet, and what that is.
# The default list excludes throughput, latency and two interactive tests. Run 0055_producer_latency separately on a quiet machine.
# 0127_fetch_queue_backoff and 0150_telemetry_mock allow a few milliseconds and can fail on a busy machine: then run them again by themselves.
# Everything runs in a network of its own. One line for each test with an unexpected result, the logs in $WORK/logs. Ends with 1 if a test fails that is not in
# missing.txt, or if one of those passes: then its line has to go. Ends with 2 for an incomplete run.
set -u; shopt -s extglob
here=$(cd "$(dirname "$0")" && pwd)
export LIBRDKAFKA=$(realpath "${LIBRDKAFKA:?the source of librdkafka}") KAFKA_PATH=$(realpath "${KAFKA:?the folder of Apache Kafka}")
export VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") WORK=${WORK:-${TMPDIR:-/tmp}/velocior-librdkafka} KAFKA LANES=${LANES:-8}
one_replica="0098_consumer_txn 0103_transactions 0107_topic_recreate 0111_delay_create_topics"
access="0081_admin 0109_auto_create_topics 0115_producer_auth 0119_consumer_auth 0135_sasl_credentials 0142_reauthentication"

# Three of the tests about access rules leave that part out as soon as clients sign in, because kafka-acls.sh would need a password too. Here it has one, so
# these tests are built once more without that question, and those of one_replica with one.
build_again() {
  local again=$WORK/again
  mkdir -p "$again"
  ln -s "$LIBRDKAFKA"/* "$again" && rm "$again/tests" && cp -r "$LIBRDKAFKA/tests" "$again"
  sed -i 's/return strcmp(sec, "plaintext");/return 0;/' "$again/tests/test.c"
  sed -i -E 's/(create_topic_wait_exists\([^;]*), 3, 5000\);/\1, 1, 5000);/; s/(create_topic\(NULL, topic\.c_str\(\), 1), 3\);/\1, 1);/' \
    "$again"/tests/{0098,0103,0107,0111}-*.c*
  make -C "$again/tests" build > "$WORK/logs/build" 2>&1 || { echo "the tests cannot be built once more, see $WORK/logs/build"; exit 2; }
}

# Two users, and what clients need to sign in as one of them.
sign_in() {
  for name in admin anna; do "$VELOCIOR" user $name <<< secret; done > "$WORK/users"
  printf '%s\n' security.protocol=SASL_PLAINTEXT sasl.mechanism=SCRAM-SHA-256 > "$WORK/admin"
  # Twice the time: some of these tests start kafka-acls.sh four times, and Java needs seconds for that.
  { cat "$WORK/admin"; printf '%s\n' sasl.username=anna sasl.password=secret test.timeout.multiplier=2; } > "$WORK/sign-in"
  echo 'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="secret";' >> "$WORK/admin"
  mkdir -p "$WORK/kafka/bin"
  printf '#!/bin/sh\nexec "%s/bin/kafka-acls.sh" --command-config "%s/admin" "$@"\n' "$KAFKA_PATH" "$WORK" > "$WORK/kafka/bin/kafka-acls.sh"
  chmod +x "$WORK/kafka/bin/kafka-acls.sh"
}

# Start with a fresh server for each test. The next test on this lane may need different settings.
one() {
  local log=$WORK/logs/$1 s=$WORK/$LANE port=$((19092 + LANE)) from=$LIBRDKAFKA args=() result code ready=no
  export BROKERS=127.0.0.1:$port RDKAFKA_TEST_CONF=$s/conf TEST_SCENARIO=default
  unset SUBTESTS TESTS_SKIP TESTS_SKIP_BEFORE
  rm -rf "$s"; mkdir -p "$s"; echo "bootstrap.servers=$BROKERS" > "$s/conf"
  if [[ " $access " == *" $1 "* ]]; then
    cat "$WORK/sign-in" >> "$s/conf"
    args=(--users "$WORK/users" --admin admin --without-rule allow)
    export KAFKA_PATH=$WORK/kafka
    case $1 in 0109_*|0115_*|0119_*) from=$WORK/again;; esac
  fi
  [[ " $one_replica " != *" $1 "* ]] || from=$WORK/again
  case $1 in
    0045_subscribe_update_topic_remove|0045_subscribe_update_non_exist_and_partchange|0107_topic_recreate|0111_delay_create_topics)
      TEST_SCENARIO=noautocreate; args=(--auto-create no);;
  esac
  cd "$from/tests" || return 2
  "$VELOCIOR" --listen "$BROKERS" --data "$s/data" --partitions 4 "${args[@]}" > "$WORK/logs/server-$1" 2>&1 &
  pid=$!
  trap 'kill "$pid" 2> /dev/null; wait "$pid" 2> /dev/null' EXIT
  for _ in $(seq 100); do
    kill -0 "$pid" 2> /dev/null || break
    if (exec 3<> /dev/tcp/127.0.0.1/$port) 2> /dev/null; then ready=yes; break; fi
    sleep 0.1
  done
  [ "$ready" = yes ] || { echo "server for $1 did not start"; return 2; }
  # -Q skips every SUB_TEST without reporting a skip. Some tests then pass without a single assertion.
  # Allow the runner's own timeouts (up to 1500 seconds for 0174) to report which test failed.
  { TESTS=$1 TEST_KAFKA_VERSION=4.4.0.0 LD_LIBRARY_PATH=../src:../src-cpp \
    timeout -k 3 1800 ./test-runner -L -p1 > "$log" 2>&1; } 2> /dev/null
  code=$?
  # A failed assertion can abort the runner before its summary. Its own timeout reports the test and sends SIGKILL.
  result=$(sed 's/\x1b\[[0-9;]*m//g' "$log" | awk -F'|' -v name="$1" '
    index($0, "### Test \"" name " (") || index($0, "### Test \"" name "\" failed") {
      r = index($0, "check_test_timeouts()") ? "TIMEOUT" : "FAILED"
    }
    { gsub(/ /, "") } $2 == name && !r { r = $3 } END { print r }')
  case "$code:$result" in
    0:PASSED|0:SKIPPED|1:FAILED|134:FAILED) ;;
    137:TIMEOUT) result=FAILED ;;
    *) echo "$1 has no reliable result (exit $code), see $log"; return 2 ;;
  esac
  kill -0 "$pid" 2> /dev/null || result=DIED
  echo "$1 $result" >> "$WORK/list"
}

case ${INSIDE:-} in
one) one "$1"; exit;;
'') INSIDE=net exec unshare --net "$0" "$@";;
esac
ip link set lo up; ulimit -c 0; ulimit -n 65536; rm -rf "$WORK"; mkdir -p "$WORK/logs"; : > "$WORK/list"
[ $# -gt 0 ] || set -- $(sed -n '/^struct test tests\[\]/,/^};/p' "$LIBRDKAFKA/tests/test.c" | tr '\n' ' ' | grep -oE '_TEST\([^)]*\)' |
  grep -vE 'TEST_F_LOCAL|TEST_F_MANUAL|0038_performance|0055_producer_latency|_TEST\(main' | sed -E 's/_TEST\(([0-9a-z_]+).*/\1/')
[ $# -gt 0 ] || { echo "no tests found in $LIBRDKAFKA/tests/test.c"; exit 2; }
[[ " $* " != *" "+(${access// /|})" "* ]] || sign_in
[[ " $* " != *" "+(${access// /|}|${one_replica// /|})" "* ]] || build_again
printf '%s\n' "$@" | INSIDE=one xargs -r -P "$LANES" --process-slot-var=LANE -n 1 "$0" || exit 2
diff -u <(printf '%s\n' "$@" | sort) <(cut -d' ' -f1 "$WORK/list" | sort) || { echo "incomplete test list"; exit 2; }

sort "$WORK/list" | awk -v missing="$here/missing.txt" '
  BEGIN { while ((getline line < missing) > 0) if (line !~ /^#/) { split(line, w, " "); why[w[1]] = substr(line, length(w[1]) + 2) } }
  { n[$2]++ }
  $2 == "PASSED" && $1 in why { print $1 " passes now: its line in missing.txt has to go"; bad = 1 }
  $2 == "DIED" || $2 == "FAILED" && !($1 in why) { print $1 " " $2; bad = 1 }
  END { printf "%d passed, %d failed, %d skipped by librdkafka itself\n", n["PASSED"], n["FAILED"] + n["DIED"], n["SKIPPED"]; exit bad }'
