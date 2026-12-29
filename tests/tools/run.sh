#!/bin/bash
# Do Kafka Connect, Kafka Streams and Apache Flink work with velocior as they are?
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/tools/run.sh [connect] [connect-once] [streams] [streams-once] [two-phase] [flink-once]
#
# connect       A worker in distributed mode makes its three topics. A source reads 1,000 lines of a file into a topic, a sink writes them into another file. The
#               worker is killed (kill -9) while lines are on their way and started again. Every line has to arrive, and those from before the last commit only once.
# connect-once  The same source with exactly.once.source.support=enabled, on a server of its own. Whoever reads only committed records gets every line once.
# streams       The word count example counts, is stopped, loses its state on the disk and is started again with more words. The counts have to go on where they
#               were, which they can only do from the topic that keeps them.
# streams-once  The same with processing.guarantee=exactly_once_v2, on a server of its own. The program is killed (kill -9) while it counts, and what it had open is
#               aborted. No word may count twice, and whoever reads only committed records may see no count that was taken back.
# two-phase     A program writes to a database (a file) and to a topic, and has the same in both although it ends again and again between the two, once with the
#               server. It uses the classes of Kafka for two-phase commit (KIP-939). What nobody comes back for is ended with kafka-transactions.sh.
# flink-once    Flink copies one topic into another. Kill it with 700 lines in an open transaction and restore from a checkpoint after line 300.
#               With a JDK, set FLINK to an unpacked Flink 2.3.1 and FLINK_KAFKA to flink-sql-connector-kafka-5.1.0-2.3.jar.
#               The broker must accept Flink's default one-hour transaction timeout. Set it with the Kafka tool while the server runs.
#
# KAFKA is an unpacked release of Apache Kafka 4 (needs Java and curl). Nothing is set for the sake of velocior: the shorter times only keep the test short.
# Everything runs in a network of its own. One line for each program, the logs in $WORK/logs. Ends with 1 if one did not pass.
set -u
here=$(cd "$(dirname "$0")" && pwd); S=127.0.0.1:9092
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") WORK=${WORK:-${TMPDIR:-/tmp}/velocior-tools}
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net "$0" "$@"
if [ $# = 0 ]; then
  set -- connect connect-once streams streams-once two-phase
  [ -z "${FLINK:-}${FLINK_KAFKA:-}" ] || set -- "$@" flink-once
fi
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/logs"
export LOG_DIR=$WORK/logs/java
version=$(basename "$KAFKA"/libs/kafka-clients-*.jar .jar); version=${version##*-}

# Asks again until it is so, or gives up: until_ SECONDS WHAT COMMAND...
until_() { local last=$((SECONDS + $1)) what=$2; shift 2; until "$@"; do [ $SECONDS -lt $last ] || { echo "$what"; return 1; }; sleep 0.2; done; }
kill_() { kill "$1" "$2"; wait "$2" 2> /dev/null; }
tool() { local name=$1; shift; "$KAFKA/bin/$name.sh" --bootstrap-server $S "$@"; }

# What the two programs with a worker need: worker NAME PORT SETTING...
worker() {
  d=$WORK/$1 name=$1 end=127.0.0.1:$2/connectors; mkdir -p "$d"
  { sed 's/^offset.flush.interval.ms=.*/offset.flush.interval.ms=1000/' "$KAFKA/config/connect-distributed.properties"
    printf '%s\n' bootstrap.servers=$S "listeners=http://127.0.0.1:$2" "plugin.path=$(echo "$KAFKA"/libs/connect-file-*.jar)" {,consumer.}session.timeout.ms=6000 {,consumer.}heartbeat.interval.ms=2000 "${@:3}"; } > "$d/worker"
  start() { "$KAFKA/bin/connect-distributed.sh" "$d/worker" >> "$WORK/logs/$name" 2>&1 & worker=$!; until_ 40 "the worker does not answer" curl -sf -o /dev/null $end; }
  add() { curl -sf -o /dev/null -X PUT -H 'Content-Type: application/json' "$end/$1/config" -d "{\"connector.class\":\"$2\",\"file\":\"$d/$3\",\"$4\":\"lines\"${5:+,$5}}"; }
}

connect() {
  worker connect 8083
  arrived() { [ "$(sort -u "$d/out" 2> /dev/null | wc -l)" = "$1" ]; }
  committed() { [[ $(curl -s $end/source/offsets) == *"\"position\":$(stat -c %s "$d/in")"[,}]* && $(curl -s $end/sink/offsets) == *'"kafka_offset":300'[,}]* ]]; }
  trap 'kill -9 $worker 2> /dev/null' EXIT  # not local: this runs after the function has ended
  seq -f 'line %g' 300 > "$d/in"
  start && add source FileStreamSource in topic && add sink FileStreamSink out topics || { echo "the worker takes no connector"; return 1; }
  until_ 40 "the first 300 lines did not arrive" arrived 300 && until_ 20 "the first 300 lines were not committed" committed || return 1
  for i in $(seq 301 1000); do echo "line $i"; sleep 0.005; done >> "$d/in" & local writer=$!
  sleep 2; kill_ -9 $worker; local before=$(sort -u "$d/out" | wc -l); wait $writer
  start && until_ 60 "$(sort -u "$d/out" | wc -l) of 1000 lines arrived after the kill" arrived 1000 || return 1
  sleep 2; [ "$(sort -u "$d/out")" = "$(sort "$d/in")" ] || { echo "other lines arrived than were written"; return 1; }
  [ -z "$(sort "$d/out" | uniq -d | awk '$2 <= 300')" ] || { echo "committed lines came again after the kill"; return 1; }
  echo "passed: 1000 of 1000 lines, killed after $before, $(sort "$d/out" | uniq -d | wc -l) came twice"
}

connect-once() {
  S=127.0.0.1:9094; serve connect-once || return 1
  worker connect-once 8084 exactly.once.source.support=enabled
  trap 'kill -9 $worker $reader 2> /dev/null; kill $server; wait $server 2> /dev/null; rm -rf "$data"' EXIT
  arrived() { [ "$(sort -u "$d/out" | wc -l)" = "$1" ]; }
  seq -f 'line %g' 300 > "$d/in"
  tool kafka-topics --create --topic lines --partitions 1 > /dev/null || { echo "the topic could not be made"; return 1; }
  "$KAFKA/bin/kafka-console-consumer.sh" --bootstrap-server $S --topic lines --from-beginning --isolation-level read_committed \
    > "$d/out" 2> "$WORK/logs/connect-once.reader" & reader=$!
  start && add source FileStreamSource in topic '"exactly.once.support":"required"' || { echo "the worker takes no connector"; return 1; }
  until_ 40 "the first 300 lines did not arrive" arrived 300 || return 1
  for i in $(seq 301 2000); do echo "line $i"; sleep 0.002; done >> "$d/in" & local writer=$!
  sleep 2.5; kill_ -9 $worker; local before=$(wc -l < "$d/out"); wait $writer
  [ $before -gt 300 ] && [ $before -lt 2000 ] || { echo "it was not at work when it was killed, after $before lines"; return 1; }
  start && until_ 60 "$(sort -u "$d/out" | wc -l) of 2000 lines arrived after the kill" arrived 2000 || return 1
  sleep 2; [ "$(wc -l < "$d/out")" = 2000 ] || { echo "$(sort "$d/out" | uniq -d | wc -l) lines came twice"; return 1; }
  echo "passed: 2000 of 2000 lines, each of them once, killed after $before"
}

streams() { count streams -15; }
streams-once() { S=127.0.0.1:9093; serve streams-once && own=$server && count streams-once -9 processing.guarantee=exactly_once_v2; }

# Counts words, ends the program with this signal, and counts more: count NAME SIGNAL SETTING...
count() {
  local d=$WORK/$1 name=$1 signal=$2; shift 2; mkdir -p "$d"
  printf '%s\n' "state.dir=$d/state" bootstrap.servers=$S session.timeout.ms=6000 heartbeat.interval.ms=2000 "$@" > "$d/settings"
  start() { "$KAFKA/bin/kafka-run-class.sh" org.apache.kafka.streams.examples.wordcount.WordCountDemo "$d/settings" >> "$WORK/logs/$name" 2>&1 & demo=$!; }
  words() { seq "$1" "$2" | awk '{print "all w" $1 % 7, "n" $1 % 11}' | tee -a "$d/in" | tool kafka-console-producer --topic streams-plaintext-input > /dev/null 2>&1; }
  right() { [ "$(awk '{n[$1] = $2} END {for (w in n) print w, n[w]}' "$d/out" | sort)" = "$(tr ' ' '\n' < "$d/in" | sort | uniq -c | awk '{print $2, $1}' | sort)" ]; }
  # A count that goes back was no commit.
  rises() { awk '$2 <= n[$1] {print "the count of " $1 " went from " n[$1] " to " $2; exit 1} {n[$1] = $2}' "$d/out"; }
  trap 'kill -9 $demo $reader 2> /dev/null; [ -z "${own:-}" ] || { kill $own; wait $own 2> /dev/null; rm -rf "$data"; }' EXIT
  tool kafka-topics --create --topic streams-plaintext-input --partitions 2 > /dev/null && tool kafka-topics --create --topic streams-wordcount-output --partitions 2 --config cleanup.policy=compact > /dev/null || { echo "the topics could not be made"; return 1; }
  "$KAFKA/bin/kafka-console-consumer.sh" --bootstrap-server $S --topic streams-wordcount-output --from-beginning --formatter-property print.key=true --isolation-level read_committed \
    --formatter-property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer > "$d/out" 2> "$WORK/logs/$name.reader" & reader=$!
  start; words 1 2000; until_ 60 "wrong counts at the first start" right || return 1
  if [ $signal = -9 ]; then
    # It has to be at work when it is killed: some of these words are counted by then, and some are not.
    words 2001 12000 & local writer=$!; seen() { [ "$(wc -l < "$d/out")" -gt 8000 ]; }
    until_ 40 "it counts nothing more" seen || return 1
    kill_ -9 $demo; local before=$(wc -l < "$d/out"); wait $writer
    ! right || { echo "it was killed after its work, not during it"; return 1; }
  else
    kill_ $signal $demo
  fi
  rm -rf "$d/state"
  start; words 12001 13000; until_ 90 "wrong counts after the second start" right || return 1
  sleep 2; right || { echo "the counts went on after the last word"; return 1; }
  [ $signal != -9 ] || rises || return 1
  echo "passed: $(tr ' ' '\n' < "$d/in" | wc -l) words counted, killed with $signal${before:+ after $before} and started without its own state"
}

flink-once() {
  S=127.0.0.1:9095; serve flink-once || return 1
  trap 'if [ -n "${demo:-}" ]; then kill_ -9 "$demo"; fi; kill $server; wait $server; rm -rf "$data"' EXIT
  local d=$WORK/flink log=$WORK/logs/flink-once topic
  local cp="$d:${FLINK:?set FLINK}/lib/*:${FLINK_KAFKA:?set FLINK_KAFKA}:$KAFKA/libs/kafka-clients-$version.jar"
  mkdir -p "$d"
  javac -cp "$cp" -d "$d" "$here/FlinkOnce.java" || return 1
  tool kafka-configs --alter --entity-type brokers --entity-default --add-config transaction.max.timeout.ms=3600000 || return 1
  for topic in input output; do tool kafka-topics --create --topic "$topic" --partitions 1 || return 1; done
  java -cp "$cp" FlinkOnce "$S" "$d" > "$log" 2>&1 & demo=$!
  ready() { [ -f "$d/ready" ] || ! kill -0 "$demo" 2> /dev/null; }
  until_ 100 "no checkpoint with an open transaction" ready && [ -f "$d/ready" ] || { tail "$log"; return 1; }
  kill_ -9 "$demo"; local code=$?; demo=
  [ "$code" = 137 ] || { echo "Flink exited before the kill"; return 1; }
  timeout 100 java -cp "$cp" FlinkOnce "$S" "$d" >> "$log" 2>&1 || { tail "$log"; return 1; }
  echo "passed: 1000 lines in order, each once, killed with 700 uncommitted and restored from a checkpoint"
}

two-phase() {
  S=127.0.0.1:9096; serve two-phase || return 1
  trap 'kill $server; wait $server; rm -rf "$data"' EXIT
  local d=$WORK/two-phase log=$WORK/logs/two-phase cp="$WORK/two-phase:$KAFKA/libs/*" first=1 at code
  mkdir -p "$d"; javac -cp "$cp" -d "$d" "$here/TwoPhase.java" || return 1
  run() { java -cp "$cp" TwoPhase $S "$d" "$@" >> "$log" 2>&1; }
  terminate() { tool kafka-transactions forceTerminateTransaction --transactionalId transfers; }
  tool kafka-topics --create --topic transfers --partitions 3 || return 1
  ! run 1 sent && grep -q TransactionalIdAuthorizationException "$log" || { echo "it was not refused before it was allowed"; return 1; }
  tool kafka-configs --alter --entity-type brokers --entity-default --add-config transaction.two.phase.commit.enable=true || return 1
  for at in sent stored stored sent; do
    run $first $at; code=$?; [ $code = 9 ] || { tail "$log"; return 1; }
    [ $first != 1001 ] || { kill_ -9 $server; up two-phase || return 1; }
    first=$((first + 1000))
  done
  run end || { tail "$log"; return 1; }
  [ "$(grep -c 'and committed it' "$log") $(grep -c 'and aborted it' "$log")" = "2 2" ] || { echo "not every open transaction was found"; return 1; }
  run $first sent; tool kafka-transactions describe --transactional-id transfers | grep -q Ongoing || { echo "the last one is not open"; return 1; }
  terminate && run end && [ "$(grep -c ' open and ' "$log")" = 4 ] || { echo "kafka-transactions.sh did not end the last one"; return 1; }
  echo "passed: $(tail -1 "$log") are the same in the database and the topic, 2 of 5 ends between the two were committed by the next program"
}

# Starts a server on $S that keeps its data until the end: serve NAME
serve() {
  data=$(mktemp -d -p /dev/shm velocior-tools.XXXXXX); up "$1"
}
up() {
  "$VELOCIOR" --listen $S --data "$data" >> "$WORK/logs/velocior-$1" 2>&1 & server=$!
  until (: < "/dev/tcp/${S/:/\/}") 2> /dev/null; do kill -0 $server || return 1; sleep 0.05; done
}

serve all || exit 1
trap 'kill $server; wait $server 2> /dev/null; rm -rf "$data"' EXIT
for program in "$@"; do ("$program" > "$WORK/logs/$program.result" 2>&1) & running[$!]=$program; done
failed=0
for process in "${!running[@]}"; do
  program=${running[$process]}; wait "$process" || failed=1
  release=$version
  if [ "$program" = flink-once ]; then release=$(basename "${FLINK:-}"/lib/flink-dist-*.jar .jar); release=${release#flink-dist-}; fi
  printf '%-13s %-6s %s\n' "$program" "$release" "$(tail -1 "$WORK/logs/$program.result" | sed '/^passed/!s/^/failed: /')"
done
exit $failed
