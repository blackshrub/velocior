#!/bin/bash
# Do consumers of the new protocol (KIP-848, group.protocol=consumer) work as they are? The console tools of Apache Kafka, and librdkafka if there is a
# Python that has it.
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior [PYTHON=/path/to/python] tests/groups/run.sh
#
# A topic with six partitions holds the records 0, 1, 2 and so on, so that lost and repeated ones show. On one server a consumer reads 1,000 of them, commits
# and closes, and in another group a classic consumer, a new one and a classic one follow each other. On a second server two consumers share a group and
# 600 records, and 600 more after the server was stopped and started again with the same data. The server does not know patterns yet: a subscription to one
# has to end with an error, and not hang.
# KAFKA is an unpacked release of Apache Kafka 4 whose console tools know --command-property, like 4.4 (needs Java). PYTHON has to have confluent-kafka 2.12
# or later. Everything runs in a network of its own. One line for each check, OK or WRONG, and what the programs said in $WORK. Ends with the number of
# wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}")
export WORK=${WORK:-${TMPDIR:-/tmp}/velocior-groups}
# The servers end with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --pid --fork --kill-child --mount-proc "$0"
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/tmp"; cd "$WORK" || exit 1
export LOG_DIR=$WORK/logs KAFKA_HEAP_OPTS=-Xmx512M KAFKA_OPTS="-Djava.io.tmpdir=$WORK/tmp"
steady=127.0.0.1:9092 restarted=127.0.0.1:9093 clients="tools ${PYTHON:+librdkafka}" failed=0

# serve NAME ADDRESS: with the data of that name, and waits until it answers
serve() {
  "$VELOCIOR" --listen "$2" --data "$1" >> "$1.log" 2>&1 &
  server=$!
  for _ in $(seq 100); do (exec 3<> "/dev/tcp/${2/://}") 2> /dev/null && break; sleep 0.1; done
}
# tool NAME ADDRESS OPTION...
tool() { timeout "${limit:-30}" "$KAFKA/bin/kafka-$1.sh" --bootstrap-server "$2" "${@:3}"; }
# write FIRST LAST ADDRESS: the number is the key too, so that every partition gets some
write() { seq "$1" "$2" | sed 's/.*/&\t&/' | tool console-producer "$3" --topic orders --reader-property parse.key=true; }
# Both take ADDRESS TOPIC PROTOCOL GROUP [COUNT].
tools() { tool console-consumer "$1" --topic "$2" --command-property group.protocol="$3" --group "$4" --from-beginning ${5:+--max-messages "$5"}; }
librdkafka() { timeout "${limit:-30}" "$PYTHON" -B "$here/with_confluent.py" "$@"; }

# check WHAT GROUP COMMAND...: if it is wrong, what the command says and the last words of the consumers
check() {
  local what=$1 group=$2 said; shift 2
  said=$("$@") && echo "OK     $what" && return
  echo "WRONG  $what"; { echo "$said"; tail -qn 1 "$group".*log; } | cut -c1-300; failed=$((failed + 1))
}
# once LAST FILE...: every record from 0 to LAST, each once
once() {
  diff <(seq 0 "$1" | sort) <(sort "${@:2}") > difference; local same=$?
  echo "$(grep -c '^<' difference) records lost, $(grep -c '^>' difference) too many"; return $same
}
# shared FIRST LAST GROUP: every record up to LAST once in total, some of those from FIRST on at each of the two, and both still run
shared() {
  local n new wrong=0
  for n in 1 2; do
    new=$(awk -v first="$1" '$1 >= first' "$3.$n.out" | wc -l)
    echo "consumer $n: $new new records, $(cat "$3.$n.ended" 2> /dev/null || echo still runs)"
    [ "$new" -gt 0 ] && [ ! -e "$3.$n.ended" ] || wrong=1
  done
  once "$2" "$3".[12].out && return $wrong
}
# column NUMBER GROUP FILE WANTED: what the lines of the group have there
column() { grep "^$2 " "$3" || echo "the group is not listed"; [ "$(awk -v group="$2" -v n="$1" '$1 == group { print $n }' "$3" | xargs)" = "$4" ]; }
# refused NAME: the program ended with what the server answered. A status of 124 is one that hung.
refused() { echo "status $(cat "$1.status")"; [ "$(cat "$1.status")" = 1 ] && grep -q 'KafkaException.*Broker: Invalid request' "$1.log"; }
# arrive COUNT: waits until both groups have so many, and a second more for those that come twice
arrive() {
  for client in $clients; do
    for _ in $(seq 200); do [ "$(cat "$client-pair".[12].out | wc -l)" -ge "$1" ] && break; sleep 0.1; done
  done
  sleep 1
}

one_after_the_other() {
  local n=0 protocol count
  while read -r protocol count; do
    n=$((n + 1)); $1 $steady orders "$protocol" "$1-mixed" "$count" < /dev/null > "$1-mixed.$n.out" 2> "$1-mixed.$n.log"
  done <<< "classic 500
consumer 250
classic 250"
}
on_the_steady_server() {
  tool topics $steady --create --topic orders --partitions 6; write 0 999 $steady
  for client in $clients; do
    $client $steady orders consumer "$client-alone" 1000 > "$client-alone.1.out" 2> "$client-alone.1.log" &
    one_after_the_other "$client" &
  done
  [ -z "${PYTHON:-}" ] || { limit=10 librdkafka $steady '^orders.*' consumer pattern 1 > pattern.log 2>&1; echo $? > pattern.status; } &
  wait
  tool consumer-groups $steady --describe --all-groups > offsets & tool groups $steady --list > types & wait
}

serve steady $steady; on_the_steady_server > steady.tools.log 2>&1 & others=$!
serve restarted $restarted
{
  tool topics $restarted --create --topic orders --partitions 6
  for client in $clients; do
    for n in 1 2; do
      { limit=100 $client $restarted orders consumer "$client-pair" > "$client-pair.$n.out" 2> "$client-pair.$n.log"
        echo "ended with $?" > "$client-pair.$n.ended"; } &
    done
  done
  for _ in $(seq 10); do
    tool consumer-groups $restarted --describe --all-groups --state > state; [ "$(grep -cE 'Stable +2' state)" = "$(wc -w <<< "$clients")" ] && break
  done
  tool consumer-groups $restarted --describe --all-groups --members --verbose > members
  write 0 599 $restarted; arrive 600
} > restarted.tools.log 2>&1
for client in $clients; do
  check "$client: two consumers in a group have three partitions each" "$client-pair" column 5 "$client-pair" members "3 3"
  check "$client: 600 new records came once, some to each of the two" "$client-pair" shared 0 599 "$client-pair"
done
{ kill -TERM $server; wait $server; serve restarted $restarted; write 600 1199 $restarted; arrive 1200; } >> restarted.tools.log 2>&1
for client in $clients; do
  check "$client: the server started again, both went on, and 600 more records came once" "$client-pair" shared 600 1199 "$client-pair"
done
wait $others
for client in $clients; do
  check "$client: one consumer read 1,000 records, each once" "$client-alone" once 999 "$client-alone.1.out"
  check "$client: it committed all of them, the lag is 0 in six partitions" "$client-alone" column 6 "$client-alone" offsets "0 0 0 0 0 0"
  check "$client: its group has the type Consumer" "$client-alone" column 2 "$client-alone" types Consumer
  check "$client: a classic consumer, a new one and a classic one went on where the one before stopped" "$client-mixed" once 999 "$client-mixed".[123].out
done
[ -z "${PYTHON:-}" ] || check "librdkafka: a subscription to a pattern ends with an error within 10 seconds" pattern refused pattern
exit $failed
