#!/bin/bash
# Does a running Apache Kafka, Confluent or Redpanda move to velocior with one command, and is everything where it was?
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/follow/run.sh [move] [transactions]
#   sudo KAFKA=/path/to/kafka SOURCE=confluent CONFLUENT=/path/to/confluent VELOCIOR=target/release/velocior tests/follow/run.sh
#   sudo KAFKA=/path/to/kafka SOURCE=redpanda REDPANDA=/path/to/redpanda VELOCIOR=target/release/velocior tests/follow/run.sh
#
# Two stories, side by side, each with a source of its own:
# move          The source gets three topics (one of them with five kinds of batches, one with a deleted beginning) and two groups. velocior copies them with --follow
#               while programs write and a group reads. Then they stop, velocior is ended and started without --follow, and they go on there. Kafka's own client
#               library compares every record with its offset, timestamp, key, value and headers, the beginning and end of each partition and the position of each
#               group, and it counts what the groups read twice or not at all.
# transactions  Programs commit and abort transactions, and one adds up what they write with exactly once. One is gone in the middle of a transaction: velocior has to say
#               which one holds up the switch, and the command that it names has to end it. Another one has only stored the first position of a group, and holds it up too.
#               After the switch the same programs go on, and every number counts once.
# SOURCE is what runs before the move: kafka (when it is not set), confluent or redpanda. KAFKA is an unpacked release of Apache Kafka 4 (needs Java 17 with
# jshell): its client library and its tools are used with every source. CONFLUENT is an unpacked release of Confluent Community, REDPANDA the folder of Redpanda
# with lib and libexec, or the one that has it in opt/redpanda. Everything runs in a network of its own. One line for each check, OK or WRONG, and a NOTE where a
# source lacks something. Ends with the number of wrong ones, or with 1 if there were two stories.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") WORK=${WORK:-${TMPDIR:-/tmp}/velocior-follow}
SOURCE=${SOURCE:-kafka}
case $SOURCE in
  kafka) home=$KAFKA end=.sh ;;
  confluent) home=${CONFLUENT:?the folder of Confluent} end= ;; # its scripts have no ending
  redpanda) home=${REDPANDA:?the folder of Redpanda}; [ -e "$home/libexec" ] || home=$home/opt/redpanda ;;
  *) echo "SOURCE is kafka, confluent or redpanda, not $SOURCE" >&2; exit 2 ;;
esac
[ $# = 0 ] && set -- move transactions
if [ $# -gt 1 ]; then
  mkdir -p "$WORK"; all=0
  for story; do WORK=$WORK/$story "$0" "$story" > "$WORK/$story.txt" 2>&1 & runs+=($!); done
  for story; do wait "${runs[0]}" || all=1; runs=("${runs[@]:1}"); echo "== $story"; cat "$WORK/$story.txt"; done
  exit $all
fi
[ -e "$here/$1.jsh" ] && [ "$1" != common ] || { echo "there is no story $1" >&2; exit 2; }
# Every server ends with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --pid --fork --kill-child --mount-proc "$0" "$1"
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/tmp"
at=127.0.0.1; replicas=(offsets.topic transaction.state.log share.coordinator.state.topic)
export LOG_DIR=$WORK/logs KAFKA_HEAP_OPTS='-Xms256M -Xmx1G' KAFKA_OPTS="-Djava.io.tmpdir=$WORK/tmp"
if [ "$SOURCE" = redpanda ]; then
  printf '%s\n' redpanda: "  data_directory: $WORK/redpanda" "  node_id: 0" "  seed_servers: []" "  empty_seed_starts_cluster: true" \
    "  rpc_server: {address: $at, port: 33145}" "  advertised_rpc_api: {address: $at, port: 33145}" "  kafka_api: [{address: $at, port: 9092}]" \
    "  advertised_kafka_api: [{address: $at, port: 9092}]" "  admin: [{address: $at, port: 9644}]" > "$WORK/redpanda.yaml"
  mkdir "$WORK/redpanda" # overprovisioned: it leaves the cores to others while it has nothing to do
  LD_LIBRARY_PATH="$home/lib" "$home/lib/ld.so" "$home/libexec/redpanda" --redpanda-cfg "$WORK/redpanda.yaml" --smp 2 --memory 2G --reserve-memory 0M \
    --overprovisioned > "$WORK/redpanda.log" 2>&1 &
else
  printf '%s\n' process.roles=broker,controller node.id=1 controller.quorum.voters=1@$at:9093 listeners=PLAINTEXT://$at:9092,CONTROLLER://$at:9093 \
    controller.listener.names=CONTROLLER advertised.listeners=PLAINTEXT://$at:9092 log.dirs="$WORK/kafka" "${replicas[@]/%/.replication.factor=1}" \
    {transaction.state.log,share.coordinator.state.topic}.min.isr=1 offsets.topic.num.partitions=5 group.initial.rebalance.delay.ms=0 > "$WORK/kafka.properties"
  "$home/bin/kafka-storage$end" format -t "$("$home/bin/kafka-storage$end" random-uuid)" -c "$WORK/kafka.properties" > "$WORK/kafka.log" 2>&1
  "$home/bin/kafka-server-start$end" "$WORK/kafka.properties" >> "$WORK/kafka.log" 2>&1 &
fi
for _ in $(seq 300); do (exec 3<> /dev/tcp/$at/9092) 2> /dev/null && break; sleep 0.1; done
timeout 120 jshell --class-path "$(printf '%s:' "$KAFKA"/libs/*.jar)" -R-Dfolder="$WORK" -R-Dkafka="$KAFKA" -R-Dsource="${SOURCE^}" -R-Dvelocior="$VELOCIOR" \
  -R-Djava.io.tmpdir="$WORK/tmp" "$here/common.jsh" "$here/$1.jsh" 2>&1 |
  grep -vE 'SLF4J|StatusLogger' | tee "$WORK/story.txt"
code=${PIPESTATUS[0]}
# jshell goes on after a line that it cannot read, and ends as if nothing had happened.
[ "$code" != 0 ] || grep -q '^All right' "$WORK/story.txt" || { echo "WRONG  the story did not come to its end"; code=1; }
exit "$code"
