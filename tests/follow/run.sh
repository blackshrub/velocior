#!/bin/bash
# Does a running Apache Kafka move to velocior with one command, and is everything where it was?
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/follow/run.sh
#
# Kafka gets three topics (one of them with five kinds of batches, one with a deleted beginning) and two groups. velocior copies them with --follow while programs
# write and a group reads. Then they stop, velocior is ended and started without --follow, and they go on there. Kafka's own client library compares every
# record with its offset, timestamp, key, value and headers, the beginning and end of each partition and the position of each group, and it counts what the
# groups read twice or not at all.
# KAFKA is an unpacked release of Apache Kafka 4 (needs Java 17 with jshell). Everything runs in a network of its own. One line for each check, OK or WRONG. Ends
# with the number of wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") WORK=${WORK:-${TMPDIR:-/tmp}/velocior-follow}
# Every server ends with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --pid --fork --kill-child --mount-proc "$0"
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/tmp"
at=127.0.0.1; replicas=(offsets.topic transaction.state.log share.coordinator.state.topic)
printf '%s\n' process.roles=broker,controller node.id=1 controller.quorum.voters=1@$at:9093 listeners=PLAINTEXT://$at:9092,CONTROLLER://$at:9093 \
  controller.listener.names=CONTROLLER advertised.listeners=PLAINTEXT://$at:9092 log.dirs="$WORK/kafka" "${replicas[@]/%/.replication.factor=1}" \
  {transaction.state.log,share.coordinator.state.topic}.min.isr=1 offsets.topic.num.partitions=5 group.initial.rebalance.delay.ms=0 > "$WORK/kafka.properties"
export LOG_DIR=$WORK/logs KAFKA_HEAP_OPTS='-Xms256M -Xmx1G' KAFKA_OPTS="-Djava.io.tmpdir=$WORK/tmp"
"$KAFKA/bin/kafka-storage.sh" format -t "$("$KAFKA/bin/kafka-storage.sh" random-uuid)" -c "$WORK/kafka.properties" > "$WORK/kafka.log" 2>&1
"$KAFKA/bin/kafka-server-start.sh" "$WORK/kafka.properties" >> "$WORK/kafka.log" 2>&1 &
for _ in $(seq 300); do (exec 3<> /dev/tcp/$at/9092) 2> /dev/null && break; sleep 0.1; done
timeout 120 jshell --class-path "$(printf '%s:' "$KAFKA"/libs/*.jar)" -R-Dfolder="$WORK" -R-Dkafka="$KAFKA" -R-Dvelocior="$VELOCIOR" -R-Djava.io.tmpdir="$WORK/tmp" "$here/move.jsh" 2>&1 |
  grep -vE 'SLF4J|StatusLogger'
exit "${PIPESTATUS[0]}"
