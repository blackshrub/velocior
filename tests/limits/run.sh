#!/bin/bash
# Do limits for clients mean the same as in Apache Kafka? The tools of Kafka set them on both servers, and a producer of Kafka has to slow down to them.
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/limits/run.sh
#
# kafka-configs.sh sets, shows and removes limits: what it prints has to be equal, apart from the order of the lines. kafka-producer-perf-test.sh then sends for 25
# seconds as a client with a limit of its own and as one with the default limit: the speed has to be within a tenth of the limit.
# KAFKA is an unpacked release of Apache Kafka 4, like 4.4 (needs Java 17). Everything runs in a network of its own. One line for each check, OK or WRONG,
# and what the programs said in $WORK. Ends with the number of wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}")
export WORK=${WORK:-${TMPDIR:-/tmp}/velocior-limits}
# The servers end with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --pid --fork --kill-child --mount-proc "$0"
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/tmp"; cd "$WORK" || exit 1
export LOG_DIR=$WORK/logs KAFKA_HEAP_OPTS=-Xmx1G KAFKA_OPTS="-Djava.io.tmpdir=$WORK/tmp"
failed=0
up() { for _ in $(seq 300); do (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null && return; sleep 0.1; done; echo "port $1 does not answer"; exit 1; }
right() { echo "OK     $1"; }
wrong() { echo "WRONG  $1"; failed=$((failed + 1)); }

"$VELOCIOR" --listen 127.0.0.1:9092 --data velocior > velocior.log 2>&1 &
cat > kafka.properties <<END
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9194
listeners=PLAINTEXT://127.0.0.1:9094,CONTROLLER://127.0.0.1:9194
controller.listener.names=CONTROLLER
log.dirs=$WORK/kafka
offsets.topic.replication.factor=1
END
"$KAFKA/bin/kafka-storage.sh" format -t "$("$KAFKA/bin/kafka-storage.sh" random-uuid)" -c kafka.properties > format.log 2>&1 || { cat format.log; exit 1; }
"$KAFKA/bin/kafka-server-start.sh" kafka.properties > kafka.log 2>&1 &
up 9092; up 9094

# both NAME ARGUMENT... : kafka-configs.sh with these arguments says the same on both servers.
both() {
  local name=$1 asked=(); shift
  for port in 9092 9094; do "$KAFKA/bin/kafka-configs.sh" --bootstrap-server "127.0.0.1:$port" "$@" 2>&1 | sed 's/, */\n/g' | sort > "$name-$port.txt" & asked+=($!); done; wait "${asked[@]}"
  if [ -s "$name-9094.txt" ] && diff "$name-9094.txt" "$name-9092.txt" > "$name.diff"; then right "$name"; else wrong "$name"; head -n 20 "$name.diff"; fi
}
set_() { local name=$1 limits=$2; shift 2; both "$name" --alter --add-config "$limits" "$@"; }
set_ "a limit for a client id" producer_byte_rate=500000,consumer_byte_rate=1000000 --entity-type clients --entity-name slow
set_ "a default for all other client ids" producer_byte_rate=2000000 --entity-type clients --entity-default
set_ "a limit for a user" request_percentage=50 --entity-type users --entity-name anna
set_ "a limit for a user with a client id" producer_byte_rate=100000 --entity-type users --entity-name anna --entity-type clients --entity-name slow
both "what counts for client ids" --describe --entity-type clients
both "what counts for users" --describe --entity-type users
both "what counts for one user with all client ids" --describe --entity-type users --entity-name anna --entity-type clients
both "a limit that does not exist" --alter --add-config no_such_rate=5 --entity-type clients --entity-name slow
both "a limit is taken away" --alter --delete-config consumer_byte_rate --entity-type clients --entity-name slow
both "what is left" --describe --entity-type clients

# speed PORT CLIENT RATE : records of 1 KB for 25 seconds at this rate, and the speed that was reached, in bytes a second
speed() {
  "$KAFKA/bin/kafka-topics.sh" --bootstrap-server "127.0.0.1:$1" --create --topic "speed-$2" > /dev/null 2>&1
  "$KAFKA/bin/kafka-producer-perf-test.sh" --topic "speed-$2" --num-records $(($3 / 40)) --record-size 1000 --throughput -1 --bootstrap-server "127.0.0.1:$1" \
    --command-property client.id="$2" batch.size=16384 linger.ms=5 > "speed-$2-$1.txt" 2>&1
  awk '/99.9th/ {print int($4 * 1000)}' "speed-$2-$1.txt" > "reached-$2-$1.txt"
}
running=()
for port in 9092 9094; do speed $port slow 500000 & running+=($!); speed $port other 2000000 & running+=($!); done
wait "${running[@]}"
for c in "slow 500000" "other 2000000"; do
  set -- $c
  reached=$(cat "reached-$1-9092.txt")
  # Kafka lets through at the beginning what the client could have used in ten seconds, so it is not a measure here.
  what="client $1 with a limit of $2 bytes a second reaches ${reached:-nothing} in 25 seconds, and $(cat "reached-$1-9094.txt") with Kafka"
  if [ "${reached:-0}" -gt $(($2 * 9 / 10)) ] && [ "$reached" -lt $(($2 * 11 / 10)) ]; then right "$what"; else wrong "$what"; fi
done
echo "$failed wrong"; exit $((failed > 0))
