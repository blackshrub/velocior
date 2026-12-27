#!/bin/bash
# What many partitions cost: the same six steps with velocior and with Kafka, one after the other on the same machine, each from an empty folder.
#
#   sudo DATA=/path/to/scratch KAFKA=/opt/kafka PYTHON=/path/to/python bench/partitions.sh 100000 velocior kafka
#
# First the number of partitions, then the servers. PYTHON (python3) needs the package confluent-kafka, partitions.py is the client.
#
# Steps    create   topics of 1,000 partitions each, the last one smaller, one request after the other: until the last one is confirmed, and until
#                   the metadata of all partitions can be read, each with a leader
#          memory   resident memory after that, and what is in the data folder. The size is what the files take on the disk
#          idle     processor time in 10 seconds in which nobody asks for anything
#          spread   one producer sends one record of 1 KB to every partition (acks=all): until the last one is acknowledged, the processor time of
#                   the server for it, and its highest memory since it was started
#          load     10,000 records of 1 KB a second for 10 seconds from 4 producers to 100 partitions chosen at random, the same ones for each
#                   server. Latency counts from when a record was due, so a server cannot hide a stop
#          restart  killed (kill -9) and started again: from the start until the metadata of all partitions can be read, and until one record in
#                   the last partition is acknowledged
#
# A step that takes longer than LIMIT (300) seconds is "not finished", and the next server follows. The client library needs a part of the time
# itself to read the metadata of many partitions, the same part with each server.
#
# Every server runs with the settings it comes with and is started as in compare.sh: a record is confirmed before it is on the disk. The limit of
# open files is raised for both. Kafka maps two files into memory for each partition and needs a higher vm.max_map_count for many of them. That is a
# setting of the whole machine, so this script only checks it. Kafka gets KAFKA_HEAP_OPTS as it is. Without it the heap is 1 GB, the value of its own
# start script.
#
# VELOCIOR names the program of this repository (default target/release), SERVER_CORES (0-7) and LOAD_CORES (8-15) keep server and client apart.
# DATA/partitions is deleted at the start and at the end.
set -u
export LC_ALL=C
[ "${INSIDE:-}" ] || exec env INSIDE=1 unshare -n bash "$0" "$@"
here=$(cd "$(dirname "$0")/.." && pwd); D=${DATA:?needs a folder for the data of the servers}/partitions; P=
VELOCIOR=${VELOCIOR:-$here/target/release/velocior}; PYTHON=${PYTHON:-python3}; LIMIT=${LIMIT:-300}
SERVER_CORES=${SERVER_CORES:-0-7}; LOAD_CORES=${LOAD_CORES:-8-15}
[ $# -ge 2 ] && [ "$1" -gt 0 ] || { echo "usage: bench/partitions.sh COUNT SERVER..." >&2; exit 2; }
COUNT=$1; shift
versions=
for server in "$@"; do
  case $server in
  velocior) version=$("$VELOCIOR" --version) || exit 2 ;;
  kafka)
    version=$(ls "$KAFKA"/libs/kafka-clients-*.jar) || exit 2; version=${version##*kafka-clients-}; version=${version%.jar}
    [ "$(cat /proc/sys/vm/max_map_count)" -ge $((COUNT * 2 + 10000)) ] || {
      echo "too few memory maps for kafka with $COUNT partitions: sysctl -w vm.max_map_count=$((COUNT * 4 + 10000))" >&2; exit 2; } ;;
  *) echo "unknown server: $server" >&2; exit 2 ;;
  esac
  versions="$versions$server $version, "
done
library=$("$PYTHON" -c 'import confluent_kafka; print(confluent_kafka.libversion()[0])') || exit 2
files=$(cat /proc/sys/fs/nr_open); ulimit -n $((files < 10000000 ? files : 10000000)) || exit 2
ip link set lo up
trap '[ "$P" ] && kill -9 $P 2>/dev/null' EXIT

# Kafka does not run as root, so that a full disk or a wrong path harms nobody.
kafka() {
  if [ ! -e "$D/properties" ]; then
    printf '%s\n' process.roles=broker,controller node.id=1 controller.quorum.voters=1@127.0.0.1:9093 log.dirs="$D/data" \
      listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093 advertised.listeners=PLAINTEXT://127.0.0.1:9092 \
      controller.listener.names=CONTROLLER offsets.topic.replication.factor=1 transaction.state.log.replication.factor=1 \
      transaction.state.log.min.isr=1 > "$D/properties"
    chown -R 65534:65534 "$D"
    as "$KAFKA/bin/kafka-storage.sh" format -t AAAAAAAAAAAAAAAAAAAAAQ -c "$D/properties" >> "$D/log" 2>&1
  fi
  run as "$KAFKA/bin/kafka-server-start.sh" "$D/properties"
}
as() { setpriv --reuid=65534 --regid=65534 --clear-groups env HOME=/tmp LOG_DIR="$D/logs" "$@"; }

# Starts a program on the cores of the server and remembers its number.
run() {
  if [ "$1" = as ]; then
    shift
    taskset -c "$SERVER_CORES" setpriv --reuid=65534 --regid=65534 --clear-groups env HOME=/tmp LOG_DIR="$D/logs" "$@" >> "$D/log" 2>&1 &
  else
    taskset -c "$SERVER_CORES" "$@" >> "$D/log" 2>&1 &
  fi
  P=$!
}

# Starts the server and waits until it answers.
start() {
  begin=$EPOCHREALTIME
  case $server in
  velocior) run "$VELOCIOR" --data "$D/data" --listen 127.0.0.1:9092 --confirm system ;;
  kafka) kafka ;;
  esac
  until answers; do
    sleep 0.002; kill -0 $P 2>/dev/null || return 1
    [ $((${EPOCHREALTIME%.*} - ${begin%.*})) -lt "$LIMIT" ] || return 124
  done
}
# Asks which requests the server knows, as every client does first.
answers() { (exec 3<>/dev/tcp/127.0.0.1/9092 && printf '\0\0\0\x0a\0\x12\0\0\0\0\0\1\xff\xff' >&3 && [ "$(timeout 5 head -c 4 <&3 | wc -c)" = 4 ]) 2>/dev/null; }
stop() { kill -9 $P 2>/dev/null; wait $P 2>/dev/null; P=; }

# Processor time of the server and of the children it has waited for, in hundredths of a second, and what has come to it since then in seconds.
processor() { awk '{sub(/.*\) /, ""); print $12 + $13 + $14 + $15}' /proc/$P/stat; }
since() { local used=$(($(processor) - $1)); printf '%d.%02d' $((used / 100)) $((used % 100)); }
memory() { awk -v what="$1" '$1 == what ":" {printf "%d", $2 / 1024}' /proc/$P/status; }
contents() {
  find "$D/data" -mindepth 1 -printf '%y %b\n' 2>/dev/null |
    awk '{n[$1]++; blocks += $2} END {printf "%d files and %d folders with %.0f MB", n["f"], n["d"], blocks / 2048}'
}

client() { timeout -k 5 "$LIMIT" taskset -c "$LOAD_CORES" "$PYTHON" "$here/bench/partitions.py" "$@" 2>> "$D/client"; }
say() { echo "$1 $server | $2"; }
# failed STEP CODE : the line of a step without a result. What the server and the client said last goes to the standard error.
failed() {
  local why="the client ended with an error"
  case $2 in 124 | 137) why="longer than $LIMIT s" ;; esac
  kill -0 $P 2>/dev/null || why="the server has ended"
  say "$1" "not finished, $why"; tail -qn 3 "$D/log" "$D/client" >&2 2> /dev/null
}

# All steps with one server. A step that fails is the last one.
steps() {
  local said found= earlier=- before end asker
  start || { failed start $?; return; }
  said=$(client create "$COUNT") || { failed create $?; return; }
  say create "$said"

  # A server may still be at work after it has answered, so this counts until nothing changes any more.
  end=$((SECONDS + LIMIT))
  until [ "$found" = "$earlier" ]; do
    [ $SECONDS -lt $end ] || { failed memory 124; return; }
    earlier=$found; sleep 1; found=$(contents)
  done
  kill -0 $P 2>/dev/null || { failed memory 1; return; }
  say memory "$(memory VmRSS) MB, $found on the disk"

  sync -f "$DATA"; before=$(processor); sleep 10
  kill -0 $P 2>/dev/null || { failed idle 1; return; }
  say idle "$(since "$before") s of processor time in 10 s"

  before=$(processor); said=$(client spread "$COUNT") || { failed spread $?; return; }
  say spread "$said, $(since "$before") s of processor time, most memory $(memory VmHWM) MB"

  sync -f "$DATA"; said=$(client load "$COUNT") || { failed load $?; return; }
  say load "$said"

  # The client is loaded and waits at the pipe before the server is killed, so its own start does not count.
  mkfifo "$D/begin"; client restart "$COUNT" "$D/begin" > "$D/said" & asker=$!
  exec 4> "$D/begin"; stop; start && echo "$begin" >&4; exec 4>&-
  wait $asker || { failed restart $?; return; }
  say restart "$(cat "$D/said")"
}

echo "$COUNT partitions, ${versions}client librdkafka $library, open files $(ulimit -n), memory maps $(cat /proc/sys/vm/max_map_count)"
for server in "$@"; do
  rm -rf "$D"; mkdir -p "$D/data" "$D/logs"; steps; stop
done
rm -rf "$D"
