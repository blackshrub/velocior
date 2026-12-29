#!/bin/bash
# The same load against velocior and the servers it takes the place of, one after the other on the same machine.
#
#   sudo DATA=/path/to/scratch KAFKA=/opt/kafka CONFLUENT=/opt/confluent NATS=/opt/nats/nats-server REDPANDA=/opt/redpanda \
#        IGGY=/opt/iggy/iggy-server PULSAR=/opt/pulsar AUTOMQ=/opt/automq bench/compare.sh full 3 velocior kafka confluent nats
#
# First the test, then how many rounds, then the servers. The order of the servers changes from round to round.
#
# Tests    full    SECONDS_EACH (25) as fast as the server answers: 16 producers, 8 partitions, BATCH (128) records of 1 KB in a batch, 5 batches
#                  on the way for each. Everything counts from the first moment on. Before that the server had 2.5 seconds of the same load
#                  and then time until the disk had nothing left to do
#          rate    the same batches, but RATE (300000) records a second. Latency counts from when a batch was due, so a server cannot hide a stop
#          tail    the same, with CONSUMERS (2) that read everything as soon as it is there
#          lag     the same, but the consumers begin BEHIND (8) seconds late, with the first record: how long until they have read everything
#          small   20,000 records a second, 16 in a batch, 4 producers
#          burst   BURST (1.5) seconds as fast as the server answers, five times, each on a disk with nothing left to do
#          start   from an empty folder to the first answer, again with the folder that is there, and the memory in between
#          crash   killed (kill -9) after SECONDS_EACH of the load of `rate`, then from the start to the first answer
#
# A disk that is shared with others, or that has a cache of its own, is at a different speed each time. `bench/disk.sh` makes one of an even speed.
#
# Servers  velocior, kafka, confluent, redpanda, nats, nats-fast (its fast batches: one answer for 128 messages), iggy, automq,
#          pulsar (broker, storage and metadata in one process)
#          Without a word behind the name, what was confirmed can still be lost in a power cut. It survives when the process is killed, except with
#          redpanda: its write caching confirms what only the process itself has, for up to 100 ms. And except with
#          iggy: with the durability it comes with (`replicated`), the end of what was confirmed can be missing after that. ":disk" is `persisted`.
#          With ":disk" behind the name a record is on the disk before it is confirmed.
#          pulsar confirms a batch when its storage has given it to the system. The settings that it brings for one process leave out the flush
#          of the journal, which a cluster does before it answers. ":disk" switches it on again (`journalSyncData`).
#          The consumers of iggy ask again 1 ms after an answer without records. They do not use its other poll, which waits in the server.
#          automq is the open source edition. It confirms a record when its object store has confirmed the object with this record. The store is
#          SeaweedFS, which confirms before the object is on the disk. ":disk" is its option `fsync`: then the object and its entry are there.
#          AutoMQ cannot run without a store. So both run on SERVER_CORES and share MEMORY, and processor and memory are those of both together.
#          It answers each time a part of its log has gone up to the store. `small` has only 20 batches on the way, so it cannot keep up there: the
#          latency grows until the end, and the test takes many times SECONDS_EACH.
#
# Every server runs with the settings it comes with. What had to be added is in `start` below. VELOCIOR and LOAD name the two programs of this
# repository (default target/release), SERVER_CORES (0-7) and LOAD_CORES (8-15) keep server and load apart. DATA/run is deleted at the start.
#
# How much of what was written may wait for the disk depends on the memory that is free, and that is another one each time. With MEMORY=8G every
# server has exactly so much for itself and for its files (this needs systemd).
set -u
export LC_ALL=C
[ "${INSIDE:-}" ] || exec env INSIDE=1 unshare -n bash "$0" "$@"
here=$(cd "$(dirname "$0")/.." && pwd); D=$DATA/run; P=
VELOCIOR=${VELOCIOR:-$here/target/release/velocior}; LOAD=${LOAD:-$here/target/release/load}
SERVER_CORES=${SERVER_CORES:-0-7}; LOAD_CORES=${LOAD_CORES:-8-15}; SECONDS_EACH=${SECONDS_EACH:-25}
full="--producers 16 --batch ${BATCH:-128}"
disk=$(basename "$(findmnt -no SOURCE -T "$DATA")")
ip link set lo up
trap '[ "$P" ] && kill -9 $P $(store) 2>/dev/null; for s in "${kept[@]}"; do echo 0 > "$s"; done' EXIT

# A processor without work sleeps, and from its deepest sleep it needs up to 0.2 ms to wake up and runs slowly after that. With the load this time would
# count as latency of the server, and the more the less a server has to do: one that keeps the machine busy also keeps the load awake. So the
# processors of the load stay awake with every server. Those of the server sleep as they always do.
kept=()
for c in $(taskset -c "$LOAD_CORES" python3 -I -c 'import os; print(*os.sched_getaffinity(0))'); do
  for s in /sys/devices/system/cpu/cpu"$c"/cpuidle/state*; do
    [ -w "$s/disable" ] && [ "$(cat "$s/latency")" -gt 1 ] && [ "$(cat "$s/disable")" = 0 ] && echo 1 > "$s/disable" && kept+=("$s/disable")
  done
done

# Waits until the disk has nothing left to do from what ran before: written, freed, nothing on the way.
settle() {
  sync -f "$DATA"
  python3 -I - "$disk" <<'E'
import sys, time
def disk():
    for line in open('/proc/diskstats'):
        f = line.split()
        if f[2] == sys.argv[1]: return [int(x) for x in f[3:]]
# A folder in memory has no drive to wait for.
begin, calm = time.time(), 0 if disk() else 6
while calm < 6 and time.time() - begin < 90:
    a = disk(); time.sleep(.5); b = disk()
    calm = calm + 1 if b[11] == a[11] and b[6] - a[6] < 20000 and b[8] < 3 else 0
E
}

# Kafka, and everything made from it. It does not run as root, so that a full disk or a wrong path harms nobody.
kafka() {
  local home=$1 bin; bin=$(ls "$home"/bin/kafka-server-start* | head -1); bin=${bin%/*}
  if [ ! -e "$D/properties" ]; then
    printf '%s\n' process.roles=broker,controller node.id=1 controller.quorum.voters=1@127.0.0.1:9093 log.dirs="$D/data" \
      listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093 advertised.listeners=PLAINTEXT://127.0.0.1:9092 \
      controller.listener.names=CONTROLLER offsets.topic.replication.factor=1 transaction.state.log.replication.factor=1 \
      transaction.state.log.min.isr=1 confluent.support.metrics.enable=false > "$D/properties"
    [ "$promise" = disk ] && echo log.flush.interval.messages=1 >> "$D/properties"
    chown -R 65534:65534 "$D"
    as "$(ls "$bin"/kafka-storage* | head -1)" format -t AAAAAAAAAAAAAAAAAAAAAQ -c "$D/properties" >> "$D/log" 2>&1
  fi
  run as "$(ls "$bin"/kafka-server-start* | head -1)" "$D/properties"
}
as() { setpriv --reuid=65534 --regid=65534 --clear-groups env HOME=/tmp LOG_DIR="$D/logs" "$@"; }

# AutoMQ, and the object store it keeps everything in. AUTOMQ holds both: `server` is the release of AutoMQ, `store/weed` the program of SeaweedFS.
automq() {
  local bin=$AUTOMQ/server/bin bucket='0@s3://ko3?region=us-east-1&endpoint=http://127.0.0.1:8333&pathStyle=true' heap=()
  if [ ! -e "$D/properties" ]; then
    # The settings of the release. What comes later in the file counts.
    { cat "$AUTOMQ/server/config/kraft/server.properties"
      printf '%s\n' controller.quorum.voters=1@127.0.0.1:9093 log.dirs="$D/kraft" listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093 \
        advertised.listeners=PLAINTEXT://127.0.0.1:9092 s3.data.buckets="$bucket" s3.ops.buckets="$bucket" s3.wal.path="$bucket"; } > "$D/properties"
    chown -R 65534:65534 "$D"
    as "$bin/kafka-storage.sh" format -t AAAAAAAAAAAAAAAAAAAAAQ -c "$D/properties" >> "$D/log" 2>&1
  fi
  # Its heap is three quarters of the machine as it comes, up to 32 GB. That does not fit into MEMORY, so there it is half of MEMORY.
  case ${MEMORY:-} in *G) heap=("KAFKA_HEAP_OPTS=-Xmx$((${MEMORY%G} * 512))m -Xms$((${MEMORY%G} * 512))m -XX:MetaspaceSize=96m") ;; esac
  # The store has no users, so it takes every key. AutoMQ wants to have one.
  run as env KAFKA_S3_ACCESS_KEY=any KAFKA_S3_SECRET_KEY=any "${heap[@]}" bash -c '
    "$1/store/weed" server -dir="$2/data" -ip=127.0.0.1 -s3 & echo $! > "$2/store"
    until curl -s -o /dev/null -w "%{http_code}" -X PUT http://127.0.0.1:8333/ko3 | grep -qE "200|409"; do sleep 0.01; done
    [ "$3" = disk ] && echo "fs.configure -locationPrefix=/buckets/ -fsync -apply" | "$1/store/weed" shell -master=127.0.0.1:9333
    exec "$1/server/bin/kafka-server-start.sh" "$2/properties"' automq "$AUTOMQ" "$D" "$promise"
}
# The number of the store that runs beside AutoMQ. With every other server there is none.
store() { cat "$D/store" 2>/dev/null; }

# Redpanda, on all the cores of the server and with 1 GB for each, half of what it asks for in production. IO_PROPERTIES is what its own tool
# `iotune` says about the disk.
redpanda() {
  local home=$REDPANDA; [ -e "$home/libexec" ] || home=$home/opt/redpanda
  if [ ! -e "$D/redpanda.yaml" ]; then
    printf '%s\n' redpanda: "  data_directory: $D/data" "  node_id: 0" "  seed_servers: []" "  empty_seed_starts_cluster: true" \
      "  rpc_server: {address: 127.0.0.1, port: 33145}" "  advertised_rpc_api: {address: 127.0.0.1, port: 33145}" \
      "  kafka_api: [{address: 127.0.0.1, port: 9092}]" "  advertised_kafka_api: [{address: 127.0.0.1, port: 9092}]" \
      "  admin: [{address: 127.0.0.1, port: 9644}]" > "$D/redpanda.yaml"
    [ "$promise" = disk ] || echo 'write_caching_default: "true"' > "$D/.bootstrap.yaml"
    chown -R 65534:65534 "$D"
  fi
  local cores; cores=$(taskset -c "$SERVER_CORES" nproc)
  # It takes its memory at the start, all of it, and refuses to work with less than 1 GB for a core. Its program itself comes on top of that, so its
  # limit is 1 GB above MEMORY.
  local own=("${own[@]}")
  case ${MEMORY:-} in *G) own=("${own[@]/#MemoryMax=*/MemoryMax=$((${MEMORY%G} + 1))G}") ;; esac
  run as env LD_LIBRARY_PATH="$home/lib" "$home/lib/ld.so" "$home/libexec/redpanda" --redpanda-cfg "$D/redpanda.yaml" --smp "$cores" \
    --cpuset "$SERVER_CORES" --memory "${cores}G" --reserve-memory 0M ${IO_PROPERTIES:+--io-properties-file "$IO_PROPERTIES"}
}

# Pulsar in one process. PULSAR is its folder, or one that has the unpacked image of it in `image` and a Java for it in `java`.
pulsar() {
  local home=$PULSAR java=${JAVA_HOME:-}; [ -e "$home/bin/pulsar" ] || { java=$home/java; home=$home/image/pulsar; }
  if [ ! -e "$D/standalone.conf" ]; then
    # Changed in place, because its storage takes the first of two lines with the same name.
    # As it comes, a topic without a subscription is deleted after a minute or two without work, with everything that was confirmed. The others keep
    # it, and so does Pulsar with a retention that has no end.
    sed 's/^\(defaultRetentionTimeInMinutes\|defaultRetentionSizeInMB\)=.*/\1=-1/' "$home/conf/standalone.conf" > "$D/standalone.conf"
    # The flush before the answer: a cluster has it, this file for one process switches it off.
    [ "$promise" = disk ] && sed -i 's/^journalSyncData=.*/journalSyncData=true/' "$D/standalone.conf"
    chown -R 65534:65534 "$D"
  fi
  # It takes 2 GB of heap and 4 GB beside it, whatever limit there is. With MEMORY it gets the same shares of 8 GB: a quarter and a half.
  local heap=2048; case ${MEMORY:-} in *G) heap=$((${MEMORY%G} * 256)) ;; esac
  # -nfw: without the part that runs functions, which nobody uses here.
  run as env ${java:+JAVA_HOME="$java"} PULSAR_LOG_DIR="$D/logs" PULSAR_MEM="-Xms${heap}m -Xmx${heap}m -XX:MaxDirectMemorySize=$((heap * 2))m" \
    "$home/bin/pulsar" standalone -c "$D/standalone.conf" --metadata-dir "$D/data/metadata" --bookkeeper-dir "$D/data/bookkeeper" -nfw
}

# Starts a program on the cores of the server and remembers its number. What comes before the program itself does not count for the test `start`.
own=(); [ "${MEMORY:-}${WRITES:-}" ] && own=(systemd-run --quiet --scope --collect --slice-inherit ${MEMORY:+-p MemoryMax="$MEMORY"} ${WRITES:+-p IOWriteBandwidthMax="$WRITES"})
run() {
  local note=(bash -c 'echo "${EPOCHREALTIME/./}" > "$0"; exec "$@"' "$D/begin")
  if [ "$1" = as ]; then
    shift
    "${own[@]}" "${note[@]}" taskset -c "$SERVER_CORES" setpriv --reuid=65534 --regid=65534 --clear-groups env HOME=/tmp LOG_DIR="$D/logs" "$@" >> "$D/log" 2>&1 &
  else
    "${own[@]}" "${note[@]}" taskset -c "$SERVER_CORES" "$@" >> "$D/log" 2>&1 &
  fi
  P=$!
}

# start SERVER : until it answers. What a server needs beyond its own settings is here.
start() {
  mkdir -p "$D/data" "$D/logs"; rm -f "$D/begin" "$D/asks"
  case $1 in nats*) port=4222; speaks=$1 ;; iggy) port=8090; speaks=iggy ;; pulsar) port=6650; speaks=pulsar ;; *) port=9092; speaks=kafka ;; esac
  # It asks before there is a server, so that no time is lost.
  first_answer > "$D/first" & local asker=$!
  until [ -e "$D/asks" ]; do sleep 0.01; done
  case $1 in
  velocior) run "$VELOCIOR" --data "$D/data" --listen 127.0.0.1:9092 --confirm $([ "$promise" = disk ] && echo disk || echo system) ;;
  kafka) kafka "$KAFKA" ;;
  confluent) kafka "$CONFLUENT" ;;
  redpanda) redpanda ;;
  pulsar) pulsar ;;
  automq) automq ;;
  nats | nats-fast)
    { echo "listen: 127.0.0.1:4222"; echo "jetstream { store_dir: \"$D/data\", max_file_store: 1TB"
      [ "$promise" = disk ] && echo "sync_interval: always"; echo "}"; } > "$D/nats.conf"
    run "$NATS" -c "$D/nats.conf" ;;
  iggy)
    [ "$promise" = disk ] && speaks=iggy-disk
    # One shard for each core. Its memory pool is 4 GB as it comes, and half of MEMORY, which is the same with 8G.
    local cores pool=(); cores=$(taskset -c "$SERVER_CORES" nproc)
    case ${MEMORY:-} in *G) pool=("IGGY_MEMORY_POOL_SIZE=$((${MEMORY%G} * 512)) MiB") ;; esac
    chown -R 65534:65534 "$D"
    run as env IGGY_PATH="$D/data" IGGY_ROOT_USERNAME=iggy IGGY_ROOT_PASSWORD=iggy IGGY_HTTP_ENABLED=false IGGY_QUIC_ENABLED=false \
      IGGY_WEBSOCKET_ENABLED=false IGGY_SHARDING_CPU_ALLOCATION="$cores" "${pool[@]}" "$IGGY" ;;
  *) echo "unknown server: $1" >&2; exit 2 ;;
  esac
  while kill -0 $asker 2>/dev/null; do
    sleep 0.002; kill -0 $P 2>/dev/null || { kill $asker; tail -5 "$D/log" >&2; exit 1; }
  done
  [ -s "$D/first" ] || { tail -5 "$D/log" >&2; exit 1; }
  waited=$(echo "scale=1; ($(cat "$D/first") - $(cat "$D/begin")) / 1000" | bc | sed 's/^\./0./')
}
# Says when the first answer came, in microseconds, or nothing after a minute. The question is which requests the server knows, as every client asks it
# first. NATS says hello by itself, and Iggy gets a ping: 256 bytes, nearly all of them 0. Its answer is as long, of kind 8 and without an error. Pulsar
# is greeted and asked who has a topic: its port is open seconds before the namespace of the topics is there, and until then it names no server.
first_answer() {
  taskset -c "$LOAD_CORES" python3 -I - $port "$D/asks" <<'E'
import socket, struct, sys, time
port = int(sys.argv[1])
def answers(s):
    def read(n):
        b = b''
        while len(b) < n:
            more = s.recv(n - len(b))
            if not more: raise OSError('it hung up')
            b += more
        return b
    if port == 4222: return b'INFO' in read(4)
    if port == 8090:
        s.sendall(b''.join(bytes(n) + bytes([b]) for n, b in ((49, 1), (10, 5), (67, 1), (39, 1), (7, 2), (19, 1))) + bytes(59))
        b = read(256)
        return b[60] == 8 and not any(b[216:220])
    if port == 6650:
        topic = b'persistent://public/default/x'
        s.sendall(b'\0\0\0\x0d\0\0\0\x09\x08\x02\x12\x05\x0a\x01x\x20\x15\0\0\0\x2a\0\0\0\x26\x08\x17\xba\x01\x21\x0a\x1d' + topic + b'\x10\x01')
        return b'pulsar:' in b''.join(read(struct.unpack('>I', read(4))[0]) for _ in range(2))
    s.sendall(b'\0\0\0\x0a\0\x12\0\0\0\0\0\1\xff\xff')
    return read(4) != b''
end = time.time() + 60
open(sys.argv[2], 'w').close()
while time.time() < end:
    try:
        with socket.create_connection(('127.0.0.1', port), 5) as s:
            if answers(s):
                print(time.time_ns() // 1000)
                break
    except OSError: pass
    time.sleep(0.0002)
E
}
# The store ends after its server, which still writes into it at the end.
stop() {
  local store; store=$(store)
  kill "${1:--9}" $P 2>/dev/null; wait $P 2>/dev/null; P=
  [ "$store" ] && { kill "${1:--9}" "$store" 2>/dev/null; while kill -0 "$store" 2>/dev/null; do sleep 0.01; done; }
}

plain_load() { taskset -c "$LOAD_CORES" "$LOAD" --server 127.0.0.1:$port --speaks $speaks "$@"; }
# For a moment after AutoMQ has confirmed a new topic it refuses what is sent there, and the load program does not send it again. So there every load
# gets its topic before it begins: 160 records, until none of them is refused.
load() {
  local topic=() attempt
  if [ "$server" = automq ]; then
    topic=(--topic "load-$(date +%s%N)")
    for attempt in $(seq 100); do
      plain_load "${topic[@]}" --producers 16 --batch 1 --warm 0 --seconds 0.1 --rate 1600 > /dev/null 2>&1 && break
      [ "$attempt" -lt 100 ] || { echo "could not prepare the AutoMQ topic" >&2; return 1; }
      sleep 0.1
    done
  fi
  plain_load "${topic[@]}" "$@"
}
processor() { awk '{used += $14 + $15} END {print used / 100}' $(each stat); }
# Without what the system can take back at any moment (`LazyFree`), and without what it keeps of the data files. For those who read and write them with
# calls it does not count that as their memory anyway, only for those who map them.
memory() {
  awk -v what="$1" -v data="$D/" 'FILENAME !~ /smaps$/ {if ($1 == what ":") all += $2; if ($1 == "LazyFree:") all -= $2; next}
    /^[0-9a-f]+-[0-9a-f]+ / {mapped = index($0, data)} $1 == "Rss:" && mapped {all -= $2}
    END {printf "%d", all / 1024}' $(each status) $(each smaps_rollup) $(each smaps)
}
lent() { awk '$1 == "LazyFree:" {all += $2} END {if (all > 1024) printf " and %d MB on loan", all / 1024}' $(each smaps_rollup); }
each() { printf "/proc/%s/$1 " $P $(store); }

one() {
  local server=${1%%:*}; promise=memory; [ "${1#*:}" = disk ] && promise=disk
  rm -rf "$D"; settle; start "$server"
  # The load can print its figures before it reports a refused batch or a failed consumer.
  failed() { echo "$test $server: load failed" >&2; exit 1; }
  local before said; before=$(processor)
  case $test in
  full)
    load $full --warm 0.5 --seconds 2 > /dev/null || failed; settle
    said=$(load $full --warm 0 --seconds "$SECONDS_EACH") || failed ;;
  rate) said=$(load $full --warm 1 --seconds "$SECONDS_EACH" --rate "${RATE:-300000}") || failed ;;
  tail | lag)
    said=$(load $full --warm 1 --seconds "$SECONDS_EACH" --rate "${RATE:-300000}" --consumers "${CONSUMERS:-2}" \
      --behind $([ $test = lag ] && echo "${BEHIND:-8}" || echo 0)) || failed ;;
  small) said=$(load --producers 4 --batch 16 --warm 1 --seconds "$SECONDS_EACH" --rate 20000) || failed ;;
  burst)
    load $full --warm 0.5 --seconds 2 > /dev/null || failed
    for _ in 1 2 3 4 5; do settle; said=${said:+$said$'\n'}$(load $full --warm 0 --seconds "${BURST:-1.5}") || failed; done ;;
  start)
    sleep 2; said="empty folder: first answer after $waited ms, memory without work $(memory VmRSS) MB"; stop -TERM; start "$server"
    said="$said, again after $waited ms" ;;
  crash)
    taskset -c "$LOAD_CORES" "$LOAD" --server 127.0.0.1:$port --speaks $speaks $full --warm 1 --seconds 600 --rate "${RATE:-300000}" > /dev/null 2>&1 & local writer=$!
    sleep "$SECONDS_EACH"; kill -0 $writer 2>/dev/null || { echo "the load stopped before the crash" >&2; exit 1; }
    said="$(du -sm "$D/data" | cut -f1) MB on the disk, killed"; stop; kill $writer 2>/dev/null; wait $writer 2>/dev/null; before=0; start "$server"
    said="$said, first answer after $waited ms" ;;
  esac
  local used; used=$(echo "$(processor) - $before" | bc)
  echo "$said" | sed "s/^produce: //; s/^/$test $1 | /; \$s/\$/ | processor $used s, most memory $(memory VmHWM) MB$(lent), load of the machine $(cut -d' ' -f1 /proc/loadavg)/"
  # What the server said last, if it has ended by itself.
  kill -0 $P 2>/dev/null || tail -n 5 "$D/log" >&2
  stop; rm -rf "$D"
}

test=$1 rounds=$2; shift 2; servers=("$@")
for round in $(seq "$rounds"); do
  for i in "${!servers[@]}"; do one "${servers[$(((i + round - 1) % ${#servers[@]}))]}"; done
done
