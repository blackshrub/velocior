#!/bin/bash
# Runs a test of the server with Apache Kafka's own tools, in a network namespace of its own so that nothing else on the machine is touched.
#
#   sudo KAFKA=/path/to/kafka SERVER=target/release/stream-engine DATA=/path/to/scratch unshare -n bench/lab.sh speed|kill
#
# BROKER_CORES and CLIENT_CORES keep the server and the load apart. OPTIONS go to the server. DATA/run is deleted at the start.
set -u
here=$(cd "$(dirname "$0")" && pwd); S=127.0.0.1:9092; D=$DATA/run
ip link set lo up; rm -rf "$D"; mkdir -p "$D/logs"; export LOG_DIR=$D/logs
# Runs in the background, so `exec` makes $! the server itself and not a shell around it.
broker() { exec taskset -c "${BROKER_CORES:-0-3}" "$@"; }
tool() { local t=$1; shift; timeout "${T:-25}" taskset -c "${CLIENT_CORES:-4-7}" "$KAFKA/bin/$t.sh" "$@"; }
now() { date +%s%N; }
start() {
  local t0; (exec 3<>/dev/tcp/127.0.0.1/9092) 2>/dev/null && { echo "a server is running already"; exit 1; }
  t0=$(now); broker "$SERVER" --data "$D/data" --listen $S ${OPTIONS:-} > "$D/server.log" 2>&1 & P=$!
  until (exec 3<>/dev/tcp/127.0.0.1/9092) 2>/dev/null; do sleep 0.002; [ $(($(now) - t0)) -gt 10000000000 ] && { cat "$D/server.log"; exit 1; }; done
  echo "start: $((($(now) - t0) / 1000000)) ms, process $P"
}
memory() { awk '/VmRSS/{printf "%d MB", $2/1024}' /proc/$P/status; }
processor() { awk '{print ($14+$15)/100}' /proc/$P/stat; }
topic() { tool kafka-topics --bootstrap-server $S --create --topic "$1" --partitions "$2" > /dev/null 2>&1; }
# topic, records, records per second (-1: as fast as possible), linger, batch size
load() { tool kafka-producer-perf-test --topic "$1" --num-records "$2" --record-size 1024 --throughput "$3" --producer-props bootstrap.servers=$S acks=all enable.idempotence=false linger.ms="$4" batch.size="$5" 2>&1 | grep -E '99.9th|rror|xception' | tail -1; }

case $1 in
speed)
  start; echo "idle: $(memory)"; topic t 8; c=$(processor)
  echo "as fast as possible: $(load t 1000000 -1 5 131072)"
  echo "processor seconds for 1 GB: $(echo "$(processor) - $c" | bc), memory: $(memory)"
  echo "20,000 a second: $(load t 100000 20000 0 16384)" ;;
kill)
  # Kills the server twice while records arrive, then compares every record the producer got a confirmation for.
  start; topic v 1; load v 150000 -1 5 131072 | cut -c1-60
  T=40 tool kafka-verifiable-producer --bootstrap-server $S --topic v --max-messages 400000 --acks -1 --throughput 40000 > "$D/acked" 2>/dev/null & W=$!
  sleep 6; kill -9 $P || exit 1; sleep 0.3; start; sleep 7; kill -9 $P || exit 1; sleep 0.2; start; wait $W
  # Up to the last confirmed record. Some before it can be stored without a confirmation, if it was on its way at a kill, so counting is not enough.
  n=$(grep producer_send_success "$D/acked" | grep -o '"offset":[0-9]*' | cut -d: -f2 | sort -n | tail -1); n=$((n - 149999))
  T=40 tool kafka-console-consumer --bootstrap-server $S --topic v --partition 0 --offset 150000 --max-messages "$n" --timeout-ms 5000 --formatter-property print.offset=true > "$D/read" 2>/dev/null
  python3 -I "$here/compare.py" "$D/acked" "$D/read"; result=$? ;;
esac
kill $P; wait 2>/dev/null; exit ${result:-0}
