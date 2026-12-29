#!/bin/bash
# Runs a test of the server with Apache Kafka's own tools, in a namespace of its own so that nothing else on the machine is touched.
#
#   sudo KAFKA=/path/to/kafka SERVER=target/release/velocior DATA=/path/to/scratch unshare -n -m bench/lab.sh start|speed|kill|full|groups|grow|labels|move
#
# SERVER=kafka runs the same test with Kafka itself and the settings it comes with.
# BROKER_CORES and CLIENT_CORES keep the server and the load apart. OPTIONS go to the server. DATA/run is deleted at the start.
set -u
here=$(cd "$(dirname "$0")" && pwd); S=127.0.0.1:9092; D=$DATA/run
ip link set lo up; rm -rf "$D"; mkdir -p "$D/logs" "$D/data"; export LOG_DIR=$D/logs
# Runs in the background, so `exec` makes $! the server itself and not a shell around it.
broker() { exec taskset -c "${BROKER_CORES:-0-3}" "$@"; }
tool() { local t=$1; shift; timeout "${T:-25}" taskset -c "${CLIENT_CORES:-4-7}" "$KAFKA/bin/$t.sh" "$@"; }
now() { date +%s%N; }
# Asks which requests the server knows, as every client does first.
answers() { (exec 3<>/dev/tcp/127.0.0.1/9092 && printf '\0\0\0\x0a\0\x12\0\0\0\0\0\1\xff\xff' >&3 && [ "$(timeout 5 head -c 4 <&3 | wc -c)" = 4 ]) 2>/dev/null; }
start() {
  local t0; answers && { echo "a server is running already"; exit 1; }
  t0=$(now)
  if [ "$SERVER" = kafka ]; then
    if [ ! -e "$D/properties" ]; then
      sed "s#^log.dirs=.*#log.dirs=$D/data#" "$KAFKA/config/server.properties" > "$D/properties"
      broker "$KAFKA/bin/kafka-storage.sh" format --standalone -t AAAAAAAAAAAAAAAAAAAAAQ -c "$D/properties" > "$D/server.log" 2>&1 & wait $!
    fi
    broker "$KAFKA/bin/kafka-server-start.sh" "$D/properties" >> "$D/server.log" 2>&1 & P=$!
  else
    broker "$SERVER" --data "$D/data" --listen $S ${OPTIONS:-} >> "$D/server.log" 2>&1 & P=$!
  fi
  until answers; do sleep 0.002; [ $(($(now) - t0)) -gt 30000000000 ] && { cat "$D/server.log"; exit 1; }; done
  echo "first answer after $((($(now) - t0) / 1000000)) ms, process $P"
}
# A tool that runs in the background: its own process is a child of the shell that `&` made.
end() { pkill -P "$1"; wait "$1" 2>/dev/null; }
memory() { awk '/VmRSS/{printf "%d MB", $2/1024}' /proc/$P/status; }
processor() { awk '{print ($14+$15)/100}' /proc/$P/stat; }
topic() { tool kafka-topics --bootstrap-server $S --create --topic "$1" --partitions "$2" > /dev/null 2>&1; }
# topic, records, records per second (-1: as fast as possible), linger, batch size
load() { tool kafka-producer-perf-test --topic "$1" --num-records "$2" --record-size 1024 --throughput "$3" --producer-props bootstrap.servers=$S acks=all enable.idempotence=false linger.ms="$4" batch.size="$5" 2>&1 | grep -E '99.9th|rror|xception' | tail -1; }

case $1 in
start)
  # From an empty folder to the first answer, then again with the folder that is there.
  start; sleep 2; echo "memory without work: $(memory)"; kill $P; wait $P 2>/dev/null; start ;;
speed)
  start; echo "idle: $(memory)"; topic t 8; c=$(processor)
  echo "as fast as possible: $(load t 1000000 -1 5 131072)"
  echo "processor seconds for 1 GB: $(echo "$(processor) - $c" | bc), memory: $(memory)"
  echo "20,000 a second: $(load t 100000 20000 0 16384)" ;;
kill)
  # Both kills must interrupt real traffic, even on a machine where starting a client takes seconds.
  first=150000; sent=400000
  start; trap 'kill "$P" 2>/dev/null' EXIT
  topic v 1 || exit 1
  load v "$first" -1 5 131072 | cut -c1-60
  latest() { tool kafka-get-offsets --bootstrap-server $S --topic v --time -1 | awk -F: '$1=="v" && $2==0 {print $3}'; }
  [ "$(latest)" = "$first" ] || { echo "incomplete initial load"; exit 1; }
  : > "$D/acked"
  T=120 tool kafka-verifiable-producer --bootstrap-server $S --topic v --max-messages "$sent" --acks -1 --throughput 40000 > "$D/acked" 2>"$D/producer.log" & W=$!
  trap 'kill "$P" 2>/dev/null; end "$W"' EXIT
  confirmations() { grep -c producer_send_success "$D/acked"; }
  for pass in 1 2; do
    target=$(( $(confirmations) + 50000 ))
    until [ "$(confirmations)" -ge "$target" ]; do
      kill -0 "$W" 2>/dev/null || { echo "producer stopped before kill $pass"; exit 1; }
      sleep 0.2
    done
    echo "kill $pass after $(confirmations) confirmations"
    kill -9 "$P" || exit 1; wait "$P" 2>/dev/null; start
  done
  after=$(confirmations)
  wait "$W"; status=$?; trap 'kill "$P" 2>/dev/null' EXIT
  [ "$status" -eq 0 ] && [ "$(confirmations)" -gt "$after" ] || { echo "producer did not finish after recovery"; exit 1; }
  # Read through the actual end, including any more records that survived without a confirmation.
  last=$(latest)
  [[ $last =~ ^[0-9]+$ ]] && (( last > first )) || { echo "missing end of partition v-0"; exit 1; }
  T=120 tool kafka-console-consumer --bootstrap-server $S --topic v --partition 0 --offset "$first" --max-messages "$((last-first))" --timeout-ms 10000 --formatter-property print.offset=true > "$D/read" 2>"$D/consumer.log" || exit 1
  python3 -I "$here/compare.py" "$D/acked" "$D/read" "$first" "$last" "$sent"; result=$?
  trap - EXIT ;;
full)
  # The disk runs full while records arrive, and gets space again five seconds later.
  mount --make-rprivate /; mount -t tmpfs -o size=400m none "$D/data"; start; topic t 1
  T=60 load t 600000 60000 5 131072 > "$D/load" & W=$!
  sleep 11; echo "disk: $(df -m "$D/data" | awk 'END{print $3 " of " $2}') MB used"
  kill -0 $P 2>/dev/null && echo "the server runs" || echo "the server has stopped"
  echo "records read while the disk is full: $(T=10 tool kafka-console-consumer --bootstrap-server $S --topic t --partition 0 --offset 0 --max-messages 1000 2>/dev/null | wc -l) of 1000"
  mount -o remount,size=4g "$D/data"; wait $W; echo "the producer after there is space again: $(cat "$D/load")"
  echo "records stored of 600000: $(tool kafka-get-offsets --bootstrap-server $S --topic t 2>/dev/null | cut -d: -f3)"; grep -m 3 -iE 'space|shutdown' "$D/server.log" ;;
groups)
  # How long a new group takes until its consumer may read. Then two members read while records arrive, and the server is killed in between.
  start; topic g 4; load g 100000 -1 5 131072 > /dev/null
  for i in 1 2 3; do echo "a new group waits $(tool kafka-consumer-perf-test --bootstrap-server $S --topic g --group new$i --num-records 1000 2>/dev/null | awk -F', ' 'END{print $7}') ms until it reads"; done
  (T=60 load g 600000 30000 5 131072 > "$D/load") & W=$!
  for i in 1 2; do (exec timeout 33 taskset -c "${CLIENT_CORES:-4-7}" "$KAFKA/bin/kafka-verifiable-consumer.sh" --bootstrap-server $S --topic g --group-id two > "$D/member$i" 2>/dev/null) & done
  sleep 11; kill -9 $P || exit 1; sleep 0.5; start; wait $W; sleep 5
  tool kafka-consumer-groups --bootstrap-server $S --describe --group two 2>/dev/null | awk '$2 == "g" {n++; lag += $6} END {print "partitions with an offset: " n ", records the group is behind: " lag}'
  # The producer sends what was on its way at the kill again, so the topic can hold more than it was asked to write.
  stored=$(tool kafka-get-offsets --bootstrap-server $S --topic g 2>/dev/null | awk -F: '{n += $3} END {print n}')
  python3 -I "$here/members.py" "$stored" "$D/member1" "$D/member2"; result=$? ;;
grow)
  # A group that wants new records only, and a topic that gets more partitions. What arrives there before the consumer looks again must not be skipped.
  start; topic m 1
  T=30 tool kafka-console-consumer --bootstrap-server $S --topic m --group late --max-messages 41 --command-property metadata.max.age.ms=10000 > "$D/read" 2>/dev/null & W=$!
  sleep 8; echo first | tool kafka-console-producer --bootstrap-server $S --topic m 2>/dev/null
  tool kafka-topics --bootstrap-server $S --alter --topic m --partitions 4 2>/dev/null
  for i in $(seq 40); do echo "key$i:value$i"; done | tool kafka-console-producer --bootstrap-server $S --topic m --reader-property parse.key=true --reader-property key.separator=: 2>/dev/null
  wait $W; n=$(grep -c -E '^(first|value)' "$D/read"); echo "records read: $n of 41"; [ "$n" = 41 ]; result=$? ;;
move)
  # A Kafka at work is copied into this server by the tool that comes with Kafka (bench/move.properties), and new records back (bench/return.properties). Both are read from the beginning and compared.
  T=60; O=127.0.0.1:19092; M=$D/old; mkdir -p "$M"
  sed "s#^log.dirs=.*#log.dirs=$M/data#; s/9092/19092/g; s/9093/19093/g" "$KAFKA/config/server.properties" > "$M/properties"
  "$KAFKA/bin/kafka-storage.sh" format --standalone -t AAAAAAAAAAAAAAAAAAAAAQ -c "$M/properties" > "$M/log" 2>&1
  "$KAFKA/bin/kafka-server-start.sh" "$M/properties" >> "$M/log" 2>&1 & K=$!; until (exec 3<>/dev/tcp/127.0.0.1/19092) 2>/dev/null; do sleep .1; done; start
  at() { local t=$1; shift; tool "$t" --bootstrap-server "$@"; }
  at kafka-topics $O --create --topic orders --partitions 6 --config retention.ms=864000000 > /dev/null; at kafka-topics $O --create --topic customers --partitions 3 --config cleanup.policy=compact > /dev/null
  seq 20000 | awk '{print "source:shop\tk" $1 % 500 "\torder " $1}' > "$M/orders"; seq 3000 | awk '{print "source:shop\tc" $1 % 100 "\tcustomer " $1}' > "$M/customers"
  for t in orders customers; do at kafka-console-producer $O --topic $t --compression-codec lz4 --property parse.key=true --property parse.headers=true < "$M/$t" > /dev/null 2>&1 & W[${#t}]=$!; done; wait "${W[@]}"
  at kafka-console-consumer $O --topic orders --group billing --from-beginning --max-messages 12000 > /dev/null 2>&1 & B=$!; wait $B; before=$(at kafka-topics $O --list)
  sed "s/kafka-1:9092/$O/; s/velocior:9092/$S/" "$here/move.properties" > "$M/move"; T=300 tool connect-mirror-maker "$M/move" --clusters velocior > "$M/copy" 2>&1 & C=$!
  ends() { at kafka-get-offsets "$1" --topic 'orders|customers' 2>/dev/null | sort; }; want=$(ends $O); until [ "$(ends $S)" = "$want" ]; do sleep 1; [ $SECONDS -gt 240 ] && { echo "not copied"; break; }; done
  all() { at kafka-console-consumer "$1" --include 'orders|customers' --from-beginning --max-messages "$3" --timeout-ms 20000 --formatter-property print.{key,partition,offset,timestamp,headers}=true 2>/dev/null | sort > "$2"; }
  compare() { local a b; all $O "$M/a" "$1" & a=$!; all $S "$M/b" "$1" & b=$!; wait $a $b; echo "records in Kafka: $(wc -l < "$M/a"), here: $(wc -l < "$M/b"), $(cmp -s "$M/a" "$M/b" && echo "all the same, with offset, time, key and header" || echo DIFFERENT)"; }
  compare 23000
  set_() { at kafka-topics "$1" --describe --topic 'orders|customers' | grep -oE 'Topic: \S+|PartitionCount: [0-9]+|(retention.ms|cleanup.policy)=\w+' | xargs; }; echo "settings: $([ "$(set_ $O)" = "$(set_ $S)" ] && echo the same || echo DIFFERENT)"
  echo "new topics in the old Kafka: $(comm -13 <(echo "$before") <(at kafka-topics $O --list) | xargs | sed 's/^$/none/')"
  grep -c "Could not alter" "$M/copy" | sed 's/^/settings refused later: /'
  # A group that was read with the old address goes on here. The tool rounds its position down, so it can start a little earlier and never later.
  group() { at kafka-consumer-groups "$1" --describe --group billing 2>/dev/null | awk '$2 == "orders" {n += $4} END {print n + 0}'; }
  until [ "$(group $S)" -ge 1 ] || [ $SECONDS -gt 250 ]; do sleep 1; done; sleep 12; echo "group billing: $(group $O) records read in Kafka, goes on here after $(group $S)"
  # The way back. The producers stand still while the copy changes its direction.
  stop=$(now); end $C; sed "s/kafka-1:9092/$O/; s/velocior:9092/$S/" "$here/return.properties" > "$M/back"; T=300 tool connect-mirror-maker "$M/back" --clusters kafka > "$M/copy2" 2>&1 & C=$!
  until grep -q "previously uncommitted partitions" "$M/copy2" || [ $SECONDS -gt 240 ]; do sleep .2; done; sleep 3; echo "producers stood still for $((($(now) - stop) / 1000000000)) s"
  seq 20001 21000 | awk '{print "source:shop\tk" $1 % 500 "\torder " $1}' | at kafka-console-producer $S --topic orders --property parse.key=true --property parse.headers=true > /dev/null 2>&1; want=$(ends $S)
  until [ "$(ends $O)" = "$want" ]; do sleep 1; [ $SECONDS -gt 290 ] && { echo "not copied back"; break; }; done; compare 24000
  at kafka-console-consumer $S --topic orders --group billing --timeout-ms 8000 > /dev/null 2>&1 & B=$!; wait $B
  until [ "$(group $O)" -gt 12000 ] || [ $SECONDS -gt 270 ]; do sleep 1; done; sleep 12; echo "group billing: $(group $S) records read here, goes on in Kafka after $(group $O)"; end $C; kill $K ;;
labels)
  # A label of your own on a topic. It is still there after the server was killed.
  start; topic l 1; tool kafka-configs --bootstrap-server $S --topic l --alter --add-config label.owner=billing 2>&1 | grep -E '^(Completed|Caused)'
  kill -9 $P; sleep 0.3; start; tool kafka-configs --bootstrap-server $S --topic l --describe 2>/dev/null | grep -o 'label.owner=billing sensitive'; result=$? ;;
esac
kill $P; wait 2>/dev/null; exit ${result:-0}
