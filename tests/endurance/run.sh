#!/bin/bash
# Does velocior keep every record for hours while it is killed, stopped, out of disk space and cut off from its clients?
#
#   sudo PYTHON=/path/to/python VELOCIOR=target/release/velocior tests/endurance/run.sh HOURS
#
# HOURS can be a fraction, from 0.05 (3 minutes) on. PYTHON needs the package confluent-kafka. RATE is the number of records a second (2000), DISK the size of the
# disk in MB (1000), and SEED brings back the times of an earlier run: log.txt begins with it.
# One producer and two consumers (clients.py) work all the time. Every 30 to 90 seconds there is one disturbance, each kind in turn: the server is killed and
# started again, it is ended and started again, it is stopped for 5 seconds, its disk is full for 10 seconds, all its connections are cut. In the first half it is
# also killed and started again while its disk is full. In the second half no server is started again, so that memory which slowly grows shows.
# Everything runs in a network of its own, and the data lies on a memory disk that only this script sees. WORK keeps log.txt (each disturbance and each
# fault with its second of the run), samples.csv (a line every 10 seconds), server.log and clients.log. One line for each check, OK or WRONG. Ends with the number
# of wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
duration=$(awk -v hours="${1:?the number of hours, 0.05 is 3 minutes}" 'BEGIN { printf "%d", hours * 3600 + 0.5 }')
[ "$duration" -ge 180 ] || { echo 'At least 0.05 hours: a shorter run has nothing to compare.' >&2; exit 2; }
export VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") PYTHON=${PYTHON:-python3} WORK=${WORK:-${TMPDIR:-/tmp}/velocior-endurance} RATE=${RATE:-2000}
[ -x "$VELOCIOR" ] || exit 2
# Every server ends with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --mount --pid --fork --kill-child --mount-proc "$0" "$@"
trap 'exit 130' INT TERM
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/disk"
mount -t tmpfs -o size="${DISK:-1000}m" tmpfs "$WORK/disk" || exit 2

note() { printf '%6d  %s\n' "$1" "$2" >> "$WORK/log.txt"; }

# Starts the server and waits until it says that it is ready.
start() {
  local from=${EPOCHREALTIME/[.,]/}
  "$VELOCIOR" --listen 127.0.0.1:9092 --data "$WORK/disk/data" --confirm disk --metrics 127.0.0.1:9308 >> "$WORK/server.log" 2>&1 &
  server=$!; echo "$server" > "$WORK/server.pid"
  until curl -sf --noproxy '*' -m 2 -o /dev/null http://127.0.0.1:9308/ready; do
    kill -0 "$server" 2> /dev/null || { ended; return; }
    [ $((${EPOCHREALTIME/[.,]/} - from)) -lt 120000000 ] || { ready='not ready after 120 s'; note "$SECONDS" "WRONG: $ready"; timeouts=$((timeouts + 1)); return; }
    sleep 0.1
  done
  ready=$(awk -v time=$((${EPOCHREALTIME/[.,]/} - from)) 'BEGIN { printf "ready after %.1f s", time / 1000000 }')
}

# The server is gone although nobody ended it.
ended() {
  wait "$server" 2> /dev/null; note "$SECONDS" "WRONG: the server ended by itself with code $?"
  by_itself=$((by_itself + 1))
  [ "$by_itself" -lt 20 ] || { echo "WRONG  the server ended by itself 20 times, see server.log in $WORK"; exit 1; }
  sleep 1; start; touch "$WORK/disturbed"
}

# One disturbance. The clients see in the time of the file "disturbed" when it was over. Until then this time lies in the future.
disturb() {
  local at=$SECONDS what
  touch -d tomorrow "$WORK/disturbed"
  case $1 in
    0) kill -9 "$server"; wait "$server" 2> /dev/null; start; what="killed and started again, $ready" ;;
    1) kill "$server"; for _ in {1..600}; do kill -0 "$server" 2> /dev/null || break; sleep 0.1; done
       if kill -9 "$server" 2> /dev/null; then
         note "$at" 'WRONG: still there 60 s after SIGTERM, killed'; timeouts=$((timeouts + 1))
       fi
       wait "$server" 2> /dev/null; what="ended with code $? and started again"; start; what+=", $ready" ;;
    2) kill -STOP "$server"; sleep 5; kill -CONT "$server"; what='stopped for 5 s' ;;
    3) cat /dev/zero > "$WORK/disk/filler" 2> /dev/null; sleep 5; what='disk full for 10 s'
       { sleep 5; rm "$WORK/disk/filler"; } & local space=$!
       if [ "$at" -lt $((duration / 2)) ]; then kill -9 "$server"; wait "$server" 2> /dev/null; start; what+=", killed and started again after 5 s, $ready"; fi
       wait "$space" ;;
    4) what=$(ss -HtnK state established '( sport = :9092 or dport = :9092 )' 2> /dev/null | wc -l)
       if [ "$what" -gt 0 ]; then what="all connections cut, $what sockets"
       else ip link set lo down; sleep 3; ip link set lo up; what='network down for 3 s, because the kernel cannot cut connections'; fi ;;
  esac
  touch "$WORK/disturbed"; note "$at" "$what"
}

seed=${SEED:-$RANDOM}; RANDOM=$seed; by_itself=0; timeouts=0; ready=; turn=0
note 0 "$duration s with $RATE records a second, SEED=$seed"
start; touch -d yesterday "$WORK/server.pid"  # the first start is no restart
SECONDS=0
"$PYTHON" "$here/clients.py" "$EPOCHREALTIME" "$duration" 2>> "$WORK/clients.log" & clients=$!
next=$((30 + RANDOM % 61))
# The last 40 seconds stay quiet, so that the last third has a line that counts for the latency.
while kill -0 "$clients" 2> /dev/null; do
  sleep 0.5
  if ! kill -0 "$server" 2> /dev/null; then ended
  elif [ "$SECONDS" -ge "$next" ] && [ "$next" -le $((duration - 40)) ]; then
    kind=$((turn++ % 5)); [ "$SECONDS" -lt $((duration / 2)) ] || kind=$((2 + turn % 3))
    disturb "$kind"; next=$((SECONDS + 30 + RANDOM % 61))
  fi
done
wait "$clients"; wrong=$?
[ "$wrong" -lt 99 ] || { echo "WRONG  the clients broke off, see clients.log in $WORK"; wrong=1; }
if [ "$by_itself" -eq 0 ]; then echo "OK     the server never ended by itself, with $turn disturbances"
else echo "WRONG  the server ended by itself, $by_itself times with $turn disturbances, see log.txt and server.log in $WORK"; wrong=$((wrong + 1)); fi
if [ "$timeouts" -gt 0 ]; then
  echo "WRONG  $timeouts timeouts during startup or shutdown, see log.txt in $WORK"; wrong=$((wrong + 1))
fi
exit "$wrong"
