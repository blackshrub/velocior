#!/bin/bash
# Do an update of velocior and the return to the version before keep every record and every position of a group?
#
#   sudo PYTHON=/path/to/python tests/update/run.sh OLD NEW
#
# OLD and NEW are two velocior programs. PYTHON needs the package confluent-kafka.
# OLD fills an empty folder and is ended with SIGTERM. NEW goes on with this folder until it is killed while a producer writes. OLD takes the folder back and is
# ended with SIGTERM, and NEW starts on it once more. After each change clients.py reads everything and compares it with what was acknowledged: the partition,
# offset, key, value, header and timestamp of every record, and the committed offsets of the group. A version that refuses the folder ends the run.
# Everything runs in a network of its own, and the data lies on a memory disk that only this script sees. WORK keeps clients.log and a log of every server.
# One line for each check, OK or WRONG. Ends with the number of wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
old=$(realpath "${1:?the program of the old version}") new=$(realpath "${2:?the program of the new version}")
export PYTHON=${PYTHON:-python3} WORK=${WORK:-${TMPDIR:-/tmp}/velocior-update}
[ -x "$old" ] && [ -x "$new" ] || { echo 'OLD and NEW have to be programs.' >&2; exit 2; }
# Every server ends with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --mount --pid --fork --kill-child --mount-proc "$0" "$@"
trap 'exit 130' INT TERM
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/disk"
mount -t tmpfs -o size=1000m tmpfs "$WORK/disk" || exit 2
wrong=0 starts=0
cmp -s "$old" "$new" && echo 'OLD and NEW are the same program: this run shows a restart, not an update.' >&2

line() { [ "$1" = OK ] || wrong=$((wrong + 1)); printf '%-6s %s\n' "$1" "$2"; }

# Starts a program on the folder and waits until it says that it is ready.
start() {
  name=$1 starts=$((starts + 1)); local log="$WORK/server-$starts-$name.log"
  "$2" --listen 127.0.0.1:9092 --data "$WORK/disk/data" --confirm disk --metrics 127.0.0.1:9308 > "$log" 2>&1 &
  server=$!; echo "$server" > "$WORK/server.pid"
  for _ in {1..200}; do
    curl -sf --noproxy '*' -m 2 -o /dev/null http://127.0.0.1:9308/ready && { line OK "$name starts on $3"; return; }
    kill -0 "$server" 2> /dev/null || break
    sleep 0.1
  done
  line WRONG "$name does not start on $3 and the run ends here. Its last message: $(tail -n 1 "$log")"; exit "$wrong"
}

# Ends the server with SIGTERM.
stop() {
  local code
  kill "$server"; for _ in {1..200}; do kill -0 "$server" 2> /dev/null || break; sleep 0.1; done
  kill -9 "$server" 2> /dev/null; wait "$server" 2> /dev/null; code=$?
  if [ "$code" -eq 0 ]; then line OK "$name ends after SIGTERM"; else line WRONG "$name ends with code $code after SIGTERM, 137 means not within 20 s"; fi
}

clients() {
  "$PYTHON" "$here/clients.py" "$name" "$@" 2>> "$WORK/clients.log"; local code=$?
  [ "$code" -lt 99 ] || { line WRONG "the clients of $name broke off and the run ends here: $(tail -n 1 "$WORK/clients.log")"; exit "$wrong"; }
  wrong=$((wrong + code))
}

start OLD "$old" 'an empty folder'
clients create write=30000 group=1500
stop
start NEW "$new" 'the folder that OLD ended'
# In brackets, because the shell has a message of its own about the kill.
{ clients check write=30000 group=6000 kill=1000; kill -9 "$server"; wait "$server"; } 2> /dev/null
start OLD "$old" 'the folder of NEW, which was killed'
clients check write=10000
stop
start NEW "$new" 'the folder that OLD ended'
clients check
exit "$wrong"
