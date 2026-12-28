#!/bin/bash
# Do an update of velocior and the return to the version before keep every record and every position of a group?
#
#   sudo PYTHON=/path/to/python tests/update/run.sh OLD NEW
#
# OLD and NEW are two velocior programs. PYTHON needs the package confluent-kafka.
# OLD fills an empty folder and is ended with SIGTERM. NEW goes on with this folder until it is killed while a producer writes. OLD takes the folder back and is
# ended with SIGTERM, and NEW starts on it once more. After each change clients.py reads everything and compares it with what was acknowledged: the partition,
# offset, key, value, header and timestamp of every record, and the committed offsets of the group.
# If NEW stores its data in another format, it has to say so and leave the folder as it is. Then NEW copies everything from a running OLD with --follow, and the
# checks are the same. There is no return in this case. A version that refuses the folder without this message ends the run.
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
mount -t tmpfs -o size=2000m tmpfs "$WORK/disk" || exit 2
wrong=0 starts=0 folder=data
cmp -s "$old" "$new" && echo 'OLD and NEW are the same program: this run shows a restart, not an update.' >&2

line() { [ "$1" = OK ] || wrong=$((wrong + 1)); printf '%-6s %s\n' "$1" "$2"; }

# Starts a program on the folder and waits until it says that it is ready. Returns 1 if it says that the folder has another format.
start() {
  name=$1 starts=$((starts + 1)) log="$WORK/server-$((starts + 1))-$1.log"
  "$2" --listen 127.0.0.1:9092 --data "$WORK/disk/$folder" --confirm disk --metrics 127.0.0.1:9308 "${@:4}" > "$log" 2>&1 &
  server=$!; echo "$server" > "$WORK/server.pid"
  for _ in {1..200}; do
    curl -sf --noproxy '*' -m 2 -o /dev/null http://127.0.0.1:9308/ready && { line OK "$name starts on $3"; return; }
    kill -0 "$server" 2> /dev/null || break
    sleep 0.1
  done
  if grep -q 'in another format.*--follow' "$log"; then line OK "$name refuses $3: $(tail -n 1 "$log")"; return 1; fi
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
before=$(cd "$WORK/disk/data" && find . -type f -exec md5sum {} + | sort)
if ! start NEW "$new" 'the folder that OLD ended'; then
  if [ "$before" = "$(cd "$WORK/disk/data" && find . -type f -exec md5sum {} + | sort)" ]; then line OK 'NEW has changed nothing in it'; else line WRONG 'NEW has changed something in it'; fi
  "$old" --listen 127.0.0.1:9192 --data "$WORK/disk/data" --confirm disk > "$WORK/source.log" 2>&1 & source=$!
  for _ in {1..200}; do grep -q '^Ready' "$WORK/source.log" && break; sleep 0.1; done
  folder=new; start NEW "$new" 'an empty folder, with --follow' --follow 127.0.0.1:9192
  for _ in {1..600}; do grep -q 'caught up' "$log" && break; sleep 0.1; done
  stop
  if grep -q 'all records are here' "$log"; then line OK 'NEW has all records of OLD'; else line WRONG "NEW does not have all records of OLD: $(tail -n 1 "$log")"; fi
  kill "$source"; wait "$source" 2> /dev/null
  start NEW "$new" 'the folder with the copy'
  { clients check write=30000 group=6000 kill=1000; kill -9 "$server"; wait "$server"; } 2> /dev/null
  start NEW "$new" 'its folder after it was killed'
  clients check write=10000
  exit "$wrong"
fi
# In brackets, because the shell has a message of its own about the kill.
{ clients check write=30000 group=6000 kill=1000; kill -9 "$server"; wait "$server"; } 2> /dev/null
start OLD "$old" 'the folder of NEW, which was killed'
clients check write=10000
stop
start NEW "$new" 'the folder that OLD ended'
clients check
exit "$wrong"
