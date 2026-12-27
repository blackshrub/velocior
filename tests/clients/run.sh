#!/bin/bash
# Do the client libraries that people use work with velocior as they are? Each of them lives through the same story, all side by side: make a topic,
# write (first without asking for a compression, then with each kind), read it all in a group of two, go on where the group was, read from a time on,
# delete the topic.
# Nothing is set for the sake of velocior. What a library needs to keep the order or to begin at the start, its program sets, as it would for Kafka.
#
#   sudo VELOCIOR=target/release/velocior tests/clients/run.sh [LIBRARY...]       all of them, or only these
#
# Fetches and builds first what is not there yet, in the versions the lock files name: Python with uv, Go 1.27, Node 24, Rust and .NET 10 (GO=, NODE= and
# DOTNET= say which ones). WORK= is the folder for it. Then everything runs in a network of its own. One line for each library, and the logs in $WORK/logs.
# Ends with 1 if one did not pass.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}") WORK=${WORK:-${TMPDIR:-/tmp}/velocior-clients}
GO=${GO:-go} NODE=${NODE:-node} DOTNET=${DOTNET:-dotnet}
mkdir -p "$WORK/logs"

declare -A program=(
  [confluent-kafka]="$WORK/python/bin/python $here/python/with_confluent.py" [kafka-python]="$WORK/python/bin/python $here/python/with_kafka_python.py"
  [aiokafka]="$WORK/python/bin/python $here/python/with_aiokafka.py" [franz-go]="$WORK/go/franz" [sarama]="$WORK/go/sarama" [kafka-go]="$WORK/go/kafkago"
  [kafkajs]="$NODE $WORK/node/with_kafkajs.js" [rdkafka]="$WORK/rust/release/with-rdkafka" [Confluent.Kafka]="$DOTNET $WORK/net/with-confluent.dll")
libraries=("$@")
[ $# = 0 ] && libraries=(confluent-kafka franz-go kafkajs rdkafka Confluent.Kafka kafka-python sarama aiokafka kafka-go)

ready() {
  case $1 in
  python) [ -x "$WORK/python/bin/python" ] || uv venv -q "$WORK/python"; uv pip install -q -p "$WORK/python/bin/python" -r "$here/python/requirements.txt" ;;
  go) (cd "$here/go" && "$GO" build -o "$WORK/go/" ./franz ./sarama ./kafkago) ;;
  node) mkdir -p "$WORK/node" && cp "$here"/node/* "$WORK/node/" && (cd "$WORK/node" && npm ci --silent --ignore-scripts --no-audit --no-fund) ;;
  rust) (cd "$here/rust" && CARGO_TARGET_DIR=$WORK/rust cargo build --release --locked --quiet) ;;
  dotnet) mkdir -p "$WORK/net-build" && cp "$here"/dotnet/* "$WORK/net-build/" && "$DOTNET" publish "$WORK/net-build" -o "$WORK/net" -v quiet --nologo ;;
  esac
}

if [ -z "${INSIDE:-}" ]; then
  declare -A language=([confluent-kafka]=python [kafka-python]=python [aiokafka]=python [franz-go]=go [sarama]=go [kafka-go]=go
    [kafkajs]=node [rdkafka]=rust [Confluent.Kafka]=dotnet)
  for l in $(for library in "${libraries[@]}"; do echo "${language[$library]}"; done | sort -u); do
    ready "$l" > "$WORK/logs/$l" 2>&1 || { echo "$l: could not be built, see $WORK/logs/$l"; exit 1; }
  done
  INSIDE=1 exec unshare --net "$0" "${libraries[@]}"
fi

ip link set lo up
data=$(mktemp -d -p /dev/shm velocior-clients.XXXXXX)
"$VELOCIOR" --listen 127.0.0.1:9092 --data "$data" > "$WORK/logs/velocior" 2>&1 & server=$!
trap 'kill $server; wait $server 2> /dev/null; rm -rf "$data"' EXIT
until (: < /dev/tcp/127.0.0.1/9092) 2> /dev/null; do kill -0 $server || exit 1; sleep 0.05; done

for library in "${libraries[@]}"; do
  timeout 100 ${program[$library]} 127.0.0.1:9092 > "$WORK/logs/$library" 2> "$WORK/logs/$library.errors" &
  running[$!]=$library
done
failed=0
for process in "${!running[@]}"; do
  library=${running[$process]} log=$WORK/logs/${running[$process]}
  wait "$process"; code=$?
  read -r _ version language < "$log"
  result=passed
  [ "$code $(tail -1 "$log")" = "0 passed" ] || { failed=1; result="failed at \"$(tail -1 "$log")\": $(grep . "$log.errors" | tail -1 | cut -c1-200)"; }
  printf '%-16s %-9s %-8s %s\n' "$library" "${version:-}" "${language:-}" "$result"
done
exit $failed
