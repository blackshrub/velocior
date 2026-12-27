#!/bin/bash
# Builds the container image, then tests it and the systemd unit. Exit code 0 only if everything was right.
#
#   sudo KAFKA=/path/to/kafka packaging/test.sh
#
# Needs Docker, systemd 250 or later, and a Kafka for its tools. Image, container, volume and service get a name of their own and are
# gone afterwards. Nothing is installed.
set -Eeuo pipefail
export LC_ALL=C
cd "$(dirname "$0")/.."
: "${KAFKA:?the folder of a Kafka}"
[ "$(id -u)" = 0 ] || { echo "systemd-run needs root" >&2; exit 1; }

name=velocior-test-$(od -An -N4 -tx4 /dev/urandom | tr -d ' ')
work=$(mktemp -d)
export LOG_DIR=$work/kafka

clean() {
  local code=$?
  trap - ERR
  set +e
  if [ "$code" != 0 ]; then
    { docker logs --tail 20 "$name"; journalctl -qn 20 --no-pager -u "$name"; tail -n 20 "$work"/*.log; } >&2
  fi
  { systemctl stop "$name"; docker rm -f "$name"; docker volume rm "$name"; docker image rm "$name"; } > /dev/null 2>&1
  rm -rf "$work" "/var/lib/private/$name" "/var/lib/$name"
  exit "$code"
}
trap clean EXIT
trap 'echo "FAILED in line $LINENO: $BASH_COMMAND" >&2' ERR

say() { echo "== $*"; }
open() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
free_port() { local p; while p=$((20000 + RANDOM % 10000)); open "$p"; do :; done; echo "$p"; }
tool() { local t=$1; shift; timeout 90 "$KAFKA/bin/$t.sh" --bootstrap-server "127.0.0.1:$port" "$@" 2>> "$work/tools.log"; }

write_numbers() {
  tool kafka-topics --create --topic numbers --partitions 3 --replication-factor 1
  seq 1000 | tool kafka-console-producer --topic numbers
}
# Reads until nothing has come for 10 seconds. Every number has to be there once.
read_numbers() {
  tool kafka-console-consumer --topic numbers --from-beginning --timeout-ms 10000 | sort -n | cmp - <(seq 1000)
  echo "1,000 records read back"
}

start() { docker run -d --restart no --name "$name" -p "127.0.0.1:$port:9092" -v "$name:/data" "$name" "$@" > /dev/null; }
# SIGTERM has to be enough. What still runs after 10 seconds is killed, and then the exit code is 137.
stop() {
  local begin=${EPOCHREALTIME/./} code
  docker stop -t 10 "$name" > /dev/null
  code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
  echo "stopped after $(((${EPOCHREALTIME/./} - begin) / 1000)) ms with exit code $code"
  [ "$code" = 0 ]
  docker rm "$name" > /dev/null
}

say "Image"
docker build -f packaging/Dockerfile -t "$name" .
docker image inspect -f '{{.Size}}' "$name" | awk '{ printf "%.1f MB\n", $1 / 1e6 }'
docker compose -f packaging/compose.yml config -q

say "Container, with the arguments of the image"
port=$(free_port)
start
write_numbers
stop

say "The same volume again, with the arguments of compose.yml"
start --data /data --listen 0.0.0.0:9092 --advertise "127.0.0.1:$port"
read_numbers
mkdir "$work/bin"
docker cp -q "$name:/velocior" "$work/bin/velocior"
stop

say "Unit"
# In a copy, because systemd looks for the program and it is not installed here.
sed "s#/usr/local/bin/#$work/bin/#" packaging/velocior.service > "$work/velocior.service"
systemd-analyze verify --recursive-errors=no "$work/velocior.service"
# From 5.0 on systemd no longer calls a unit OK.
systemd-analyze security --offline=true --threshold=49 "$work/velocior.service" | tail -n 1

say "Service with the properties of the unit"
port=$(free_port)
properties=()
while read -r p; do properties+=(-p "$p"); done < <(
  sed -n '/^\[Service\]/,/^\[Install\]/p' packaging/velocior.service | grep -E '^[A-Z][A-Za-z]+=' | grep -vE '^(ExecStart|StateDirectory)=')
echo "$((${#properties[@]} / 2)) properties"
# Only the service sees the program under /mnt. systemd-run asks for one that is there before, so env starts it.
systemd-run --quiet --wait --collect --unit "$name" "${properties[@]}" -p "StateDirectory=$name" -p "BindReadOnlyPaths=$work/bin:/mnt" \
  /usr/bin/env /mnt/velocior --data "/var/lib/$name" --listen "127.0.0.1:$port" > "$work/service.log" 2>&1 &
service=$!
for _ in {1..100}; do open "$port" && break; sleep 0.1; done
tool kafka-broker-api-versions > "$work/versions"
grep "^127.0.0.1:$port .*-> ($" "$work/versions"
write_numbers
read_numbers
[ "$(systemctl show -P NRestarts "$name")" = 0 ]
systemctl stop "$name"
wait "$service"

say "Everything was right"
