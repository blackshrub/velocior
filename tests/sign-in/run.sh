#!/bin/bash
# Can clients sign in over an encrypted connection, as they are? The console tools of Apache Kafka, and librdkafka if there is a Python that has it.
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior [PYTHON=/path/to/python] tests/sign-in/run.sh
#
# velocior gets a certificate and a file of two users, made of the lines that `velocior user` prints. Once each with SCRAM-SHA-256, SCRAM-SHA-512 and PLAIN,
# a producer and a consumer first try a wrong password, which has to end with an authentication error and not with a time-out. Then they write and read
# 1,000 records with the right one. The record of the refused producer must not be among them.
# KAFKA is an unpacked release of Apache Kafka 4 whose console tools know --command-config, like 4.4 (needs Java, and openssl for the certificate). PYTHON has
# to have confluent-kafka. Everything runs in a network of its own. One line for each check, OK or WRONG, and what the programs said in $WORK. Ends with the
# number of wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}")
export WORK=${WORK:-${TMPDIR:-/tmp}/velocior-sign-in}
# The server ends with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --pid --fork --kill-child --mount-proc "$0"
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/tmp"; cd "$WORK" || exit 1
export LOG_DIR=$WORK/logs KAFKA_HEAP_OPTS=-Xmx512M KAFKA_OPTS="-Djava.io.tmpdir=$WORK/tmp"
at=127.0.0.1 right=oil-and-vinegar wrong=vinegar-and-oil failed=0

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=velocior -addext "subjectAltName=IP:$at" \
  -keyout key.pem -out cert.pem 2> openssl.log
{ "$VELOCIOR" user anna --mechanism SCRAM-SHA-256; "$VELOCIOR" user bo --mechanism SCRAM-SHA-512 <<< $right; } <<< $right > users
"$VELOCIOR" --listen $at:9092 --tls $at:9093 --cert cert.pem --key key.pem --users users --data data > server.log 2>&1 &
for _ in $(seq 100); do (exec 3<> /dev/tcp/$at/9093) 2> /dev/null && break; sleep 0.1; done

# settings PASSWORD
settings() {
  local module=scram.Scram; [ "$m" = PLAIN ] && module=plain.Plain
  printf '%s\n' security.protocol=SASL_SSL sasl.mechanism="$m" ssl.truststore.type=PEM ssl.truststore.location="$WORK/cert.pem" \
    "sasl.jaas.config=org.apache.kafka.common.security.${module}LoginModule required username=\"$user\" password=\"$1\";"
}
# Both take producer|consumer right|wrong, and write standard input into the topic or read 1,000 records.
tools() {
  local all=(); [ "$1" = consumer ] && all=(--from-beginning --max-messages 1000)
  settings "${!2}" > "$m.$2"
  timeout 30 "$KAFKA/bin/kafka-console-$1.sh" --bootstrap-server $at:9093 --topic "$topic" --command-config "$m.$2" "${all[@]}"
}
librdkafka() { timeout 30 "$PYTHON" -B "$here/with_confluent.py" "$1" "$topic" "$m" "$user" "${!2}"; }
refused() { [ "$1" != 124 ] && grep -qE 'SaslAuthenticationException|_AUTHENTICATION' "$2" && ! grep -qE 'TimeoutException|_TIMED_OUT' "$2"; }
# check WHAT LOG COMMAND...
check() {
  local what=$1 log=$2; shift 2
  "$@" && echo "OK     $what" && return
  echo "WRONG  $what"; tail -n 5 "$log" | cut -c1-300; failed=$((failed + 1))
}

for client in tools ${PYTHON:+librdkafka}; do
  while read -r m user; do
    topic=$client-$m
    for t in producer consumer; do
      $client $t wrong <<< "this must not arrive" > "$topic.$t.refused" 2>&1
      check "$client, $m, $t: a wrong password is an authentication error" "$topic.$t.refused" refused $? "$topic.$t.refused"
    done
    seq -f "$m %g" 1000 | sort > "$topic.in"
    $client producer right < "$topic.in" > "$topic.producer" 2>&1
    $client consumer right < /dev/null 2> "$topic.consumer" | sort > "$topic.out"
    check "$client, $m: 1,000 records written and read" "$topic.consumer" cmp -s "$topic.in" "$topic.out"
  done <<< "SCRAM-SHA-256 anna
SCRAM-SHA-512 bo
PLAIN anna"
done
exit $failed
