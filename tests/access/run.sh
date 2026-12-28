#!/bin/bash
# Do access rules mean the same as in Apache Kafka? The same user gets the same rules on both servers, and what each request ends with is compared.
#
#   sudo KAFKA=/path/to/kafka VELOCIOR=target/release/velocior tests/access/run.sh
#
# Compare.java has more than fifty sets of rules. Under each of them a user who is no administrator makes over forty requests with the clients of Kafka:
# reads, writes, commits, creates, deletes and describes topics, groups, settings and rules. A line for each says how it ended, and the lines of the two
# servers have to be equal. Then the console tools of Kafka add, list and remove a rule, and the rules outlive a restart of velocior.
# KAFKA is an unpacked release of Apache Kafka 4, like 4.4 (needs Java 17). Everything runs in a network of its own. One line for each check, OK or WRONG,
# and what the programs said in $WORK. Ends with the number of wrong ones.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA=$(realpath "${KAFKA:?the folder of Apache Kafka}") VELOCIOR=$(realpath "${VELOCIOR:-$here/../../target/release/velocior}")
export WORK=${WORK:-${TMPDIR:-/tmp}/velocior-access}
# The servers end with this script, however it ends.
[ -n "${INSIDE:-}" ] || INSIDE=1 exec unshare --net --pid --fork --kill-child --mount-proc "$0"
ip link set lo up; rm -rf "$WORK"; mkdir -p "$WORK/tmp"; cd "$WORK" || exit 1
export LOG_DIR=$WORK/logs KAFKA_HEAP_OPTS=-Xmx1G KAFKA_OPTS="-Djava.io.tmpdir=$WORK/tmp"
users="admin $(seq -s " " -f "u%.0f" 0 15)" failed=0

up() { for _ in $(seq 300); do (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null && return; sleep 0.1; done; echo "port $1 does not answer"; exit 1; }
velocior() { "$VELOCIOR" --listen 127.0.0.1:9092 --data velocior --users users --admin admin >> velocior.log 2>&1 & server=$!; up 9092; }
# check WHAT COMMAND...
check() {
  local what=$1 said; shift
  said=$("$@" 2>&1) && echo "OK     $what" && return
  echo "WRONG  $what"; echo "$said" | head -n 40 | cut -c1-300; failed=$((failed + 1))
}

for u in $users; do "$VELOCIOR" user "$u" <<< "$u"; done > users
cat > kafka.properties <<END
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9193
listeners=SASL_PLAINTEXT://127.0.0.1:9094,CONTROLLER://127.0.0.1:9193
listener.security.protocol.map=SASL_PLAINTEXT:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=SASL_PLAINTEXT
sasl.mechanism.inter.broker.protocol=PLAIN
sasl.enabled.mechanisms=PLAIN
listener.name.sasl_plaintext.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin"$(for u in $users; do printf ' user_%s="%s"' "$u" "$u"; done);
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:admin;User:ANONYMOUS
offsets.topic.replication.factor=1
offsets.topic.num.partitions=4
group.initial.rebalance.delay.ms=0
log.dirs=$WORK/kafka
END
{ "$KAFKA/bin/kafka-storage.sh" format -t "$("$KAFKA/bin/kafka-storage.sh" random-uuid)" -c kafka.properties; } > format.log 2>&1
"$KAFKA/bin/kafka-server-start.sh" kafka.properties > kafka.log 2>&1 &
velocior; up 9094

compare() { java -Xmx512M -Djava.io.tmpdir="$WORK/tmp" -cp "$KAFKA/libs/*" "$here/Compare.java" "$@"; }
compare 127.0.0.1:9094 PLAIN kafka.txt > kafka.client.log 2>&1 & one=$!
compare 127.0.0.1:9092 SCRAM-SHA-256 velocior.txt > velocior.client.log 2>&1 || tail -n 5 velocior.client.log
wait $one || tail -n 5 kafka.client.log
answers=$(wc -l < kafka.txt)
check "$answers requests under $(cut -d'|' -f1 kafka.txt | sort -u | wc -l) sets of rules end as in Kafka" diff kafka.txt velocior.txt
check "there were at least 2,000 requests" [ "$answers" -ge 2000 ]

printf '%s\n' security.protocol=SASL_PLAINTEXT sasl.mechanism=SCRAM-SHA-256 \
  'sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin";' > admin.properties
acls() { timeout 30 "$KAFKA/bin/kafka-acls.sh" --bootstrap-server 127.0.0.1:9092 --command-config admin.properties "$@" 2>&1; }
listed() { acls --list > "$1" && [ "$(grep -c 'ALLOW' "$1")" = "$2" ]; }
check "kafka-acls.sh adds the rules of a consumer" acls --add --allow-principal User:anna --consumer --topic orders --group app
check "it lists them: read and describe the topic, read the group" listed before 3
kill -9 $server; wait $server 2> /dev/null; velocior
check "they are there after the server was killed" listed after 3
check "and are the same" cmp <(sort before) <(sort after)
check "it removes them" acls --remove --force --allow-principal User:anna --consumer --topic orders --group app
check "and none is left" listed none 0
exit $failed
