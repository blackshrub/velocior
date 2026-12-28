#!/bin/bash
# Do the tests of Kafka's own clients pass with velocior? Apache Kafka tests its producer, its consumer and its admin client against brokers that it starts itself.
# Here the same tests get velocior instead, four (LANES) beside each other, each of them with a server of its own.
#
#   KAFKA_SOURCE=/path/to/kafka VELOCIOR=target/release/velocior tests/kafka-clients/run.sh [TEST...]
#
# KAFKA_SOURCE is the source of Apache Kafka 4.4.0, in a copy for this purpose: ExternalClusterInvocationContext.java goes into its harness, and harness.patch makes
# the harness use it. The tests stay as they are. Java 17 builds all of it, with libraries from the network: that takes long the first time and little after that.
# A TEST is a class, or one of its tests as in ProducerCompressionTest.testCompression. Without any, those in tests.txt run: they need nothing from inside of a broker.
# They run in a network of their own, for root or for somebody who may make user namespaces. One line for each test that fails or is skipped, and the sums. What the
# servers said is in $WORK/logs. Ends with 1 if a test fails, and with 2 if they cannot run.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA_TEST_SERVER KAFKA_TEST_FOLDER
export LC_ALL=C.UTF-8  # Java 17 reads the source in the encoding of whoever starts it, and Kafka's is UTF-8
KAFKA_TEST_SERVER=$(realpath -e "${VELOCIOR:-$here/../../target/release/velocior}") || exit 2
KAFKA_TEST_FOLDER=$(realpath -m "${WORK:-${TMPDIR:-/tmp}/velocior-kafka-clients}")
[ $# -gt 0 ] || set -- $(< "$here/tests.txt")
cd "${KAFKA_SOURCE:?the source of Apache Kafka 4.4.0}" || exit 2

harness=test-common/test-common-runtime/src/main/java/org/apache/kafka/common/test/junit
cp "$here/ExternalClusterInvocationContext.java" "$harness" || exit 2
grep -q ExternalClusterInvocationContext "$harness/ClusterTestExtensions.java" || patch -p1 < "$here/harness.patch" || exit 2

tests=clients:clients-integration-tests:test results=clients/clients-integration-tests/build/test-results/test
gradle=(./gradlew --no-daemon --console=plain "-PmaxParallelForks=${LANES:-4}" -x checkstyleMain -x checkstyleTest)
# Whatever is left of the servers ends together with the network.
alone=(unshare --net --pid --fork --kill-child --mount-proc)
[ "$(id -u)" = 0 ] || alone+=(--map-root-user)
rm -rf "$KAFKA_TEST_FOLDER"/{logs,data-*}; mkdir -p "$KAFKA_TEST_FOLDER/logs" || exit 2

# Going through the tests without running them builds everything, and gets each library that they need: later there is no network.
# Gradle then ends with the complaint that it found no tests, because none ran.
"${gradle[@]}" $tests --test-dry-run "${@/#/--tests=}" > "$KAFKA_TEST_FOLDER/build.log" 2>&1 ||
  grep -q '^> No tests found for given includes' "$KAFKA_TEST_FOLDER/build.log" ||
  { tail -n 30 "$KAFKA_TEST_FOLDER/build.log"; echo "the tests cannot be built, see $KAFKA_TEST_FOLDER/build.log"; exit 2; }
echo "built in $SECONDS s"

SECONDS=0; rm -rf "$results"
"${alone[@]}" bash -c 'ip link set lo up && exec "$@"' alone "${gradle[@]}" --offline $tests --rerun "${@/#/--tests=}" > "$KAFKA_TEST_FOLDER/run.log" 2>&1
compgen -G "$results/*.xml" > /dev/null ||
  { tail -n 30 "$KAFKA_TEST_FOLDER/run.log"; echo "the tests did not run, see $KAFKA_TEST_FOLDER/run.log"; exit 2; }
awk -v seconds=$SECONDS '
  function part(name) { return match($0, " " name "=\"[^\"]*\"") ? substr($0, RSTART + length(name) + 3, RLENGTH - length(name) - 4) : "" }
  /^ *<testcase / { all++; seen = 0; test = part("classname"); sub(/.*\./, "", test); test = test "." part("name") }
  /^ *<(failure|error|skipped)/ && !seen++ {
    if (/^ *<skipped/) { skipped++; what = "SKIPPED" } else { failed++; what = "FAILED" }
    why = part("message"); sub(/&#10;.*/, "", why); gsub(/&lt;/, "<", why); gsub(/&gt;/, ">", why); gsub(/&quot;/, "\"", why); gsub(/&amp;/, "\\&", why)
    print what, test ": " substr(why, 1, 200)
  }
  END { printf "%d passed, %d failed, %d skipped in %d s\n", all - failed - skipped, failed, skipped, seconds; exit (failed > 0) }' "$results"/*.xml
