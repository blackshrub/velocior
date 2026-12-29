#!/bin/bash
# Do the tests of Kafka's own clients pass with velocior? Apache Kafka tests its producer, its consumer and its admin client against brokers that it starts itself.
# Here the same tests get velocior instead, four (LANES) beside each other, each of them with a server of its own.
#
#   KAFKA_SOURCE=/path/to/kafka VELOCIOR=target/release/velocior tests/kafka-clients/run.sh [TEST...]
#
# KAFKA_SOURCE is the source of Apache Kafka 4.4.0, in a copy for this purpose: ExternalClusterInvocationContext.java goes into its harness, and harness.patch makes
# the harness use it. The tests stay as they are. Python 3 reads the results. Java 17 builds all of it, with libraries from the network: that takes long the first time and little after that.
# A TEST is a class, or one of its tests as in ProducerCompressionTest.testCompression. Without any, those in tests.txt run: they need nothing from inside of a broker.
# They run in a network of their own, for root or for somebody who may make user namespaces. One line for each test that fails or is skipped, and the sums. What the
# servers said is in $WORK/logs. Ends with 1 if a test fails, and with 2 if they cannot run.
set -u
here=$(cd "$(dirname "$0")" && pwd)
export KAFKA_TEST_SERVER KAFKA_TEST_FOLDER
export LC_ALL=C.UTF-8  # Java 17 reads the source in the encoding of whoever starts it, and Kafka's is UTF-8
KAFKA_TEST_SERVER=$(realpath -e "${VELOCIOR:-$here/../../target/release/velocior}") || exit 2
KAFKA_TEST_FOLDER=$(realpath -m "${WORK:-${TMPDIR:-/tmp}/velocior-kafka-clients}")
if [ $# = 0 ]; then
  mapfile -t selected < <(awk 'NF && $1 !~ /^#/ { print $1 }' "$here/tests.txt")
  [ "${#selected[@]}" -gt 0 ] || { echo "no tests in $here/tests.txt"; exit 2; }
  set -- "${selected[@]}"
fi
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

SECONDS=0; rm -rf "$results" || exit 2
"${alone[@]}" bash -c 'ip link set lo up && exec "$@"' alone "${gradle[@]}" --offline $tests --rerun "${@/#/--tests=}" > "$KAFKA_TEST_FOLDER/run.log" 2>&1
status=$?
compgen -G "$results/*.xml" > /dev/null ||
  { tail -n 30 "$KAFKA_TEST_FOLDER/run.log"; echo "the tests did not run, see $KAFKA_TEST_FOLDER/run.log"; exit 2; }
python3 -I - "$results" "$status" "$SECONDS" "$@" <<'PY'
import sys
import xml.etree.ElementTree as xml
from fnmatch import fnmatchcase
from pathlib import Path

folder, status, seconds, *wanted = sys.argv[1:]
found = set()
total = failed = skipped = 0
for report in sorted(Path(folder).glob("*.xml")):
    try:
        suite = xml.parse(report).getroot()
    except (OSError, xml.ParseError) as error:
        print(f"Cannot read {report}: {error}")
        sys.exit(2)
    cases = suite.findall("testcase")
    if suite.get("tests") != str(len(cases)):
        print(f"Incomplete results in {report}")
        sys.exit(2)
    for case in cases:
        total += 1
        name, full = case.get("name", ""), case.get("classname", "")
        short = full.rsplit(".", 1)[-1]
        for owner in (short, full):
            found.update((owner, owner + "." + name.split(" ", 1)[0]))
        for problem in case:
            if problem.tag not in ("failure", "error", "skipped"):
                continue
            skip = problem.tag == "skipped"
            skipped += skip
            failed += not skip
            reason = problem.get("message", "").partition("\n")[0][:200]
            print("SKIPPED" if skip else "FAILED", f"{short}.{name}: {reason}")
            break

missing = [test for test in wanted if not any(fnmatchcase(name, test) for name in found)]
if missing or not total:
    print("Missing results for", ", ".join(missing))
    sys.exit(2)
print(f"{total - failed - skipped} passed, {failed} failed, {skipped} skipped in {seconds} s")
if status != "0" and not failed:
    print("Gradle did not finish successfully, see run.log")
    sys.exit(2)
sys.exit(1 if failed else 0)
PY
