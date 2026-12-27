# Roadmap

Kafka plans in public. Before each of our releases we read its proposals (KIPs), its release plan and the issues with the most votes, and move
what people wait for to the top of this list. State of Kafka in this document: 26 December 2026, with 4.4 as the current version.

Each line says how far it is here:

- **Works**: a test in this repository shows it, and the line names the test.
- **Building**: the code is there, the proof is not.
- **Planned**: not started.

There are no dates. The order is the order of the work.

## One log, one order

velocior writes all topics and partitions into one journal. What that makes possible comes first in every release.

| What you get | Elsewhere | Here |
| --- | --- | --- |
| Every change has its moment: a number that says how many records and changes came before it, over everything | No system we know of has an order across partitions | Building |
| A copy of everything at one moment, beside the running server | Partition by partition, each at another moment | Planned |
| The whole server as it was before a mistake, to look at or to go back to. Going back is an entry too, so it can be undone | WarpStream sets a cluster back, with all its servers stopped and no way forward again | Planned |
| No number of partitions to plan. The readers divide the log among them, and unchanged Kafka clients follow | Kafka ["does not currently support reducing the number of partitions"](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md), and adding some moves keys to other places | Planned |

## Moving here

A better server helps nobody who cannot get to it. So the way here is part of the product, and so is the way out.

| What you get | How | Here |
| --- | --- | --- |
| Programs for Kafka, Confluent, Redpanda, WarpStream and AutoMQ go on with another address | The same protocol, so the client library and the code stay | Works: `bench/lab.sh speed` |
| Topics, settings and records come along while the old system goes on working | MirrorMaker 2, which comes with Kafka, and [a file for it](../bench/move.properties) | Works: `bench/lab.sh move` |
| The way back stays open: the old system gets what is written here | The same file with the two addresses swapped | Works: `bench/lab.sh move` |
| One command instead: `velocior --follow kafka-1:9092` | Every record keeps its offset, also in topics with gaps, and every group its exact position. After a restart it goes on where it was. First release | Planned |
| No hour in which everything has to change at once | velocior stands in front of the old system and passes writes on. Then one command turns it round: velocior leads and writes everything back, until you switch the old one off | Planned |
| Proof before you decide | The copy is compared batch by batch, and your own traffic runs through both, so you see your own numbers | Planned |
| Programs for NATS go on with another address: core, JetStream, key-value | Its protocol leads into the same log. Streams keep their sequence numbers, consumers their positions. Second release | Planned |
| Programs for Pulsar go on with another address | Third release | Planned |
| The same for RabbitMQ, MQTT, ZeroMQ and Iggy | After that, in the order in which people ask for it | Planned |

Two programs that talk through Aeron's shared memory on one machine need no server between them, and none would be faster. There velocior keeps what they
send, and they stay as they are.

## First release: one server

For everyone who runs one Kafka server today, or would like to.

| What you get | In Kafka | Here |
| --- | --- | --- |
| A confirmed record is on disk | Confirmed once the system has it in memory. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) recommends to leave flushing to the system | Works: `bench/lab.sh kill` for a killed server, `tests/simulation` for power cuts |
| Ready 40 to 60 ms after the start, without a format step. After a crash under load, 0.08 to 0.15 s | 7.1 to 7.7 s with formatting, 4.4 to 4.9 s after that, 14.4 to 15.1 s after a crash. [KIP-1262](https://cwiki.apache.org/confluence/x/joE8G) removes the format step, planned for 4.5 | Works: `bench/lab.sh start`, `kill` |
| 5 MB of memory without load | 404 to 416 MB | Works: `bench/lab.sh start` |
| A full disk stops nobody. Producers wait, consumers go on, and everything continues once there is space | With one data folder the server shuts down. [KIP-1201](https://cwiki.apache.org/confluence/x/Nw9JFg) is under discussion | Works: `bench/lab.sh full` |
| A new group reads after 0.65 s, and most of that is the start of the client | 3.6 to 4.9 s. It waits [3 s](https://github.com/apache/kafka/blob/4.4/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorConfig.java) for more members by default | Works: `bench/lab.sh groups` |
| No record is skipped when a topic gets more partitions | A group that reads new records only missed 25 of 41 in the same test. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) warns that consumers can miss records. [KIP-1327](https://cwiki.apache.org/confluence/x/KY4mGQ) was withdrawn, [KIP-1282](https://cwiki.apache.org/confluence/x/mIY8G) is under discussion | Works: `bench/lab.sh grow` |
| A group finds its place again for as long as the records after it are there | Its offsets are deleted seven days after the last member left. [KIP-1411](https://cwiki.apache.org/confluence/x/XoUmGQ) is under discussion | Building |
| How far each group is behind, and the size of every partition, from the server itself | Needs another program. [KIP-999](https://cwiki.apache.org/confluence/x/nwqZE) is a draft, [KIP-1257](https://cwiki.apache.org/confluence/x/MAEXG) is accepted and in no release | Planned |
| One limit for all topics together, so the disk does not run full in the first place | Limits per partition only. [KAFKA-1489](https://issues.apache.org/jira/browse/KAFKA-1489), open since 2014 | Planned |
| Labels of your own on a topic, such as its owner | [KAFKA-5072](https://issues.apache.org/jira/browse/KAFKA-5072), open since 2017 | Works: `bench/lab.sh labels` |
| Reading old records does not slow down new ones | Reads from disk can hold up a network thread. [KAFKA-7504](https://issues.apache.org/jira/browse/KAFKA-7504), open since 2018 | Building |
| 100,000 partitions on one small server | Each partition has a folder with files that stay open | Planned |

## Second release: what developers have asked for since 2015

All of it works with the Kafka clients people already have. No new library.

| What you get | In Kafka | Here |
| --- | --- | --- |
| Filtered topics. `orders-eu` shows the records of `orders` with the header `region=eu`, and only those cross the network | [KAFKA-6020](https://issues.apache.org/jira/browse/KAFKA-6020), open since 2017 | Planned |
| Records that arrive later: a header says when | [KIP-1277](https://cwiki.apache.org/confluence/x/0oc8G) is under discussion | Planned |
| Write only if nobody was faster, for event sourcing | [KAFKA-2260](https://issues.apache.org/jira/browse/KAFKA-2260) and [KIP-27](https://cwiki.apache.org/confluence/x/CwydAw), open since 2015 | Planned |
| Queues where records with the same key stay in order | [KIP-1414](https://cwiki.apache.org/confluence/x/t4bcGw) is a draft | Planned |
| Queues that wait longer after each failure before they try again | [KIP-1395](https://cwiki.apache.org/confluence/x/KgeWGw) is accepted and in no release | Planned |
| Records that keep failing go to a topic of their own | Since 4.4 | Planned |
| The new protocol for consumer groups, where a change does not stop the others | Since 4.0 | Planned |
| Transactions, also together with a database (two-phase commit) | Transactions since 0.11. [KIP-939](https://cwiki.apache.org/confluence/x/qxU0Dw) for databases is accepted and in no release | Planned |
| Compaction that keeps the newest version, even if it arrived first | [KIP-280](https://cwiki.apache.org/confluence/x/AFeHB), accepted and in no release. [KAFKA-7061](https://issues.apache.org/jira/browse/KAFKA-7061), open since 2018 | Planned |
| The server refuses records that do not match the schema | [KIP-940](https://cwiki.apache.org/confluence/x/MRc0Dw) is under discussion | Planned |
| New TLS certificates are used as soon as the file changes | Somebody has to tell the server. [KAFKA-10731](https://issues.apache.org/jira/browse/KAFKA-10731), open since 2020 | Planned |
| A client without TLS on a TLS port gets a closed connection | Java clients run out of memory. [KAFKA-4090](https://issues.apache.org/jira/browse/KAFKA-4090), open since 2016 | Planned |
| A console in the browser, in the same program | None included | Planned |
| Runs directly on Windows and macOS | Windows is [not well supported](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md). [KAFKA-2170](https://issues.apache.org/jira/browse/KAFKA-2170), open since 2015 | Planned |

## Third release: more than one server

| What you get | In Kafka | Here |
| --- | --- | --- |
| Load moves to where there is room by itself | The [included tool](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) cannot work out a plan | Planned |
| One command takes a server out | An administrator writes the plan. [KAFKA-1753](https://issues.apache.org/jira/browse/KAFKA-1753), open since 2014 | Planned |
| A copy in another cluster, with the same offsets | [KIP-1279](https://cwiki.apache.org/confluence/x/LYs8G) is accepted and in no release | Planned |
| Several teams on one cluster, each with topics and groups of its own | [KIP-1134](https://cwiki.apache.org/confluence/x/eI1EF) is under discussion | Planned |
| Back to the previous version if an update goes wrong | [KIP-1155](https://cwiki.apache.org/confluence/x/sQq9F) is under discussion | Planned |
| Fewer partitions than before | Not possible. [KIP-694](https://cwiki.apache.org/confluence/x/cyvZCQ) is under discussion | Planned |

## Fourth release: object storage

| What you get | In Kafka | Here |
| --- | --- | --- |
| Topics that live in object storage and need no copies on local disks | [KIP-1150](https://cwiki.apache.org/confluence/x/agyWF) is accepted and in no release | Planned |
| Compacted topics too | Excluded from tiered storage. [KIP-1272](https://cwiki.apache.org/confluence/x/bYM8G) is under discussion | Planned |
| Topics that a database can read as tables | [KIP-1008](https://cwiki.apache.org/confluence/x/XBCZE), Parquet inside of Kafka's files, is under discussion | Planned |

After that: the same records through the protocols of Redis, a search engine and Postgres.

## What others sell

There is one edition of velocior. This is what others keep for a paid one, as their pages said on 27 December 2026:
[Confluent](https://docs.confluent.io/platform/current/installation/license.html), [Redpanda](https://docs.redpanda.com/current/get-started/licensing/overview/),
[AutoMQ](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features), [Synadia](https://www.synadia.com/platform) for NATS,
[Aeron Premium](https://aeron.io/aeron-premium/). All of it is planned here, in this order.

| What | Sold by | With one log | Release |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry with its moment and its author | First |
| Restoring a topic or everything, taking back a deletion | Redpanda, WarpStream | Any moment can be opened again while its records are there | First |
| Alerts, health, who is connected | Confluent, Redpanda, Synadia, Aeron | How far a group is behind is one subtraction | First |
| Encryption on the wire | Aeron | Kafka's own TLS | First |
| Access by role, groups from the company's directory | Confluent, Redpanda, Synadia, AutoMQ | Rights are entries, so they change for everything at one moment, and "who could read this in March" has an answer | Second |
| Sign-in with OIDC, single sign-on, Kerberos | Redpanda, Synadia, AutoMQ | | Second |
| Encrypted fields, keys from a key service | Confluent, Synadia | One key for each customer: without it the records are unreadable in every copy | Second |
| Schemas checked by the server, and rights on them | Confluent, Redpanda, Synadia | The registry is in the same log, so each record knows which schema was valid | Second |
| A console with sign-in and roles | Confluent, Redpanda, Synadia, AutoMQ | In the same program, without a database of its own | Second |
| A second cluster with the same offsets, there and back | Confluent, Redpanda, AutoMQ | The copy is the same log | Third |
| Load that spreads by itself | Confluent, Redpanda, AutoMQ | A place in the order moves without its data | Third |
| Several regions, and the leader where you want it | Confluent, Redpanda, AutoMQ | Any server takes any record, one copy crosses the zones | Third |
| Several teams on one cluster | Confluent | An empty topic costs nothing, a team is a prefix with rights and limits | Third |
| A standby that takes over | Aeron | See the second cluster | Third |
| An operator for Kubernetes, Terraform | Confluent, AutoMQ | One program and one volume need little of it | Third |
| Old records in object storage | Confluent, Redpanda | A few large files instead of several for each partition | Fourth |
| Topics that live in object storage | Confluent, Redpanda, WarpStream | A choice for each topic that can be changed at any time | Fourth |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | Fourth |
| Read-only servers beside the cluster | Redpanda | Whoever may read the files can serve them | Fourth |
| MQTT, HTTP, more connectors | Confluent, Synadia | One more way into the same log | Later |
| Builds for FIPS | Confluent, Redpanda, Synadia | | Later |

## Made to last

A log is kept for years. Someone who records a connection or copies a disk today can wait for the computer that opens it.

| What you get | How | Release |
| --- | --- | --- |
| Connections that are safe from quantum computers | X25519MLKEM768 first, as in [RFC 10024](https://www.rfc-editor.org/info/rfc10024), and X25519 for clients that do not know it yet. [Java 27](https://openjdk.org/jeps/527), [Go 1.24](https://go.dev/doc/go1.24) and [OpenSSL 3.5](https://github.com/openssl/openssl/blob/openssl-3.5/NEWS.md) offer it without a setting. The server says how many clients still connect without it | First |
| Certificates signed with ML-DSA | For a company's own certificates. Public authorities do not issue them yet | First |
| Records and copies that are safe from quantum computers | AES-256, with a key for each topic or customer. Each key is wrapped with X25519 and ML-KEM together. A new wrapping does not touch the records | Second |
| Proof that nobody changed, removed or added a record | Each segment carries the hash of the one before it. Checkpoints are signed with Ed25519 and ML-DSA. One log needs one chain for all topics, groups and rights, and anyone with a copy can check it | Second |
| Algorithms that can be replaced | Each part of a segment names its algorithm. A new one is a new number, and old segments stay readable | First |
| A format you can read without velocior | Written down, with test files. A second small reader has to agree with the server in every test run | First |
| Updates in both directions | A new version writes the old form until you tell it otherwise, so the way back stays open. A part it does not know stops it with a clear message, never with a guess | First |
| Builds you can repeat | The same source gives the same bytes. Each release has a list of its parts and two signatures, one of them ML-DSA | First |
| ARM as a build of the same rank | Tested and measured like the one for x86 | First |
| AI agents as readers | A server for the Model Context Protocol in the same program, with rights, and an entry in the audit log for every question | Later |

## Not here yet

Clusters, transactions, queues, compaction and access control. Kafka has them, and fifteen years of use in production. Each of them has its line above.

While the disk is saturated for a long time, the slowest one percent of our confirmations takes longer than in Kafka. We work on it.

## Missing something?

Open an issue and link the Kafka issue or proposal you wait for. Those with the most interest move up.
