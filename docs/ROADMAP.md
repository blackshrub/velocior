# Roadmap

This document lists the features of velocior with their status and the release for which they are planned. Before each release, the proposals (KIPs), the
release plan and the most requested issues of Apache Kafka are reviewed, and features with a high demand receive priority. Statements about Kafka refer to
version 4.4, as of 26 December 2026.

- **Available**: implemented, and the named test verifies it.
- **In development**: the work has begun, the implementation or its verification is not complete.
- **Planned**: not started.

No dates are given. The order of the releases is the order of the work.

## Features based on one log

velocior writes all topics and partitions to one log. Features that follow from this design have priority in every release.

| Feature | Other systems | Status |
| --- | --- | --- |
| One common order: every record and every change of a topic, group or setting has a position in the log | No other system known to us has an order across partitions | In development |
| Consistent backup: a copy of the whole server at one position, during operation | One partition after the other, each at a different time | Planned |
| Point-in-time recovery: the state of the whole server before an error can be read or restored. A restoration is an entry in the log and can be reversed | WarpStream resets a cluster while all its servers are stopped, and the reset cannot be reversed | Planned |
| No fixed number of partitions: consumers divide the log among themselves, with unchanged Kafka clients | Kafka ["does not currently support reducing the number of partitions"](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md), and an increase assigns keys to other partitions | Planned |

## Migration

The tools for the migration are part of the product. They include the return to the previous system.

| Feature | Method | Status |
| --- | --- | --- |
| Applications of Kafka, Confluent, Redpanda, WarpStream and AutoMQ connect by changing the address | The protocol is the same, so the client library and the code remain unchanged. Tested with ten libraries for Java, Python, Go, Node.js, Rust and .NET | Available: `tests/clients/run.sh` |
| Kafka Connect, Kafka Streams and Confluent Schema Registry work without a change | Tested with their internal topics and after `kill -9`. Compacted topics are accepted and keep every version | Available: `tests/tools/run.sh` |
| Topics, settings and records are copied during operation | MirrorMaker 2, which is part of Kafka, with [this configuration](../bench/move.properties) | Available: `bench/lab.sh move` |
| Return to the previous system: new records are copied back | MirrorMaker 2 with [this configuration](../bench/return.properties) | Available: `bench/lab.sh move` |
| Copy with one command: `velocior --follow kafka-1:9092` | Every record keeps its offset, also in topics with gaps, and every group keeps its exact position. After a restart, the copy continues where it stopped. First release | In development |
| Migration without a common cut-over time | velocior runs in front of the existing system and forwards all writes. One command then reverses the roles: velocior leads and writes every record back until the existing system is switched off | Planned |
| Verification before the decision | The copy is compared batch by batch. The actual traffic can run through both systems, which provides measurements for the workload of the user | Planned |
| Applications of NATS connect by changing the address: core, JetStream, key-value | The NATS protocol writes to the same log. Streams keep their sequence numbers and consumers their positions. Second release | Planned |
| Applications of Pulsar connect by changing the address | Third release | Planned |
| Applications of RabbitMQ, MQTT, ZeroMQ and Iggy connect by changing the address | After the third release, in the order of demand | Planned |

Applications that communicate through the shared memory of Aeron on one machine need no server, and a server would not make them faster. In this case, velocior
stores the messages and the applications remain unchanged.

## First release: one server

For installations with one Kafka server.

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Acknowledged records are on disk | Records are acknowledged when the operating system has them in memory. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) recommends to leave flushing to the system | Available: `bench/lab.sh kill` for a killed server, `tests/simulation` for power failures |
| First answer 31 ms after the first start and 61 ms after a restart, without a format step. Recovery after a crash under load within 0.08 to 0.15 s | 1.7 s after the first start, in addition to the format step, and 1.8 s after a restart. 14.4 to 15.1 s after a crash. [KIP-1262](https://cwiki.apache.org/confluence/x/joE8G) removes the format step, planned for 4.5 | Available: `bench/compare.sh`, `bench/lab.sh kill` |
| 4 MB of memory without load | 400 MB | Available: `bench/compare.sh` |
| Continued operation with a full disk: producers wait, consumers continue, and writing resumes when space is available | With one data folder the server shuts down. [KIP-1201](https://cwiki.apache.org/confluence/x/Nw9JFg) is under discussion | Available: `bench/lab.sh full` |
| A new consumer group reads after 0.65 s, most of which is the start of the client | 3.6 to 4.9 s. By default, the server waits [3 s](https://github.com/apache/kafka/blob/4.4/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorConfig.java) for further members | Available: `bench/lab.sh groups` |
| No missed records when a topic receives more partitions | A group that reads only new records missed 25 of 41 in the same test. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) warns that consumers can miss records. [KIP-1327](https://cwiki.apache.org/confluence/x/KY4mGQ) was withdrawn, [KIP-1282](https://cwiki.apache.org/confluence/x/mIY8G) is under discussion | Available: `bench/lab.sh grow` |
| The position of a consumer group is kept as long as the records after it exist | Positions are deleted seven days after the last member has left. [KIP-1411](https://cwiki.apache.org/confluence/x/XoUmGQ) is under discussion | In development |
| Lag of every group and size of every partition, reported by the server | Requires an additional program. [KIP-999](https://cwiki.apache.org/confluence/x/nwqZE) is a draft, [KIP-1257](https://cwiki.apache.org/confluence/x/MAEXG) is accepted and in no release | Planned |
| One size limit for all topics together, which prevents a full disk | Limits per partition only. [KAFKA-1489](https://issues.apache.org/jira/browse/KAFKA-1489), open since 2014 | Planned |
| Custom labels for topics, for example the owner | [KAFKA-5072](https://issues.apache.org/jira/browse/KAFKA-5072), open since 2017 | Available: `bench/lab.sh labels` |
| Reading old records does not slow down new records | Reads from disk can block a network thread. [KAFKA-7504](https://issues.apache.org/jira/browse/KAFKA-7504), open since 2018 | In development |
| 100,000 partitions on one small server | Each partition has a folder with files that remain open | Planned |

## Second release: features requested since 2015

All features work with existing Kafka clients.

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Filtered topics: `orders-eu` contains the records of `orders` with the header `region=eu`, and only these are transferred | [KAFKA-6020](https://issues.apache.org/jira/browse/KAFKA-6020), open since 2017 | Planned |
| Delayed delivery: a header contains the time of delivery | [KIP-1277](https://cwiki.apache.org/confluence/x/0oc8G) is under discussion | Planned |
| Conditional writes for event sourcing: a write succeeds only if no other producer has written before it | [KAFKA-2260](https://issues.apache.org/jira/browse/KAFKA-2260) and [KIP-27](https://cwiki.apache.org/confluence/x/CwydAw), open since 2015 | Planned |
| Queues that keep the order of records with the same key | [KIP-1414](https://cwiki.apache.org/confluence/x/t4bcGw) is a draft | Planned |
| Queues with a longer delay after each failed attempt | [KIP-1395](https://cwiki.apache.org/confluence/x/KgeWGw) is accepted and in no release | Planned |
| A separate topic for records that fail repeatedly | Since 4.4 | Planned |
| The new protocol for consumer groups, in which a change of one member does not interrupt the others | Since 4.0 | Planned |
| Transactions, also together with a database (two-phase commit) | Transactions since 0.11. [KIP-939](https://cwiki.apache.org/confluence/x/qxU0Dw) for databases is accepted and in no release | Planned |
| Compaction that keeps the newest version, independent of the order of arrival | [KIP-280](https://cwiki.apache.org/confluence/x/AFeHB), accepted and in no release. [KAFKA-7061](https://issues.apache.org/jira/browse/KAFKA-7061), open since 2018 | Planned |
| Rejection of records that do not match the schema | [KIP-940](https://cwiki.apache.org/confluence/x/MRc0Dw) is under discussion | Planned |
| New TLS certificates are used when the file changes | An administrator has to notify the server. [KAFKA-10731](https://issues.apache.org/jira/browse/KAFKA-10731), open since 2020 | Planned |
| A client without TLS on a TLS port receives a closed connection | Java clients run out of memory. [KAFKA-4090](https://issues.apache.org/jira/browse/KAFKA-4090), open since 2016 | Planned |
| A console for the browser in the same program | None included | Planned |
| Native operation on Windows and macOS | Windows is [not well supported](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md). [KAFKA-2170](https://issues.apache.org/jira/browse/KAFKA-2170), open since 2015 | Planned |

## Third release: several servers

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Automatic distribution of the load | The [included tool](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) cannot calculate a plan | Planned |
| Removal of a server with one command | An administrator writes the plan. [KAFKA-1753](https://issues.apache.org/jira/browse/KAFKA-1753), open since 2014 | Planned |
| A copy in another cluster with identical offsets | [KIP-1279](https://cwiki.apache.org/confluence/x/LYs8G) is accepted and in no release | Planned |
| Several teams on one cluster, each with its own topics and groups | [KIP-1134](https://cwiki.apache.org/confluence/x/eI1EF) is under discussion | Planned |
| Return to the previous version after an update | [KIP-1155](https://cwiki.apache.org/confluence/x/sQq9F) is under discussion | Planned |
| Reduction of the number of partitions | Not possible. [KIP-694](https://cwiki.apache.org/confluence/x/cyvZCQ) is under discussion | Planned |

## Fourth release: object storage

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Topics in object storage without copies on local disks | [KIP-1150](https://cwiki.apache.org/confluence/x/agyWF) is accepted and in no release | Planned |
| Compacted topics in object storage | Excluded from tiered storage. [KIP-1272](https://cwiki.apache.org/confluence/x/bYM8G) is under discussion | Planned |
| Topics that a database can read as tables | [KIP-1008](https://cwiki.apache.org/confluence/x/XBCZE), Parquet inside the files of Kafka, is under discussion | Planned |

Later: access to the same records through the protocols of Redis, a search engine and Postgres.

## Features other vendors license separately

velocior has one edition. The following features belong to a paid edition or service of another vendor, according to these pages on 27 December 2026:
[Confluent](https://docs.confluent.io/platform/current/installation/license.html), [Redpanda](https://docs.redpanda.com/current/get-started/licensing/overview/),
[AutoMQ](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features), [Synadia](https://www.synadia.com/platform) for NATS and
[Aeron Premium](https://aeron.io/aeron-premium/). All of them are planned for velocior, in this order. Encryption of connections is in development.

| Feature | Licensed by | Implementation in velocior | Release |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry with its position and its author | First |
| Restoration of a topic or of the whole server, recovery of deleted topics | Redpanda, WarpStream | Every position can be opened again while its records exist | First |
| Alerts, health, connected clients | Confluent, Redpanda, Synadia, Aeron | The lag of a group is one subtraction | First |
| Encryption of connections | Aeron | TLS, as in Kafka | First |
| Access by role, groups from the directory of the company | Confluent, Redpanda, Synadia, AutoMQ | Rights are entries in the log. A change takes effect everywhere at one position, and the rights of an earlier date can be queried | Second |
| Sign-in with OIDC, single sign-on, Kerberos | Redpanda, Synadia, AutoMQ | | Second |
| Encrypted fields, keys from a key service | Confluent, Synadia | One key for each customer. Without it, the records are unreadable in every copy | Second |
| Schemas checked by the server, and rights on schemas | Confluent, Redpanda, Synadia | The registry uses the same log, so the valid schema of each record is known | Second |
| A console with sign-in and roles | Confluent, Redpanda, Synadia, AutoMQ | Part of the same program, without a separate database | Second |
| A second cluster with identical offsets, in both directions | Confluent, Redpanda, AutoMQ | The copy is the same log | Third |
| Automatic distribution of the load | Confluent, Redpanda, AutoMQ | Partition leadership moves without copying data | Third |
| Several regions with a selectable leader | Confluent, Redpanda, AutoMQ | Every server accepts every record, and one copy crosses the zones | Third |
| Several teams on one cluster | Confluent | An empty topic has no cost. A team is a prefix with rights and limits | Third |
| A standby with automatic takeover | Aeron | Included in the second cluster | Third |
| An operator for Kubernetes, Terraform | Confluent, AutoMQ | One program and one volume require few operations | Third |
| Old records in object storage | Confluent, Redpanda | A few large files instead of several files for each partition | Fourth |
| Topics in object storage | Confluent, Redpanda, WarpStream | A setting of each topic that can be changed at any time | Fourth |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | Fourth |
| Read-only servers in addition to the cluster | Redpanda | Every server with access to the files can deliver them | Fourth |
| MQTT, HTTP, further connectors | Confluent, Synadia | An additional protocol for the same log | Later |
| Builds for FIPS | Confluent, Redpanda, Synadia | | Later |

## Security

velocior has no encryption, authentication or access control yet. Logs are stored for years, and connections that are recorded today and disks that are copied
today could be decrypted by future quantum computers. The encryption of connections and the post-quantum key exchange are in development, the other features in
this table are planned.

| Feature | Method | Release |
| --- | --- | --- |
| Encryption of connections | TLS, with the settings that Kafka clients already have | First |
| Authentication and access control as in Kafka | SASL (PLAIN and SCRAM), client certificates and access control lists | Second |
| Post-quantum key exchange | X25519MLKEM768 according to [RFC 10024](https://www.rfc-editor.org/info/rfc10024) is preferred. X25519 remains available for clients without support. [Java 27](https://openjdk.org/jeps/527), [Go 1.24](https://go.dev/doc/go1.24) and [OpenSSL 3.5](https://github.com/openssl/openssl/blob/openssl-3.5/NEWS.md) offer it by default. The server reports how many clients connect without it | First |
| Certificates signed with ML-DSA | For the internal certificates of a company. Public authorities do not issue them yet | First |
| Post-quantum encryption of records and copies | AES-256, with a key for each topic or customer. Each key is wrapped with X25519 and ML-KEM together. A new wrapping does not change the records | Second |
| Proof that no record was changed, removed or added | Each segment contains the hash of the previous segment. Checkpoints are signed with Ed25519 and ML-DSA. One chain covers all topics, groups and rights, and every holder of a copy can verify it | Second |
| Replaceable algorithms | Each part of a segment names its algorithm. A new algorithm receives a new number, and existing segments remain readable | First |
| Documented storage format | Published with test files. A second, independent reader has to agree with the server in every test run | First |
| Updates in both directions | A new version writes the previous format until the administrator changes this setting, so a return remains possible. If a file contains an unknown part, the server stops with a clear message | First |
| Reproducible builds | The same source produces identical files. Each release has a list of its components and two signatures, one of them with ML-DSA | First |
| ARM as an equivalent platform | Tested and measured like x86 | First |
| Access for AI agents | A server for the Model Context Protocol in the same program, with rights and an entry in the audit log for each request | Later |

## Not yet available

Clusters, transactions, queues, compaction and access control. Kafka has these features and fifteen years of use in production. Each of them is listed above.

When the disk is saturated for a long time, the slowest one percent of the acknowledgements takes longer than in Kafka. This is being improved.

## Requests

Please open an issue and link the Kafka issue or proposal. Requests with the most interest receive priority.
