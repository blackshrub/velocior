# Roadmap

The first release of velocior is version 1.0. It is intended for production, on one server and on several. This document lists its features, the criteria that it
has to meet, and the features that follow. Statements about Kafka refer to version 4.4, as of 26 December 2026. The proposals (KIPs), the
release plan and the most requested issues of Apache Kafka are reviewed regularly, and features with a high demand receive priority.

- **Available**: implemented, and the named test verifies it.
- **In development**: the work has begun, the implementation or its verification is not complete.
- **Planned**: not started.

No dates are given. A feature from the second part that is complete before the release becomes part of version 1.0.

## Project status

The first release is version 1.0, for production on one server and on several. It has to meet [nine criteria](#criteria-for-the-release), among them 10,000 simulated runs without
the loss of an acknowledged record and 72 hours of continuous operation under load. Until then, velocior is suitable for evaluation and tests, and not for
production data.

| Available | Not yet available |
| --- | --- |
| Producing and consuming, consumer groups, idempotent producers, transactions | **Clusters and replication.** If the server fails, the service stops until it is restarted. If its drive fails, the data is lost |
| Creating, changing and deleting topics and their configuration, and adding partitions without missed records | **Sign-in with OpenID Connect** and an audit log |
| TLS with post-quantum key exchange, sign-in, access rules and roles | **Backup while the server runs.** Stop the server before you copy its data folder |
| Retention by age, size or offset | **Object storage.** All records stay on the disk of the server |
| Metrics for Prometheus with alert rules, and health checks | **Signed binaries.** velocior is built from source |
| Container image and systemd unit, verified by one test | **Queues (share groups)** |
| Copying a running Kafka with one command, and back with MirrorMaker 2 | **Windows and macOS** |
| Kafka Connect, Kafka Streams, Apache Flink, Confluent Schema Registry and Karapace | |
| Compacted topics, which keep the newest record of each key | |

An independent audit has not been carried out.

## Criteria for the release

Version 1.0 is released when all its features are available and every criterion is met. Until then, velocior is not intended for production data.

| Criterion | Required | Reached on 28 December 2026 |
| --- | --- | --- |
| Fault simulation: crashes, power failures and, with several servers, network faults | 10,000 runs without the loss of an acknowledged record | 10,000 runs with one server, no loss: 71,808 crashes with the default setting. 20,000 further runs with a full disk and with a copy of another server |
| Power failures on a physical drive | 100 interruptions of the power supply without the loss of an acknowledged record | Not carried out |
| Continuous operation under load, with terminated processes, full disks and lost connections | 72 hours with constant memory and latency | `tests/endurance/run.sh` carries it out. A run of one hour on a disk of 1 GB, with 57 disturbances and the disk full 15 times, lost none of 7,199,690 records and needed at most 161 MB of memory |
| Compatibility | The client tests of Apache Kafka and librdkafka pass | librdkafka: 92 of 112 tests pass (`tests/librdkafka`). Of the other 20, fifteen need share groups, three expect the offset of a transaction marker, one needs several servers, and one needs settings that change while the server runs. Ten client libraries, Kafka Connect, Kafka Streams and two schema registries work |
| Update | An update to the next version and the return to the previous one, with the same data | `tests/update/run.sh` carries it out. Between two states of the development version it found all 73,100 records and every position of a group, also after the process was terminated. It has to be repeated with the first two released versions |
| Malformed input | 24 hours of fuzzing without a fault | 125.7 million random batches in 10 minutes and 11.6 million random requests in 50 seconds without a fault, after repairs, and 4,045,150 malformed requests in the simulation. `fuzz/run.sh` runs it for any number of hours |
| Performance | On dedicated hardware, velocior is clearly ahead of every other system in throughput, CPU time, memory and latency, with the default setting and with `--confirm system`. No other system is ahead in any measurement | Four systems [measured](BENCHMARKS.md). With the default setting, velocior is ahead in throughput, CPU time and memory under every load. Kafka is ahead with consumers that start late and, at maximum throughput, with the slowest answers. Pulsar, Iggy and AutoMQ are not measured yet |
| Documentation | Installation, configuration, monitoring, backup, recovery, update and storage format | [Installation and update](INSTALL.md), [configuration](CONFIGURATION.md), [monitoring](MONITORING.md), [troubleshooting](TROUBLESHOOTING.md) and the [design document](DESIGN.md) |
| Packages | Signed programs for x86-64 and ARM64, a container image and a list of all components | `packaging/build.sh` builds the programs, the image for both and the list. They are neither signed nor published yet |

## Version 1.0

### One log for all data

velocior writes all topics and partitions to one log. The following features result from this design.

| Feature | Other systems | Status |
| --- | --- | --- |
| One common order: every record and every change of a topic, group or setting has a position in the log | No other system known to us has an order across partitions | In development |
| Consistent backup: a copy of the whole server at one position, during operation | One partition after the other, each at a different time | Planned |
| Point-in-time recovery: the state of the whole server before an error can be read or restored. A restoration is an entry in the log and can be reversed | WarpStream resets a cluster while all its servers are stopped, and the reset cannot be reversed | Planned |

### Operation on one server

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Acknowledged records are on disk | Records are acknowledged when the operating system has them in memory. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) recommends to leave flushing to the system | Available: `bench/lab.sh kill` for a killed server, `tests/simulation` for power failures |
| First answer 31 ms after the first start and 61 ms after a restart, without a format step. Recovery after a crash under load within 0.08 to 0.15 s | 1.7 s after the first start, in addition to the format step, and 1.8 s after a restart. 14.4 to 15.1 s after a crash. [KIP-1262](https://cwiki.apache.org/confluence/x/joE8G) removes the format step, planned for 4.5 | Available: `bench/compare.sh`, `bench/lab.sh kill` |
| 4 MB of memory without load | 400 MB | Available: `bench/compare.sh` |
| Continued operation with a full disk: producers wait, consumers continue, and writing resumes when space is available | With one data folder the server shuts down. [KIP-1201](https://cwiki.apache.org/confluence/x/Nw9JFg) is under discussion | Available: `bench/lab.sh full` |
| A new consumer group reads after 0.65 s, most of which is the start of the client | 3.6 to 4.9 s. By default, the server waits [3 s](https://github.com/apache/kafka/blob/4.4/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorConfig.java) for further members | Available: `bench/lab.sh groups` |
| No missed records when a topic receives more partitions | A group that reads only new records missed 25 of 41 in the same test. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) warns that consumers can miss records. [KIP-1327](https://cwiki.apache.org/confluence/x/KY4mGQ) was withdrawn, [KIP-1282](https://cwiki.apache.org/confluence/x/mIY8G) is under discussion | Available: `bench/lab.sh grow` |
| The position of a consumer group is kept as long as the records after it exist | Positions are deleted seven days after the last member has left. [KIP-1411](https://cwiki.apache.org/confluence/x/XoUmGQ) is under discussion | In development |
| Lag of every group and size of every partition, reported by the server | Requires an additional program. [KIP-999](https://cwiki.apache.org/confluence/x/nwqZE) is a draft, [KIP-1257](https://cwiki.apache.org/confluence/x/MAEXG) is accepted and in no release | Available: `tests/metrics.rs` |
| One size limit for all topics together, which prevents a full disk | Limits per partition only. [KAFKA-1489](https://issues.apache.org/jira/browse/KAFKA-1489), open since 2014 | Available: `tests/connections.rs` |
| Custom labels for topics, for example the owner | [KAFKA-5072](https://issues.apache.org/jira/browse/KAFKA-5072), open since 2017 | Available: `bench/lab.sh labels` |
| Reading old records does not slow down new records | Reads from disk can block a network thread. [KAFKA-7504](https://issues.apache.org/jira/browse/KAFKA-7504), open since 2018 | In development |
| 100,000 partitions on one small server | Each partition has a folder with files that remain open | Planned |

### Several servers

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Copies on several servers: a record is acknowledged when it is on disk on most of them, and another server takes over automatically | Copies since 0.8. By default, the servers acknowledge records that they have in memory | Planned |
| Automatic distribution of the load | The [included tool](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) cannot calculate a plan | Planned |
| Removal of a server with one command | An administrator writes the plan. [KAFKA-1753](https://issues.apache.org/jira/browse/KAFKA-1753), open since 2014 | Planned |
| Return to the previous version after an update | [KIP-1155](https://cwiki.apache.org/confluence/x/sQq9F) is under discussion | Planned |

### Features of Kafka

All features work with existing Kafka clients.

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Transactions, for exactly-once processing | Since 0.11 | Available: `tests/simulation/transactions.rs`, [differences](MIGRATION.md#transactions) |
| Transactions together with a database (two-phase commit) | [KIP-939](https://cwiki.apache.org/confluence/x/qxU0Dw), accepted and in no release | Available: `tests/simulation/two_phase.rs`, [how to use it](MIGRATION.md#transactions-together-with-a-database) |
| Compacted topics, which keep the newest record of each key | Since 0.8.1 | Available: `tests/simulation` |
| Compaction that keeps the newest version, independent of the order of arrival | [KIP-280](https://cwiki.apache.org/confluence/x/AFeHB), accepted and in no release. [KAFKA-7061](https://issues.apache.org/jira/browse/KAFKA-7061), open since 2018 | Available: `tests/simulation`, [settings](CONFIGURATION.md) |
| The new protocol for consumer groups, in which a change of one member does not interrupt the others | Since 4.0 | Available: `tests/groups/run.sh` |
| [Group settings](CONFIGURATION.md#group-settings) change while the server runs. No connection is closed, and an invalid value changes nothing | Since 4.0 | Available: `tests/simulation/group_settings.rs` |
| [Broker settings](CONFIGURATION.md#broker-settings) change while the server runs: the partitions of new topics, automatic creation of topics, the largest batch and the disk budget | The largest batch, since 1.1 | Available: `tests/connections.rs` |
| The other options of the server change while it runs | Some of them, since 1.1 | Planned |
| Members with the old and with the new protocol in one group, so that applications change one after the other | Since 4.0 | Planned |
| Queues (share groups) | Since 4.2 | Planned |
| Queues that keep the order of records with the same key | [KIP-1414](https://cwiki.apache.org/confluence/x/t4bcGw) is a draft | Planned |
| Queues with a longer delay after each failed attempt | [KIP-1395](https://cwiki.apache.org/confluence/x/KgeWGw) is accepted and in no release | Planned |
| A separate topic for records that fail repeatedly | Since 4.4 | Planned |
| [Limits for clients](CONFIGURATION.md#limits-for-clients): quotas for producers, consumers, requests and new partitions | Since 0.9 | Available: `tests/limits/run.sh` |

### Security

Connections can be encrypted, clients can be required to sign in, and access rules say what each of them may do: [Encryption and access](ENCRYPTION.md). Logs are
stored for years, and connections that are recorded today could be decrypted by future quantum computers. The post-quantum key exchange is therefore part of the
encryption from its first version on.

| Feature | Method | Status |
| --- | --- | --- |
| Encryption of connections | TLS 1.3, with the settings that Kafka clients already have | Available: `tests/tls.rs` |
| Post-quantum key exchange | X25519MLKEM768 according to [RFC 10024](https://www.rfc-editor.org/info/rfc10024) is preferred. X25519 remains available for clients without support. [Java 27](https://openjdk.org/jeps/527), [Go 1.24](https://go.dev/doc/go1.24) and [OpenSSL 3.5](https://github.com/openssl/openssl/blob/openssl-3.5/NEWS.md) offer it by default. | Available: `tests/tls.rs` |
| Certificates signed with ML-DSA | For the internal certificates of a company. Public authorities do not issue them yet | Planned |
| Sign-in as in Kafka | SCRAM-SHA-256, SCRAM-SHA-512, PLAIN on encrypted connections, or client certificates | Available: `tests/sign_in.rs` |
| Sign-in with OAUTHBEARER | For companies that manage their users in one place | Planned |
| Access control as in Kafka | The access control lists of Kafka, changed with the tools of Kafka, and roles. A change counts for the next request, also of clients that are connected already | Available: `tests/access` |
| New TLS certificates are used when the file changes | In Kafka, an administrator has to notify the server. [KAFKA-10731](https://issues.apache.org/jira/browse/KAFKA-10731), open since 2020 | Available: `tests/tls.rs` |
| A client without TLS on a TLS port receives a closed connection | With Kafka, Java clients run out of memory. [KAFKA-4090](https://issues.apache.org/jira/browse/KAFKA-4090), open since 2016 | Available: `tests/tls.rs` |
| Replaceable algorithms | Each part of a segment names its algorithm. A new algorithm receives a new number, and existing segments remain readable | Planned |

### Monitoring, updates and packages

| Feature | Method | Status |
| --- | --- | --- |
| Version and controller for the tools of Kafka | `kafka-features.sh` and `kafka-metadata-quorum.sh` receive the same kind of answer as from Kafka 4.4. Verified by `tests/connections.rs` | Available |
| Metrics, health checks and alerts | Reported by the server for Prometheus with `--metrics`, under the names of kafka_exporter where it has them. `/live` and `/ready` for health checks. [Six alert rules](alerts.yml), verified with `promtool test rules tests/alerts.yml` | Available |
| Container image and systemd unit | The image has 40 MB and contains no shell. Image and service run without root privileges, and systemd restarts the service after a fault. Verified by `packaging/test.sh`: the server stops within a second, and a second container returns every record of the first | Available |
| List of connected clients | Name, version, address, encryption and use of each client, in the answer to an administrator | Planned |
| Audit log | Every change is an entry in the log, with its position and its author | Planned |
| Identity of each cluster | Created at the first start and stored in every segment. Clients see it, so two clusters cannot be confused | Available: `tests/connections.rs` |
| Documented storage format | Published with test files. A second, independent reader has to agree with the server in every test run | Planned |
| Updates in both directions | A new version writes the previous format until the administrator changes this setting, so a return remains possible. If a file contains an unknown part, the server stops with a clear message | In development: data in an older format is refused with a message, and [copied from the older version](INSTALL.md#data-in-an-older-format) |
| Reproducible builds | The same source produces identical files. Each release has a list of its components and two signatures, one of them with ML-DSA | In development: identical files and the list are done, the signatures are not |
| ARM as an equivalent platform | Tested and measured like x86 | Planned |

## Migration

The tools for the migration are part of the product. They include the return to the previous system.

| Feature | Method | Status |
| --- | --- | --- |
| Applications of Kafka, Confluent, Redpanda, WarpStream and AutoMQ connect by changing the address | The protocol is the same, so the client library and the code remain unchanged. Tested with ten libraries, among them those for Java, Python, Go, Node.js, .NET and C/C++ | Available: `tests/clients/run.sh` |
| Kafka Connect, Kafka Streams and Confluent Schema Registry work without a change | Tested with their internal topics and after `kill -9` | Available: `tests/tools/run.sh` |
| A running Kafka is copied with one command: `velocior --follow kafka-1:9092` | All topics with their settings, records and offsets, and the exact position of every group. Transactions are copied once they are decided. At the end, velocior states whether anything is missing, and which open transaction it waits for. Tested with Kafka 4.4 and one broker | Available: `tests/follow/run.sh` |
| `--follow` from a source with encryption and authentication, and for selected topics | Until then, MirrorMaker 2 copies from these sources. Part of version 1.0 | Planned |
| Topics, settings and records are copied with the tool of Kafka | MirrorMaker 2, which is part of Kafka, with [this configuration](../bench/move.properties) | Available: `bench/lab.sh move` |
| Return to the previous system: new records are copied back | MirrorMaker 2 with [this configuration](../bench/return.properties) | Available: `bench/lab.sh move` |
| Verification before the decision | The copy is compared batch by batch. The actual traffic can run through both systems, which provides measurements for the workload of the user. Part of version 1.0 | Planned |
| Migration without a common cut-over time | velocior runs in front of the existing system and forwards all writes. One command then reverses the roles: velocior leads and writes every record back until the existing system is switched off | Planned |
| Applications of NATS connect by changing the address: core, JetStream, key-value | The NATS protocol writes to the same log. Streams keep their sequence numbers and consumers their positions. | Planned |
| Applications of Pulsar connect by changing the address | The Pulsar protocol writes to the same log | Planned |
| Applications of RabbitMQ, MQTT, ZeroMQ and Iggy connect by changing the address | One port for each protocol, in the order of demand | Planned |

Applications that communicate through the shared memory of Aeron on one machine need no server, and a server would not make them faster. In this case, velocior
stores the messages and the applications remain unchanged.

## After version 1.0

### Features requested by users of Kafka

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Filtered topics: `orders-eu` contains the records of `orders` with the header `region=eu`, and only these are transferred | [KAFKA-6020](https://issues.apache.org/jira/browse/KAFKA-6020), open since 2017 | Planned |
| Delayed delivery: a header contains the time of delivery | [KIP-1277](https://cwiki.apache.org/confluence/x/0oc8G) is under discussion | Planned |
| Conditional writes for event sourcing: a write succeeds only if no other producer has written before it | [KAFKA-2260](https://issues.apache.org/jira/browse/KAFKA-2260) and [KIP-27](https://cwiki.apache.org/confluence/x/CwydAw), open since 2015 | Planned |
| Rejection of records that do not match the schema | [KIP-940](https://cwiki.apache.org/confluence/x/MRc0Dw) is under discussion | Planned |
| No fixed number of partitions: consumers divide the log among themselves, with unchanged Kafka clients | The number cannot be reduced, and an increase assigns keys to [other partitions](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) | Planned |
| Reduction of the number of partitions | Not possible. [KIP-694](https://cwiki.apache.org/confluence/x/cyvZCQ) is under discussion | Planned |
| A copy in another cluster with identical offsets | [KIP-1279](https://cwiki.apache.org/confluence/x/LYs8G) is accepted and in no release | Planned |
| Several teams on one cluster, each with its own topics and groups | [KIP-1134](https://cwiki.apache.org/confluence/x/eI1EF) is under discussion | Planned |
| A console for the browser in the same program | None included | Planned |
| Native operation on Windows and macOS | Windows is [not well supported](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md). [KAFKA-2170](https://issues.apache.org/jira/browse/KAFKA-2170), open since 2015 | Planned |

### Object storage

| Feature | Apache Kafka | Status |
| --- | --- | --- |
| Topics in object storage without copies on local disks | [KIP-1150](https://cwiki.apache.org/confluence/x/agyWF) is accepted and in no release | Planned |
| Compacted topics in object storage | Excluded from tiered storage. [KIP-1272](https://cwiki.apache.org/confluence/x/bYM8G) is under discussion | Planned |
| Topics that a database can read as tables | [KIP-1008](https://cwiki.apache.org/confluence/x/XBCZE), Parquet inside the files of Kafka, is under discussion | Planned |

### Further protection of data

| Feature | Method | Status |
| --- | --- | --- |
| Post-quantum encryption of records and copies | AES-256, with a key for each topic or customer. Each key is wrapped with X25519 and ML-KEM together. A new wrapping does not change the records | Planned |
| Proof that no record was changed, removed or added | Each segment contains the hash of the previous segment. Checkpoints are signed with Ed25519 and ML-DSA. One chain covers all topics, groups and rights, and every holder of a copy can verify it | Planned |
| Access for AI agents | A server for the Model Context Protocol in the same program, with rights and an entry in the audit log for each request | Planned |

Later: access to the same records through the protocols of Redis, a search engine and Postgres.

## Features other vendors license separately

Some of the planned features will be part of a paid edition of velocior. The available ones are open source. The following features belong to a paid edition or service of another vendor, according to these pages on 27 December 2026:
[Confluent](https://docs.confluent.io/platform/current/installation/license.html), [Redpanda](https://docs.redpanda.com/current/get-started/licensing/overview/),
[AutoMQ](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features), [Synadia](https://www.synadia.com/platform) for NATS and
[Aeron Premium](https://aeron.io/aeron-premium/). Two of them are available in velocior, all others are planned.

| Feature | Licensed by | Implementation in velocior | Planned for |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry with its position and its author | Version 1.0 |
| Restoration of a topic or of the whole server, recovery of deleted topics | Redpanda, WarpStream | Every position can be opened again while its records exist | Version 1.0 |
| Alerts, health, connected clients | Confluent, Redpanda, Synadia, Aeron | The lag of a group is one subtraction | Version 1.0 |
| Encryption of connections | Aeron | TLS, as in Kafka | Available |
| Access by role | Confluent, Redpanda, Synadia, AutoMQ | Rights are entries in the log, and a change takes effect at one position. A query for the rights of an earlier date is planned | Available |
| Automatic distribution of the load | Confluent, Redpanda, AutoMQ | Partition leadership moves without copying data | Version 1.0 |
| Groups from the directory of the company, single sign-on, Kerberos | Redpanda, Synadia, AutoMQ | Sign-in with OIDC is part of version 1.0 | After version 1.0 |
| Encrypted fields, keys from a key service | Confluent, Synadia | One key for each customer. Without it, the records are unreadable in every copy | After version 1.0 |
| Schemas checked by the server, and rights on schemas | Confluent, Redpanda, Synadia | The registry uses the same log, so the valid schema of each record is known | After version 1.0 |
| A console with sign-in and roles | Confluent, Redpanda, Synadia, AutoMQ | Part of the same program, without a separate database | After version 1.0 |
| A second cluster with identical offsets, in both directions | Confluent, Redpanda, AutoMQ | The copy is the same log | After version 1.0 |
| Several regions with a selectable leader | Confluent, Redpanda, AutoMQ | Every server accepts every record, and one copy crosses the zones | After version 1.0 |
| Several teams on one cluster | Confluent | An empty topic has no cost. A team is a prefix with rights and limits | After version 1.0 |
| A standby with automatic takeover | Aeron | Included in the second cluster | After version 1.0 |
| An operator for Kubernetes, Terraform | Confluent, AutoMQ | One program and one volume require few operations | After version 1.0 |
| Old records in object storage | Confluent, Redpanda | A few large files instead of several files for each partition | After version 1.0 |
| Topics in object storage | Confluent, Redpanda, WarpStream | A setting of each topic that can be changed at any time | After version 1.0 |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | After version 1.0 |
| Read-only servers in addition to the cluster | Redpanda | Every server with access to the files can deliver them | After version 1.0 |
| MQTT, HTTP, further connectors | Confluent, Synadia | An additional protocol for the same log | After version 1.0 |
| Builds for FIPS | Confluent, Redpanda, Synadia | | After version 1.0 |

## Known limitation

When the disk is saturated for a long time, the slowest one percent of the acknowledgements takes longer than in Kafka. This is being improved.

## Requests

Please open an issue and link the Kafka issue or proposal. Requests with the most interest receive priority.
