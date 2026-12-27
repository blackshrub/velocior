<picture>
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/wordmark-night.svg">
  <img src="brand/files/wordmark-day.svg" width="240" alt="velocior">
</picture>

# Kafka-compatible event streaming with one log for all partitions

velocior is an open source event streaming server written in Rust. It uses the Kafka protocol, so applications connect after a change of the server address.
All topics and partitions are written to one log, so one flush stores the records of every partition. By default, a record is on disk before it is acknowledged.
At the same constant load, velocior used less than half the CPU time of the next of four other systems. The server is one process without a Java runtime. It needs
4 MB of memory without load and answers 31 milliseconds after its first start.

**Status:** version 1.0, the first release, is in development and intended for production. Until then, velocior is suitable for evaluation, and not for production
data: transactions, encryption, access control and copies on other servers are not available yet. See [project status](#project-status) and the
[criteria for the release](docs/ROADMAP.md#criteria-for-the-release).

[Website](https://velocior.io) · [Performance](#performance) · [Status](#project-status) · [Migration](#migration) · [Evaluation](#evaluation) ·
[Comparison](#comparison-with-ten-systems) · [Architecture](#architecture) · [Roadmap](docs/ROADMAP.md)

## Performance

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/five-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/five-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/five-night.svg">
  <img src="brand/files/five-day.svg" width="100%" alt="CPU time: velocior 10.0 s, Kafka 21.3, Confluent 20.9, NATS 26.5, Redpanda 35.9. Peak memory: velocior 75 MB, Kafka 991, Confluent 998, NATS 210, Redpanda 7,262. Maximum latency: velocior 0.77 ms, Kafka 3.29, Confluent 2.99, NATS 9.84, Redpanda 4.37.">
</picture>

**Conditions.** 300,000 records of 1 KB per second for 20 seconds. One server at a time on the same dedicated machine, rented for this test, with 8 cores and
8 GB of memory for each. The disk was a volume in memory, limited to 500 MB per second for every server, so results on a physical drive will differ. All
servers acknowledged records before they were on disk, as Kafka does by default. For velocior this is the option `--confirm system`. Without it, velocior waits
for the disk. 27 December 2026.

**Result.** Seven loads were measured: constant load, consumers without lag, consumers that start 8 seconds late, small batches, bursts, and maximum throughput
with batches of 128 KB and of 4 KB. velocior used the least CPU time in all seven, at most 54 percent of the next system. In **49 measurements it ranks first in
30 and is equal in 3**, which means a difference below 5 percent. Another system ranks first in 16. By measure, velocior ranks first in 7 of 7 loads for CPU time,
5 for peak memory, 1 for median latency, 5 for the latency of 99 percent of the records, 6 for that of 99.9 percent and 5 for the maximum latency.

**Where other systems are faster.** In 4 of the 49 measurements, velocior ranks last of the five systems. Three of them are the median latency in bursts (9.46 ms,
Redpanda 1.17 ms) and at maximum throughput (20.2 ms with batches of 128 KB, Redpanda 0.84 ms, and 0.53 ms with batches of 4 KB, Redpanda 0.12 ms). The fourth is
the maximum throughput with batches of 4 KB (458 MB per second, NATS 494). Redpanda has the lowest median latency in six of seven loads. Kafka has a lower one than
velocior in five loads, and NATS in three. NATS also starts faster. With batches of 128 KB, Kafka and Confluent write 4 to 5 percent more.

**Not measured yet.** The default setting of velocior, which waits for the disk, against all four systems on this machine. Pulsar, Iggy and AutoMQ.

[All results and individual runs](bench/results/2026-12-27.md) · [Test script](bench/compare.sh)

## Project status

The first release is version 1.0, for production on one server and on several. It has to meet [nine criteria](docs/ROADMAP.md#criteria-for-the-release), among them 10,000 simulated runs without
the loss of an acknowledged record and 72 hours of continuous operation under load. Until then, velocior is suitable for evaluation and tests, and not for
production data.

| Available | Not yet available |
| --- | --- |
| Producing and consuming, consumer groups, idempotent producers | **Clusters and replication.** If the server fails, the service stops until it is restarted |
| Creating, changing and deleting topics and their configuration | **Encryption, authentication, access control.** Operate velocior only in an isolated network |
| Adding partitions without missed records | **Transactions.** Applications that use them cannot move yet |
| Retention by age, size or offset | **Backup while the server runs.** Stop the server before you copy its data folder |
| Metrics for Prometheus with alert rules, and health checks | **Object storage.** All records stay on the disk of the server |
| Container image and systemd unit, verified by one test | **Signed binaries.** velocior is built from source |
| Copying a running Kafka with one command, and back with MirrorMaker 2 | **Compaction.** Compacted topics are accepted and keep every version |
| Kafka Connect, Kafka Streams, Confluent Schema Registry and Karapace | **Queues (share groups), quotas, Windows, macOS** |

An independent audit has not been carried out.

## Migration

Kafka, Confluent, Redpanda, WarpStream and AutoMQ use the Kafka protocol. Applications keep their client library, code, topics and consumer groups. Only the address
of the server changes, and the data is copied while the existing system remains in use.

### Suitability today

| Requirement | Test migration possible today | Wait for version 1.0 |
| --- | --- | --- |
| Servers | One server | Several brokers |
| Network | Isolated network | TLS, SASL or access control lists |
| Processing | At least once, idempotent producers | Transactions, including exactly-once processing in Kafka Streams |
| Topics | Retention by age or size | Compaction that removes old versions of a key |

### Migration in four steps

1. **Copy everything during operation.** Start velocior next to Kafka with the address of one of its brokers. It copies all topics with their configuration, records
   and offsets, and the position of every consumer group. It only reads from Kafka.

   ```sh
   velocior --data /var/lib/velocior --follow kafka-1:9092
   ```

2. **Stop the applications.** The message `caught up` says that all existing records are copied. Then stop the producers and consumers.

3. **Switch.** End velocior with Ctrl+C or `SIGTERM`. It copies the last records and positions, reports `all records are here` and returns the exit code 0. If
   records are missing, it states their number and returns the exit code 1. Then start it without `--follow`.

   ```sh
   velocior --data /var/lib/velocior
   ```

4. **Start the applications with the new address.** One line of their configuration changes. Every consumer group continues at its exact position.

   ```diff
   - bootstrap.servers=kafka-1:9092,kafka-2:9092
   + bootstrap.servers=velocior:9092
   ```

**Verification.** `tests/follow/run.sh` moves a Kafka 4.4 with these steps while applications write and read. In the run of 27 December 2026, all 18,219 records had
the same offset, timestamp, key, value and headers as in Kafka, in every compression and also in a topic with a deleted beginning. One consumer group moved in the
middle of its work: it had read 7,076 records in Kafka and read the remaining 11,217 in velocior, none twice and none missing.

**Return path.** The copy does not change Kafka. To keep Kafka up to date after the switch, start MirrorMaker 2 with [this configuration](bench/return.properties)
before the producers. It copies every new record back, and after a return, consumers can receive some records twice. `bench/lab.sh move` tests this direction.

**Migration with MirrorMaker 2.** `--follow` copies all topics and reads from Kafka 2.5 or later without encryption and authentication. For other sources, or for
selected topics, use MirrorMaker 2, which is part of Kafka, with [this configuration](bench/move.properties). It rounds the positions down: in the test, a
consumer group received 476 of 12,000 records twice. If Kafka has already deleted the beginning of a topic, it counts the offsets of the copy from 0.

**Not yet tested.** Sources with several brokers, transactions or compacted topics.

### Compatibility today

Programs and features of a Kafka installation, tested on 27 December 2026. Rows without a script were checked by hand.

| In use today | Result with velocior | Status |
| --- | --- | --- |
| Java client and nine further client libraries | Work without a change: `tests/clients/run.sh` | Available |
| MirrorMaker 2 | Copies topics, configurations, records and consumer offsets in both directions: `bench/lab.sh move` | Available |
| Kafka Connect 4.4 | All 1,000 lines arrived although the worker was stopped with `kill -9`. About 100 lines arrived twice, because Connect delivers at least once: `tests/tools/run.sh connect` | Available |
| Kafka Streams 4.4 | Counts were correct after the local state had been deleted. Exactly-once processing needs transactions: `tests/tools/run.sh streams` | Available |
| Confluent Schema Registry 8.4, Karapace 6.2 | Schemas were present after a restart with `kill -9`, and an incompatible version was refused | Available |
| Command-line tools of Kafka 4.4 | Manage topics, configurations and consumer groups. `kafka-features.sh` and `kafka-metadata-quorum.sh` show the version 4.4 and the state of the controller | Available |
| kafka_exporter 1.12, kcat 1.7, Kafbat UI 1.5 | Show brokers, topics, consumer groups and records. kafka_exporter reports the lag of each group | Available |
| Compacted topics | Accepted, and every version of a key is kept. Applications work, and the topic only grows. Removing old versions is planned | Planned |
| Transactions, exactly-once processing | Not supported. Applications that use them cannot move yet | Planned |
| TLS | Not supported yet. Part of version 1.0 | In development |
| SASL, client certificates, access control lists | Not supported yet. Part of version 1.0 | Planned |
| Clusters of several brokers | One velocior server takes the place of the cluster | Planned |

### Tested client libraries

Ten client libraries work without a change. [The test](tests/clients/run.sh) writes with every compression, reads as a consumer group, continues at the committed
offset and reads from a point in time. The Java client is tested with the tools of Kafka 4.4.

| Java | Python | Go | Node.js | Rust | .NET |
| --- | --- | --- | --- | --- | --- |
| kafka-clients 4.4 | confluent-kafka 2.16<br>kafka-python 3.0<br>aiokafka 0.15 | franz-go 1.22<br>Sarama 1.62<br>kafka-go 0.4 | kafkajs 2.2 | rdkafka 0.40 | Confluent.Kafka 2.16 |

confluent-kafka, rdkafka and Confluent.Kafka are built on librdkafka. 103 of the tests of librdkafka run against a server, and velocior passes 94 of them. The other
nine need compaction, transactions, access control or share groups, [listed by name](tests/librdkafka/missing.txt). Kafka 4.4 passes 97 in the same setup.

### Migration by current system

Applications of NATS, Pulsar and the other systems in this table need a Kafka client today. Support for their protocols is planned. All protocols will use the
same log, so that applications can move one at a time.

| Current system | Change in applications | Status |
| --- | --- | --- |
| **Kafka, Confluent, Redpanda, WarpStream, AutoMQ** | Address: `velocior:9092` | Available |
| **NATS**, including JetStream and key-value | Address: `nats://velocior:4222` | Planned |
| **Pulsar** | Address: `pulsar://velocior:6650` | Planned |
| **RabbitMQ, MQTT, ZeroMQ, Iggy** | Address, with a port for each protocol | Planned |
| **Aeron** | No change. Aeron carries the messages between programs on one machine, and velocior stores them | Planned |

[Migration in the roadmap](docs/ROADMAP.md#migration)

## Evaluation

**Requirements.** Linux, Git and Rust 1.93 or later. The build takes about two minutes on 8 cores. Binaries and images are not published yet.

```sh
git clone https://github.com/blackshrub/velocior
cd velocior
cargo build --release
target/release/velocior
```

**Container.** `docker compose -f packaging/compose.yml up -d` builds an image of 40 MB and starts the server on `localhost:9092`. The image contains no shell, and
the server runs without root privileges.

**Service.** [packaging/velocior.service](packaging/velocior.service) is a unit for systemd. The service has no privileges and sees only its own data folder, and
systemd restarts it after a fault. `packaging/test.sh` verifies the image and the unit.

The server listens on port 9092 and stores its data in `./data`. Test it with the tools that come with Kafka:

```sh
echo "hello" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic greetings
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic greetings --from-beginning
```

**Suggested evaluation.**

1. **Copy one topic** from the existing system with [this configuration](bench/move.properties).
2. **Connect one consumer group** to velocior and compare its results with those of the existing system.
3. **End the process under load** with `kill -9`, start it again and compare the records. `bench/lab.sh kill` does this automatically.
4. **Measure the actual workload** on the intended hardware, with and without `--confirm system`.

`velocior --help` lists all options. `--confirm system` acknowledges records before they are on disk, as Kafka does by default. The published benchmarks use this
option. `--partitions 6` gives a new topic six partitions if the client names no number. The default is one, as in Kafka. With `--auto-create no`, a topic exists only
after somebody has created it.

**Monitoring.** With `--metrics 127.0.0.1:9308`, the server reports its state to Prometheus at `/metrics`: the lag of every consumer group, the offsets of every
partition, throughput, connections and free disk space. Groups and partitions have the metric names of kafka_exporter, so dashboards made for it can be used. `/live`
and `/ready` answer health checks. [Six alert rules](docs/alerts.yml) state the cause and what to do. The address needs no access from outside: the metrics have no
authentication. [docs/MONITORING.md](docs/MONITORING.md) explains what to watch, every metric and every alert.

## Comparison with ten systems

The table names one documented limitation of each system, with its source, and the corresponding property of velocior. Where the vendor documents an option that
removes the limitation, the table names it. It is not a complete comparison: what velocior does not offer yet is listed under [project status](#project-status).
Sources accessed on 27 December 2026.

| System | Documented limitation | velocior |
| --- | --- | --- |
| **Apache Kafka** 4.4 | By default, records are acknowledged before they are on disk, and copies on other servers protect against data loss. The documentation recommends the default settings, ["which disable application fsync entirely"](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md). The option [`flush.messages=1`](https://github.com/apache/kafka/blob/4.4/clients/src/main/java/org/apache/kafka/common/config/TopicConfig.java#L58) flushes after every message | Records are on disk before they are acknowledged. Copies on other servers are planned |
| **Confluent Platform** 8.4 | Role-based access, audit logs, tiered storage and cluster linking belong to the [Enterprise licence](https://docs.confluent.io/platform/current/installation/license.html), a paid subscription in production. The developer licence is free for one broker per cluster outside production | One edition without a licence key. These features are planned |
| **Redpanda** 26.3 | The Community Edition is free for [up to 50 cores per organization](https://docs.redpanda.com/current/get-started/licensing/overview/). More cores and the enterprise features need a paid licence. The [public repository](https://github.com/redpanda-data/redpanda) was archived on 12 November 2026, and its last release is 26.2.2 | Apache License 2.0 for any number of cores |
| **NATS JetStream** 2.15 | By default, records are flushed [every 2 minutes](https://docs.nats.io/learn/clustering/replication-and-r3) and acknowledged before that. In a [Jepsen test of version 2.12.1](https://jepsen.io/analyses/nats-2.12.1) with this default, simulated power failures lost 131,418 of 930,005 messages. The option [`sync_interval: always`](https://docs.nats.io/reference/config/jetstream) flushes before the acknowledgement, "at the cost of the slowest writes" | Records are on disk before they are acknowledged. Every test run includes simulated power failures |
| **Apache Pulsar** 5.0 | A cluster consists of brokers, bookies and a metadata store. The documentation recommends ["at least 6 Linux machines or VMs"](https://pulsar.apache.org/docs/5.0.x/deploy-bare-metal/). [Standalone mode](https://pulsar.apache.org/docs/5.0.x/getting-started-standalone/) runs everything in one process, for "local development and testing" | One server process without a separate metadata store. Clusters are planned |
| **Apache Iggy** 0.10 | By default, one server can acknowledge messages that ["exist only in the server process's memory"](https://github.com/apache/iggy-website/blob/main/content/docs-0.10/server/durability.mdx). The topic option `durability=persisted` waits for stable storage | Acknowledged records survive the end of the process |
| **WarpStream** | Depends on the vendor's cloud. Without the connection, agents ["reject the Produce request by default"](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/ripcord). The option Ripcord accepts these requests. Consumers remain unavailable, and idempotent producers and transactions do not work with it | No external service |
| **AutoMQ** 1.7 | The open source edition writes to object storage with ["P99 600+ milliseconds"](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features). Storage with lower latency belongs to the commercial edition | Acknowledgement from the local disk |
| **Aeron** 1.54 | By default, the archive leaves the disk to the operating system, ["which may mean some data loss in the event of a power failure"](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/src/main/java/io/aeron/archive/Archive.java). The option [`aeron.archive.file.sync.level=1`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/README.md) forces the data to disk | Records are on disk before they are acknowledged |
| **ZeroMQ** 4.3 | Does not store messages. A full queue leads to ["blocking or dropping sent messages"](https://github.com/zeromq/libzmq/blob/v4.3.5/doc/zmq_setsockopt.txt), depending on the socket type | Records are stored and can be read again |

### Planned features that other vendors license separately

velocior has one edition. The following features belong to commercial editions of other vendors. They are planned for velocior under the Apache License 2.0. None
is available yet.

| Feature | Commercial edition | Approach in velocior | Planned for |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry in the log, with its position and its author | Version 1.0 |
| Point-in-time recovery | Redpanda, WarpStream | One order for all topics, so any position can be restored | Version 1.0 |
| Role-based access and OpenID Connect | Confluent, Redpanda, Synadia, AutoMQ | Permissions are entries in the log and take effect everywhere at the same position | Version 1.0 |
| Field encryption and erasure of personal data | Confluent | One key per customer. When the key is deleted, the records are unreadable in every copy | After version 1.0 |
| Web console | Confluent, Redpanda, Synadia, AutoMQ | Part of the server, without a separate database | After version 1.0 |
| Second cluster with identical offsets | Confluent, Redpanda, AutoMQ | The copy is the same log, so offsets are not translated | After version 1.0 |
| Automatic load balancing | Confluent, Redpanda, AutoMQ | Partition leadership moves without copying data | Version 1.0 |
| Object storage for older records | Confluent, Redpanda | A few large files instead of several per partition, including compacted topics | After version 1.0 |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | After version 1.0 |

The [roadmap](docs/ROADMAP.md) contains the complete list with sources.

## Architecture

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/logs-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/logs-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/logs-night.svg">
  <img src="brand/files/logs-day.svg" width="100%" alt="Kafka keeps a log for every partition: six partitions, six files to flush. velocior keeps one log for all of them: six partitions, one file to flush.">
</picture>

In Kafka, each partition is a log of its own with its own files. Every partition has to be planned, moved and flushed separately, and there is no order across
partitions. velocior writes all partitions to one log and sorts the records into segments afterwards. The numbers in the picture are positions in this log. Kafka
clients still receive consecutive offsets for each partition.

| Property | Status |
| --- | --- |
| **One flush for all partitions.** Acknowledgement from disk is therefore the default. With both servers set to flush before they acknowledge, velocior wrote 473 MB per second and Kafka 43 (26 December 2026, shared server) | Available |
| **Fast recovery.** After a crash under load, velocior answered within 0.08 to 0.15 s and Kafka within 14.4 to 15.1 s (26 December 2026, shared server) | Available |
| **New partitions without missed records.** When partitions were added, a Kafka consumer group with `auto.offset.reset=latest` missed 25 of 41 records. With velocior it received all of them | Available |
| **One order across all topics, groups and configurations.** Every change has a position in the log | In development |
| **Consistent backup.** A copy of the whole server at one position, during operation | Planned |
| **Point-in-time recovery.** The state of the whole server before an error can be read or restored. A restoration can be reversed | Planned |
| **No fixed number of partitions.** Consumers divide the log among themselves | Planned |

[Design document](docs/DESIGN.md)

## Reliability

velocior runs on one server today. If the server fails, the service stops until it is restarted. If its drive fails, the data is lost. Copies on several servers
are part of version 1.0 and not available yet. The following tests verify that an acknowledged record is still present after a crash or a power failure.

- **Fault simulation.** Before every change, the server code runs on a simulated disk. The seed of a run determines when the power fails, which sectors of a
  write survive and in which order threads continue. Afterwards every acknowledged record must be present once and in order. The 200 runs of 27 December 2026
  contained 2,490 crashes, 34,242 batches, 6,981 committed consumer offsets and 79,244 malformed requests. No acknowledged record was lost.
  `SEED=117 cargo test --test simulation` repeats run 117.
- **Termination under load.** `bench/lab.sh kill` kills the server process twice under load and compares every acknowledged record.
- **Full disk.** Producers wait, consumers continue, and operation resumes when space is available: `bench/lab.sh full`.

## Security

velocior has no encryption, authentication or access control yet. Operate it only in an isolated network. The features in this table are in development or
planned. Logs are stored for years, so the encryption also has to remain secure when quantum computers become available.

| Feature | Status |
| --- | --- |
| **Encryption of connections.** TLS as in Kafka. Part of version 1.0 | In development |
| **Post-quantum key exchange.** X25519 combined with ML-KEM according to [RFC 10024](https://www.rfc-editor.org/info/rfc10024). Java 27, Go 1.24 and OpenSSL 3.5 support it by default, so clients need no change. Part of version 1.0 | In development |
| **Authentication and access control.** SASL, client certificates and access by role. Part of version 1.0 | Planned |
| **Encryption at rest.** AES-256 for records. Each key is protected with X25519 and with ML-KEM. After version 1.0 | Planned |
| **Proof of integrity.** Each segment contains the hash of the previous one, and an ML-DSA signature closes the chain. One log needs one chain for all topics. After version 1.0 | Planned |
| **Documented storage format.** Published specification and test files, and a second independent reader that is checked in every test run. Part of version 1.0 | Planned |

## Documentation

- [Installation](docs/INSTALL.md)
- [Configuration](docs/CONFIGURATION.md)
- [Monitoring](docs/MONITORING.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)
- [Design](docs/DESIGN.md)
- [Roadmap](docs/ROADMAP.md)
- [Benchmarks and tests](bench)
- [Brand guide](brand/README.md)
- [Reporting a vulnerability](SECURITY.md)

*Velocior* is Latin for "faster" and is pronounced veh-LOH-see-or.

## Licence

[Apache License 2.0](LICENSE), for all features and any number of cores.

Kafka, Pulsar and Iggy are trademarks of the Apache Software Foundation. All other names belong to their respective owners. velocior is not affiliated with
any of them.
