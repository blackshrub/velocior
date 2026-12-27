<picture>
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/wordmark-night.svg">
  <img src="brand/files/wordmark-day.svg" width="240" alt="velocior">
</picture>

# Kafka-compatible event streaming with one log for all partitions

velocior is an open source event streaming server written in Rust. It uses the Kafka protocol, so applications connect after a change of the server address.
All topics and partitions are written to one log. By default, a record is on disk before it is acknowledged. The server is one process without a Java runtime.
It needs 4 MB of memory without load and answers 31 milliseconds after its first start.

**Status:** pre-release for one server. Not intended for production data yet. Transactions, encryption and access control are not available
yet. See [project status](#project-status).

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
30 and is equal in 3**, which means a difference below 5 percent. Another system ranks first in 16.

**Where other systems are faster.** Redpanda has the lowest median latency in six of seven loads: 0.29 ms against 0.32 ms at constant load, and 0.84 ms against
20.17 ms at maximum throughput with batches of 128 KB. The median latency of Kafka is also lower than that of velocior in five of seven loads. At maximum
throughput, Kafka and Confluent write 4 to 5 percent more with batches of 128 KB, and NATS writes 8 percent more with batches of 4 KB. NATS answers 26 ms after its
first start and velocior 31 ms. Pulsar, Iggy and AutoMQ have not been measured yet.

[All results and individual runs](bench/results/2026-12-27.md) · [Test script](bench/compare.sh)

## Project status

There is no release yet. velocior is suitable for evaluation and tests, and not for production data.

| Available | Not yet available |
| --- | --- |
| Producing and consuming, consumer groups, idempotent producers | **Clusters and replication.** If the server fails, the service stops until it is restarted |
| Creating, changing and deleting topics and their configuration | **Encryption, authentication, access control.** Operate velocior only in an isolated network |
| Adding partitions without missed records | **Transactions.** Applications that use them cannot move yet |
| Retention by age, size or offset | **Metrics of the server.** kafka_exporter and the tools of Kafka show the lag of consumer groups |
| Copying topics from and to Kafka with MirrorMaker 2 | **Compaction.** Compacted topics are accepted and keep every version |
| Kafka Connect, Kafka Streams, Confluent Schema Registry and Karapace | **Queues (share groups), quotas, Windows, macOS** |

An independent audit has not been carried out.

## Migration

Kafka, Confluent, Redpanda, WarpStream and AutoMQ use the Kafka protocol. Applications keep their client library, code, topics and consumer groups. One line of
the configuration changes:

```diff
- bootstrap.servers=kafka-1:9092,kafka-2:9092
+ bootstrap.servers=velocior:9092
```

**Current restrictions.** Applications that need transactions, encryption or authentication cannot move yet. A Kafka cluster with several
brokers becomes one velocior server, because replication is not available yet.

1. **Install velocior next to the existing system.** The existing system is not changed.
2. **Copy the data during operation.** MirrorMaker 2, which is part of Kafka, copies topics, configurations and records with
   [this configuration](bench/move.properties). It only reads from the existing system.
3. **Change the address of each application,** consumers first and producers afterwards. MirrorMaker 2 rounds consumer offsets down, so a consumer can receive
   some records twice.
4. **Switch off the previous system** when no application uses it any more. Until then the same configuration with exchanged addresses copies new records back,
   so that a return remains possible.

**Verification.** 23,000 records were copied from Kafka 4.4 and compared. Offset, timestamp, key, header and value were identical. After 1,000 further records
had been written to velocior and copied back, both systems held the same 24,000 records. `bench/lab.sh move` repeats this test.

**In development.** `velocior --follow kafka-1:9092` copies without an additional tool and keeps the exact position of every consumer group.

### Compatibility today

Programs and features of a Kafka installation, tested on 27 December 2026. Rows without a script were checked by hand.

| In use today | Result with velocior | Status |
| --- | --- | --- |
| Java client and nine further client libraries | Work without a change: `tests/clients/run.sh` | Available |
| MirrorMaker 2 | Copies topics, configurations and records in both directions: `bench/lab.sh move` | Available |
| Kafka Connect 4.4 | All 1,000 lines arrived although the worker was stopped with `kill -9`. About 100 lines arrived twice, because Connect delivers at least once: `tests/tools/run.sh connect` | Available |
| Kafka Streams 4.4 | Counts were correct after the local state had been deleted. Exactly-once processing needs transactions: `tests/tools/run.sh streams` | Available |
| Confluent Schema Registry 8.4, Karapace 6.2 | Schemas were present after a restart with `kill -9`, and an incompatible version was refused | Available |
| kafka_exporter 1.12, kcat 1.7, Kafbat UI 1.5 | Show brokers, topics, consumer groups and records. kafka_exporter reports the lag of each group | Available |
| Compacted topics | Accepted, and every version of a key is kept. Applications work, and the topic only grows. Removing old versions is planned | Planned |
| Transactions, exactly-once processing | Not supported. Applications that use them cannot move yet | Planned |
| TLS | Not supported. The first release will contain it | In development |
| SASL, client certificates, access control lists | Not supported. The second release will contain them | Planned |
| Clusters of several brokers | One velocior server takes the place of the cluster | Planned |

### Tested client libraries

Ten client libraries work without a change. [The test](tests/clients/run.sh) writes with every compression, reads as a consumer group, continues at the committed
offset and reads from a point in time. The Java client is tested with the tools of Kafka 4.4.

| Java | Python | Go | Node.js | Rust | .NET |
| --- | --- | --- | --- | --- | --- |
| kafka-clients 4.4 | confluent-kafka 2.16<br>kafka-python 3.0<br>aiokafka 0.15 | franz-go 1.22<br>Sarama 1.62<br>kafka-go 0.4 | kafkajs 2.2 | rdkafka 0.40 | Confluent.Kafka 2.16 |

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

**Requirements.** Linux, Git and Rust 1.93 or later. The build takes about two minutes on 8 cores. No binary or container image is available yet.

```sh
git clone https://github.com/blackshrub/velocior
cd velocior
cargo build --release
target/release/velocior
```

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
option.

## Comparison with ten systems

The table names one documented limitation of each system, with its source, and the corresponding property of velocior. It is not a complete comparison: what
velocior does not offer yet is listed under [project status](#project-status). Sources accessed on 27 December 2026.

| System | Documented limitation | velocior |
| --- | --- | --- |
| **Apache Kafka** 4.4 | Records are acknowledged before they are on disk. Protection against data loss comes from copies on other servers. The documentation recommends to ["disable application fsync entirely"](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) | Records are on disk before they are acknowledged. Copies on other servers are planned |
| **Confluent Platform** 8.4 | Role-based access, audit logs, tiered storage and cluster linking [require a licence key](https://docs.confluent.io/platform/current/installation/license.html) | One edition without a licence key. These features are planned |
| **Redpanda** 26.3 | Free for [up to 50 cores per organization](https://docs.redpanda.com/current/get-started/licensing/overview/). The [public repository](https://github.com/redpanda-data/redpanda) is archived | Apache License 2.0 for any number of cores |
| **NATS JetStream** 2.15 | Flushes [every 2 minutes](https://docs.nats.io/learn/clustering/replication-and-r3) by default and acknowledges before that. In a [Jepsen test of version 2.12.1](https://jepsen.io/analyses/nats-2.12.1), simulated power failures lost 131,418 of 930,005 messages. The default is [the same in 2.15](https://github.com/nats-io/nats-server/blob/v2.15.4/server/filestore.go#L343) | Records are on disk before they are acknowledged. Every test run includes simulated power failures |
| **Apache Pulsar** 5.0 | A cluster consists of brokers, bookies and a metadata store. The documentation requires ["at least 6 Linux machines or VMs"](https://pulsar.apache.org/docs/5.0.x/deploy-bare-metal/) | One server process without a separate metadata store. Clusters are planned |
| **Apache Iggy** 0.10 | With the default settings of one server, acknowledged messages can ["exist only in the server process's memory"](https://github.com/apache/iggy-website/blob/main/content/docs-0.10/server/durability.mdx) | Acknowledged records survive the end of the process |
| **WarpStream** | Depends on the vendor's cloud. Without the connection, agents ["reject the Produce request by default"](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/ripcord) | No external service |
| **AutoMQ** 1.7 | The open source edition writes to object storage with ["P99 600+ milliseconds"](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features). Faster storage is part of the commercial edition | Acknowledgement from the local disk |
| **Aeron** 1.54 | The archive leaves the disk to the operating system, ["which may mean some data loss in the event of a power failure"](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/src/main/java/io/aeron/archive/Archive.java) | Records are on disk before they are acknowledged |
| **ZeroMQ** 4.3 | Does not store messages. A full queue leads to ["blocking or dropping sent messages"](https://github.com/zeromq/libzmq/blob/v4.3.5/doc/zmq_setsockopt.txt) | Records are stored and can be read again |

### Planned features that other vendors license separately

velocior has one edition. The following features belong to commercial editions of other vendors. They are planned for velocior under the Apache License 2.0. None
is available yet.

| Feature | Commercial edition | Approach in velocior | Release |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry in the log, with its position and its author | First |
| Point-in-time recovery | Redpanda, WarpStream | One order for all topics, so any position can be restored | First |
| Role-based access and OpenID Connect | Confluent, Redpanda, Synadia, AutoMQ | Permissions are entries in the log and take effect everywhere at the same position | Second |
| Field encryption and erasure of personal data | Confluent | One key per customer. When the key is deleted, the records are unreadable in every copy | Second |
| Web console | Confluent, Redpanda, Synadia, AutoMQ | Part of the server, without a separate database | Second |
| Second cluster with identical offsets | Confluent, Redpanda, AutoMQ | The copy is the same log, so offsets are not translated | Third |
| Automatic load balancing | Confluent, Redpanda, AutoMQ | Partition leadership moves without copying data | Third |
| Object storage for older records | Confluent, Redpanda | A few large files instead of several per partition, including compacted topics | Fourth |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | Fourth |

The [roadmap](docs/ROADMAP.md) contains the complete list with sources and the content of each release.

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
are planned for the third release. The following tests verify that an acknowledged record is still present after a crash or a power failure.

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
| **Encryption of connections.** TLS as in Kafka, in the first release | In development |
| **Post-quantum key exchange.** X25519 combined with ML-KEM according to [RFC 10024](https://www.rfc-editor.org/info/rfc10024). Java 27, Go 1.24 and OpenSSL 3.5 support it by default, so clients need no change. First release | In development |
| **Authentication and access control.** SASL, client certificates and access by role, in the second release | Planned |
| **Encryption at rest.** AES-256 for records. Each key is protected with X25519 and with ML-KEM. Second release | Planned |
| **Proof of integrity.** Each segment contains the hash of the previous one, and an ML-DSA signature closes the chain. One log needs one chain for all topics. Second release | Planned |
| **Documented storage format.** Published specification and test files, and a second independent reader that is checked in every test run. First release | Planned |

## Documentation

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
