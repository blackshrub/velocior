<picture>
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/wordmark-night.svg">
  <img src="brand/files/wordmark-day.svg" width="240" alt="velocior">
</picture>

# Kafka-compatible event streaming with one log for all partitions

velocior is an open source event streaming server written in Rust. It uses the Kafka protocol, so existing applications connect to it by changing the address.
All topics and partitions are written to one log, and a record is on disk before it is confirmed. The server is one program without a Java runtime. It needs
4 MB of memory at rest and answers 31 milliseconds after its first start.

**Status:** pre-release for one server. Not intended for production data yet. See [project status](#project-status).

[Website](https://velocior.io) · [Performance](#performance) · [Migration](#migration) · [Comparison](#comparison-with-other-systems) ·
[Architecture](#architecture) · [Roadmap](docs/ROADMAP.md) · [Apache License 2.0](LICENSE)

## Performance

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/five-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/five-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/five-night.svg">
  <img src="brand/files/five-day.svg" width="100%" alt="Processor time: velocior 10.0 s, Kafka 21.3, Confluent 20.9, NATS 26.5, Redpanda 35.9. Memory: velocior 75 MB, Kafka 991, Confluent 998, NATS 210, Redpanda 7,262. Longest wait: velocior 0.77 ms, Kafka 3.29, Confluent 2.99, NATS 9.84, Redpanda 4.37.">
</picture>

**Conditions.** 300,000 records of 1 KB per second for 20 seconds. One server at a time on the same rented machine, with 8 cores and 8 GB of memory for each.
All servers confirmed records before they were on disk, which is the default of Kafka (velocior with `--confirm system`). 27 December 2026.

**Result.** Seven loads were measured: a steady stream, current consumers, late consumers, small batches, bursts, and full speed with batches of 128 KB and of
4 KB. velocior used the least processor time in all seven, at most 54 percent of the next system. It ranks first in **32 of 49 measurements**.

**Where other systems are faster.** Redpanda confirms half of the records within 0.29 ms and velocior within 0.32 ms. At full speed this difference is larger.
When the disk is the limit, Kafka and Confluent write 4 percent more. With batches of 4 KB, NATS writes 8 percent more. Pulsar, Iggy and AutoMQ have not been
measured yet.

[All results and individual runs](bench/results/2026-12-27.md) · [Test script](bench/compare.sh)

## Migration

Kafka, Confluent, Redpanda, WarpStream and AutoMQ use the Kafka protocol. Applications keep their client library, code, topics and consumer groups. The
configuration changes in one line:

```diff
- bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092
+ bootstrap.servers=velocior:9092
```

1. **Install velocior next to the existing system.** The existing system is not changed.
2. **Copy the data during operation.** MirrorMaker 2, which is part of Kafka, copies topics, settings and records with [this configuration](bench/move.properties).
   It only reads from the existing system.
3. **Change the address of each application,** consumers first and producers afterwards. MirrorMaker 2 rounds consumer positions down, so a consumer can receive
   some records twice.
4. **Switch off the previous system** when no application uses it any more. Until then the same configuration with exchanged addresses copies new records back,
   so that a return remains possible.

**Verification.** 23,000 records were copied from Kafka 4.4 and compared. Offset, timestamp, key, header and value were identical. After 1,000 further records
had been written to velocior and copied back, both systems held the same 24,000 records. `bench/lab.sh move` repeats this test.

**Tested client libraries.** Ten libraries work without a change. [The test](tests/clients/run.sh) writes with every compression, reads as a consumer group,
continues at the confirmed position and reads from a point in time. The Java client is tested with the tools of Kafka 4.4.

| Java | Python | Go | Node.js | Rust | .NET |
| --- | --- | --- | --- | --- | --- |
| kafka-clients 4.4 | confluent-kafka 2.16<br>kafka-python 3.0<br>aiokafka 0.15 | franz-go 1.22<br>Sarama 1.62<br>kafka-go 0.4 | kafkajs 2.2 | rdkafka 0.40 | Confluent.Kafka 2.16 |

**Restrictions.** Applications that need transactions, compacted topics or encryption cannot move yet. The next step is `velocior --follow kafka-1:9092`, which
copies without an additional tool and keeps the exact position of every group.

While velocior follows, a position is copied as soon as the records before it are stored. A normal stop (`SIGTERM`) copies the last positions before the
process ends. Two rules apply: a group that has members in velocior is not changed any more, and a group that is deleted in the source remains in velocior.

**Systems with other protocols.** Applications of NATS, Pulsar and the other systems in this table need a Kafka client today. Support for their protocols is
planned. All protocols will use the same log, so that applications can move one at a time.

| Current system | Change in applications | Status |
| --- | --- | --- |
| **Kafka, Confluent, Redpanda, WarpStream, AutoMQ** | Address: `velocior:9092` | Available |
| **NATS**, including JetStream and key-value | Address: `nats://velocior:4222` | Planned |
| **Pulsar** | Address: `pulsar://velocior:6650` | Planned |
| **RabbitMQ, MQTT, ZeroMQ, Iggy** | Address, with a port for each protocol | Planned |
| **Aeron** | None for programs that share memory on one machine. velocior stores what they send | Planned |

[Migration in the roadmap](docs/ROADMAP.md#migration)

## Comparison with other systems

One documented limitation of each system, with its source, and the corresponding property of velocior. Read on 27 December 2026.

| System | Documented limitation | velocior |
| --- | --- | --- |
| **Apache Kafka** 4.4 | Records are confirmed before they are on disk. The documentation recommends to ["disable application fsync entirely"](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) | Records are confirmed when they are on disk |
| **Confluent Platform** 8.4 | Role-based access, audit logs, tiered storage and cluster linking [require a licence key](https://docs.confluent.io/platform/current/installation/license.html) | One edition without a licence key |
| **Redpanda** 26.3 | Free for [up to 50 cores per organization](https://docs.redpanda.com/current/get-started/licensing/overview/). The [public repository](https://github.com/redpanda-data/redpanda) is archived | Apache License 2.0 for any number of cores |
| **NATS JetStream** 2.15 | Confirms before it flushes, [every 2 minutes](https://docs.nats.io/learn/clustering/replication-and-r3) by default. Simulated power failures [lost 131,418 of 930,005 messages](https://jepsen.io/analyses/nats-2.12.1) | Records are confirmed when they are on disk. Every test run includes power failures |
| **Apache Pulsar** 5.0 | Brokers, bookies and a metadata store on ["at least 6 Linux machines"](https://pulsar.apache.org/docs/next/deploy-bare-metal/) | One program |
| **Apache Iggy** 0.10 | With the default settings of one server, confirmed messages can ["exist only in the server process's memory"](https://github.com/apache/iggy-website/blob/main/content/docs-0.10/server/durability.mdx) | Confirmed records survive the end of the process |
| **WarpStream** | Depends on the vendor's cloud. Without the connection, agents ["reject the Produce request by default"](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/ripcord) | No external service |
| **AutoMQ** 1.7 | The open source edition writes to object storage with ["P99 600+ milliseconds"](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features). Faster storage is part of the commercial edition | Confirmation from local disk |
| **Aeron** 1.54 | The archive leaves the disk to the operating system, ["which may mean some data loss in the event of a power failure"](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/src/main/java/io/aeron/archive/Archive.java) | Records are confirmed when they are on disk |
| **ZeroMQ** 4.3 | Does not store messages. A full queue leads to ["blocking or dropping sent messages"](https://github.com/zeromq/libzmq/blob/v4.3.5/doc/zmq_setsockopt.txt) | Records are stored and can be read again |

## Architecture

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/logs-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/logs-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/logs-night.svg">
  <img src="brand/files/logs-day.svg" width="100%" alt="Kafka keeps a log for every partition: six partitions, six files to flush. velocior keeps one log for all of them: six partitions, one file to flush.">
</picture>

In Kafka, each partition is a log of its own with its own files. Every partition has to be planned, moved and flushed separately, and there is no order across
partitions. velocior writes all partitions to one log and sorts the records into segments afterwards.

| Property | Status |
| --- | --- |
| **One flush for all partitions.** Confirmation from disk is therefore the default. With both servers set to flush before they confirm, velocior wrote 473 MB per second and Kafka 43 (26 December 2026, shared server) | Available |
| **Fast recovery.** After a crash under load, velocior answered within 0.08 to 0.15 s and Kafka within 14.4 to 15.1 s (26 December 2026, shared server) | Available |
| **New partitions without missed records.** When a topic grew, a Kafka group that reads only new records missed 25 of 41. With velocior it received all of them | Available |
| **One order across all topics, groups and settings.** Every change has a position in the log | In development |
| **Consistent backup.** A copy of the whole server at one position, during operation | Planned |
| **Point-in-time recovery.** The state of the whole server before an error can be read or restored. A restoration can be reversed | Planned |
| **No fixed number of partitions.** Consumers divide the log among themselves | Planned |

[Design document](docs/DESIGN.md)

## Functions other vendors license separately

velocior has one edition. The following functions belong to commercial editions elsewhere. Here they are developed under the Apache License 2.0.

| Function | Commercial edition | Approach in velocior | Status |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry in the log, with its position and its author | Planned |
| Point-in-time recovery | Redpanda, WarpStream | One order for all topics, so any position can be restored | Planned |
| Second cluster with identical offsets | Confluent, Redpanda, AutoMQ | The copy is the same log, so offsets are not translated | Planned |
| Automatic load balancing | Confluent, Redpanda, AutoMQ | The leading role moves without moving data | Planned |
| Object storage for older records | Confluent, Redpanda | A few large files instead of several per partition, including compacted topics | Planned |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | Planned |
| Role-based access and OpenID Connect | Confluent, Redpanda, Synadia, AutoMQ | Permissions are entries in the log and take effect everywhere at the same position | Planned |
| Field encryption and erasure of personal data | Confluent | One key per customer. When the key is deleted, the records are unreadable in every copy | Planned |
| Web console | Confluent, Redpanda, Synadia, AutoMQ | Part of the server, without a separate database | Planned |

The [roadmap](docs/ROADMAP.md) contains the complete list and the order of the work.

## Long-term security

| Function | Status |
| --- | --- |
| **Post-quantum key exchange.** X25519 combined with ML-KEM according to [RFC 10024](https://www.rfc-editor.org/info/rfc10024). Java 27, Go 1.24 and OpenSSL 3.5 support it by default, so clients need no change | In development |
| **Encryption at rest.** AES-256 for records. Each key is protected with X25519 and with ML-KEM | Planned |
| **Proof of integrity.** Each segment contains the hash of the previous one, and an ML-DSA signature closes the chain. One log needs one chain for all topics | Planned |
| **Documented storage format.** Published specification and test files, and a second independent reader that is checked in every test run | Planned |

## Evaluation

velocior is built from source on Linux with a current version of Rust. It is tested with Rust 1.97.

```sh
cargo build --release
target/release/velocior
```

The server listens on port 9092 and stores its data in `./data`. Test it with the tools that come with Kafka:

```sh
echo "hello" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic greetings
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic greetings --from-beginning
```

`velocior --help` lists all options. `--confirm system` selects the durability that Kafka has by default.

## Reliability testing

- **Fault simulation.** Before every change, the server code runs on a simulated disk. One number determines when the power fails, which sectors of a write
  survive and in which order threads continue. Afterwards every confirmed record must be present once and in order. The 200 runs of 27 December 2026 contained
  2,490 crashes, 34,242 batches, 6,981 confirmed consumer positions and 79,244 malformed requests. No confirmed record was lost.
  `SEED=69 cargo test --test simulation` repeats run 69.
- **Termination under load.** `bench/lab.sh kill` ends the server process twice under load and compares every confirmed record.
- **Full disk.** Producers wait, consumers continue, and operation resumes when space is available: `bench/lab.sh full`.

## Project status

| Available | Not yet available |
| --- | --- |
| Producing and consuming, consumer groups, idempotent producers | Operation with more than one server |
| Creating, changing and deleting topics, settings and labels | Transactions, compacted topics |
| Adding partitions without missed records | Encryption, authentication, access control, quotas |
| Retention by age, size or offset | Queues (share groups) |
| Linux | Windows and macOS |

An independent audit has not been carried out. Tested with the tools of Kafka 4.4 and with ten client libraries.

## Documentation

- [Design](docs/DESIGN.md)
- [Roadmap](docs/ROADMAP.md)
- [Benchmarks and tests](bench)
- [Brand guide](brand/README.md)
- [Reporting a vulnerability](SECURITY.md)

*Velocior* is Latin for "faster" and is pronounced veh-LOH-see-or.

## Licence

[Apache License 2.0](LICENSE), for all functions and any number of cores.

Kafka, Pulsar and Iggy are trademarks of the Apache Software Foundation. All other names belong to their respective owners. velocior is not affiliated with
any of them.
