<picture>
  <source media="(max-width: 640px)" srcset="brand/files/hero-phone.svg">
  <img src="brand/files/hero.svg" width="100%" alt="velocior. Kafka cut the log into pieces. velocior keeps it whole. Pieces of a punched tape, one for each partition, come together to one tape.">
</picture>

<p align="center">
  <a href="https://velocior.io"><img alt="Website: velocior.io" src="https://img.shields.io/badge/website-velocior.io-ea6a2c"></a>
  <a href="docs/ROADMAP.md"><img alt="Speaks the protocol of Kafka 4.4" src="https://img.shields.io/badge/speaks-Kafka%204.4-1c1936"></a>
  <a href="Cargo.toml"><img alt="Written in Rust" src="https://img.shields.io/badge/written%20in-Rust-1c1936"></a>
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/licence-Apache%202.0-1c1936"></a>
</p>

**velocior takes the place of Apache Kafka. All topics and partitions share one log, in one order, and a record is on disk before it is confirmed.**

Your clients and tools stay as they are: change the address, and they go on. [Moving here](#moving-here-is-one-line) takes one line. velocior is one program
written in Rust, without Java. It answers 31 milliseconds after its first start and needs 4 MB of memory while it waits.

> **State:** one server, tested with Kafka's own tools, not released yet. Do not put your only copy of anything in it.

## Five servers, one stream

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/five-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/five-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/five-night.svg">
  <img src="brand/files/five-day.svg" width="100%" alt="Processor time: velocior 10.0 s, Kafka 21.3, Confluent 20.9, NATS 26.5, Redpanda 35.9. Memory: velocior 75 MB, Kafka 991, Confluent 998, NATS 210, Redpanda 7,262. Longest wait: velocior 0.77 ms, Kafka 3.29, Confluent 2.99, NATS 9.84, Redpanda 4.37.">
</picture>

300,000 records of 1 KB a second, 8 cores and 8 GB of memory for each server, one after the other on the same rented machine, 27 December 2026. velocior
needed half the processor time of the next best and about a third of the memory. None of the six million records waited longer than 0.77 ms.

We ran seven such tests: a steady stream, readers at the front, readers who catch up, small batches, bursts, and full speed with large and with small
batches. velocior used the least processor time in all seven, never more than 54 percent of the next best. Over everything we measured it comes
**first in 32 of 49 lines**.

The other seventeen are in the same list. In Redpanda half of the records are confirmed within 0.29 ms, here within 0.32, and at full speed that gap is wide.
When the disk is the limit, Kafka and Confluent write 4 percent more, and with batches of 4 KB NATS writes 8 percent more. We work on all of it. [All numbers and every run](bench/results/2026-12-27.md), [the script to repeat it](bench/compare.sh). Pulsar, Iggy and AutoMQ are next.

## Moving here is one line

```diff
- bootstrap.servers=kafka-1:9092,kafka-2:9092,kafka-3:9092
+ bootstrap.servers=velocior:9092
```

Kafka, Confluent, Redpanda, WarpStream and AutoMQ all speak Kafka's protocol, and so does velocior. Your programs keep their client library, their code,
their topics and their groups.

1. **Start velocior beside what you run.** Nothing there has to change for it.
2. **Let it fill.** MirrorMaker 2 comes with Kafka, and [this file](bench/move.properties) tells it what to do. It copies topics, settings and records
   while everything goes on, and it only reads from the old system. We copied a Kafka 4.4 and compared all 23,000 records: offset, time, key, header and
   value were the same. `bench/lab.sh move` repeats it.
3. **Change the address, one program at a time.** Readers first, then the writers. That tool rounds the positions of groups down, so a reader can get some
   records twice.
4. **Switch the old one off** when nobody uses it any more. Until then the same file, with the two addresses swapped, sends everything new back to it. In
   the same test both held the same 24,000 records after 1,000 of them had been written here. So you can return.

Programs that need transactions, compacted topics or encryption have to wait: they are [not in yet](#what-works-and-what-does-not-yet). Next comes a command of our own, `velocior --follow kafka-1:9092`. It does the first two steps by itself and brings the exact position of every group.

**And from the others?** They have protocols of their own, so today their programs need a Kafka client. That will change: velocior learns their protocols,
and each of them leads into the same log. What a NATS program writes, a Kafka program will read, so no team has to wait for another.

| You run today | What changes in your programs | Here |
| --- | --- | --- |
| **Kafka, Confluent, Redpanda, WarpStream, AutoMQ** | The address, `velocior:9092` | Works |
| **NATS**, with JetStream and key-value | The address, `nats://velocior:4222` | Planned |
| **Pulsar** | The address, `pulsar://velocior:6650` | Planned |
| **RabbitMQ, MQTT, ZeroMQ, Iggy** | The address, each with its own port | Planned |
| **Aeron** | Nothing where two programs share the memory of one machine: no server is faster. velocior keeps what they send | Planned |

[The whole plan](docs/ROADMAP.md#moving-here), with what each step still needs.

## Ten systems, and what each asks you to accept

From their own pages, read on 27 December 2026.

| | What you accept | Here |
| --- | --- | --- |
| **Apache Kafka** 4.4 | A record is confirmed before it is on disk. The recommended settings ["disable application fsync entirely"](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) | On disk, then confirmed |
| **Confluent Platform** | Access by role, audit logs, tiered storage and linked clusters [need a licence key](https://docs.confluent.io/platform/current/installation/license.html) | One edition, no key |
| **Redpanda** | Free on [up to 50 cores across your organization](https://docs.redpanda.com/current/get-started/licensing/overview/). The [public repository](https://github.com/redpanda-data/redpanda) is archived | Apache License 2.0, any number of cores |
| **NATS JetStream** | Confirms at once and flushes [every 2 minutes](https://docs.nats.io/learn/clustering/replication-and-r3). Simulated power cuts [lost 131,418 of 930,005 messages](https://jepsen.io/analyses/nats-2.12.1) | Power cuts are part of every test run, and no confirmed record may be missing |
| **Apache Pulsar** | Brokers, bookies and a metadata store, on ["at least 6 Linux machines"](https://pulsar.apache.org/docs/next/deploy-bare-metal/) | One program |
| **Apache Iggy** 0.10 | On one server the default can confirm messages that ["exist only in the server process's memory"](https://github.com/apache/iggy-website/blob/main/content/docs-0.10/server/durability.mdx) | A killed server loses nothing it has confirmed |
| **WarpStream** | Its servers ask the maker's cloud before they confirm. Without that connection they ["reject the Produce request by default"](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/ripcord) | Nothing outside of your own machine |
| **AutoMQ** | The open edition writes to object storage: ["P99 600+ milliseconds"](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features). The faster storage is in the paid one | One path, the fast one |
| **Aeron** | The archive leaves the disk to the system, ["which may mean some data loss in the event of a power failure"](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/src/main/java/io/aeron/archive/Archive.java) | On disk, then confirmed |
| **ZeroMQ** | Keeps nothing. A full queue means ["blocking or dropping sent messages"](https://github.com/zeromq/libzmq/blob/v4.3.5/doc/zmq_setsockopt.txt) | Kept for every reader who comes later |

## One log, and what follows from it

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/logs-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/logs-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/logs-night.svg">
  <img src="brand/files/logs-day.svg" width="100%" alt="Kafka keeps a log for every partition: six partitions, six files to flush. velocior keeps one log for all of them: six partitions, one file to flush.">
</picture>

A partition in Kafka is a folder with files of its own. That was a good way to spread work over many disks. Since then every partition has to be planned,
moved, flushed and paid for, and no two of them share an order. velocior writes everything into one journal and sorts it later.

| | Here |
| --- | --- |
| **One flush for all partitions**, so waiting for the disk is the default. With both servers set to flush before they confirm, velocior wrote 473 MB a second and Kafka 43 (26 December, a shared server) | Works |
| **Back at once.** After a crash under load it answers in 0.08 to 0.15 s. Kafka took 14.4 to 15.1 s in the same test | Works |
| **More partitions without a gap.** A group that reads new records only missed 25 of 41 with Kafka when the topic grew, and none here | Works |
| **One moment for everything.** Every change has a number that says what came before it, across all topics, groups and settings | Building |
| **A copy of everything at one moment,** while the server runs | Planned |
| **Undo.** Look at the whole server as it was before a mistake, take back what you need, and take the undo back too | Planned |
| **No number of partitions to plan.** Add a reader, and the readers divide the log anew | Planned |

## What others sell is part of the one edition here

There is no paid edition. We go through what others keep behind a licence key and build it in the open. One log makes most of it simpler than it is for them.

| | Sold by | With one log | Here |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry in the log, with its moment and its author. There is no second system to keep | Planned |
| Restoring a topic, or everything | Redpanda, WarpStream | One order over everything, so any moment can be opened again | Planned |
| A second cluster with the same offsets | Confluent, Redpanda, AutoMQ | The copy is the same log, so nothing has to be translated | Planned |
| Load that spreads by itself | Confluent, Redpanda, AutoMQ | A place in the order moves without its data | Planned |
| Old records in object storage | Confluent, Redpanda | A few large files instead of several for each partition, compacted topics too | Planned |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | Planned |
| Access by role, sign-in with OIDC | Confluent, Redpanda, Synadia, AutoMQ | Rights are entries in the log, so they change for everything at the same moment | Planned |
| Encrypted fields, and erasing one customer | Confluent | One key for each customer. Delete the key, and the records are unreadable in every copy | Planned |
| A console in the browser | Confluent, Redpanda, Synadia, AutoMQ | In the same program, without a database of its own | Planned |

The [roadmap](docs/ROADMAP.md) has the whole list, the order of the work, and a test behind every line that says "Works".

## Made to last

A log is kept for years, so what protects it has to hold for years.

| | Here |
| --- | --- |
| **Safe from quantum computers on the wire.** The key exchange of [RFC 10024](https://www.rfc-editor.org/info/rfc10024), X25519 and ML-KEM together, comes first. Java 27, Go 1.24 and OpenSSL 3.5 offer it without a setting, so your clients stay as they are | Planned |
| **And on the disk.** Records are encrypted with AES-256, and each key is wrapped with X25519 and with ML-KEM. Whoever wants to read them has to break both | Planned |
| **Proof that nobody changed a record.** Each segment carries the hash of the one before it, and a signature with ML-DSA closes the chain. One log needs one chain for all topics | Planned |
| **Readable without us.** The format is written down, with test files and a second small reader that has to agree in every test run | Planned |

## Try it

```sh
cargo build --release
target/release/velocior
```

It listens on port 9092 and keeps everything in `./data`. Every Kafka client can use it now, for example the ones that come with Kafka:

```sh
echo "hello" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic greetings
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic greetings --from-beginning
```

`velocior --help` fits on one screen. Kafka's lighter promise is one switch: `--confirm system`.

## Why you can believe "confirmed"

- **Thousands of disasters before every change.** The real server code runs on a disk in memory, where a single number decides when the power goes, which
  sectors of a write survive and in what order threads go on. Afterwards every confirmed record has to be there, once and in order.
  `SEED=69 cargo test --test simulation` plays number 69 again.
- **Killed for real, too.** `bench/lab.sh kill` ends the server twice under load and compares every confirmed record.
- **A full disk stops nobody.** Producers wait, consumers go on, and everything continues once there is space: `bench/lab.sh full`.

## What works, and what does not yet

| Works | Not yet |
| --- | --- |
| Producing and consuming, consumer groups, idempotent producers | More than one server |
| Creating, changing and deleting topics, their settings and labels | Transactions, compaction |
| Adding partitions without a consumer missing a record | Encryption, passwords, access rights, quotas |
| Deleting old records by age, size or offset | Queues (share groups) |
| Linux | Windows and macOS |

Tested so far with the tools and the Java client of Kafka 4.4. Other clients come before the first release.

## Read on

- [velocior.io](https://velocior.io), the website
- [How it is built](docs/DESIGN.md), and why
- [Roadmap](docs/ROADMAP.md): what people have asked Kafka for, for years, what others sell, and when it comes here
- [Benchmarks and tests](bench)
- [The look of velocior](brand/README.md): the fox, the tape and what is written on it
- [Found a hole?](SECURITY.md) How to report it in private

The name is Latin for *faster*. Say veh-LOH-see-or.

## Licence

[Apache License 2.0](LICENSE), all of it. No limit on cores, no feature behind a key.

Kafka, Pulsar and Iggy are trademarks of the Apache Software Foundation. The other names belong to their owners. velocior has no tie to any of them.
