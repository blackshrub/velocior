<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/banner-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/banner-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/banner-night.svg">
  <img src="brand/files/banner-day.svg" width="100%" alt="velocior. A fox jumps over a sleeping dog, and its tail is a punched paper tape.">
</picture>

**velocior is an event streaming server that takes the place of Apache Kafka.** It speaks Kafka's protocol, so your clients stay as they are. A record
counts as confirmed once it is on disk. One program, no Java, nothing to set before the first message.

The name is Latin for *faster*. Say veh-LOH-see-or.

> **State:** one server, tested with Kafka's own tools, not released yet. Do not put your only copy of anything in it.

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

`velocior --help` fits on one screen.

## How fast

Against Apache Kafka 4.4.0 on the same shared server, 8 cores for each, 1 KB records, medians, 26 December 2026.

| | velocior | Kafka |
| --- | ---: | ---: |
| From an empty folder to the first answer | **0.06 s** | 7.4 s |
| Back after a crash under load | **0.12 s** | 14.6 s |
| Memory while nothing happens | **5 MB** | 407 MB |
| Memory at full speed | **104 MB** | 1,034 MB |
| Written to disk before the answer, each second | **473 MB** | 43 MB |
| Confirmed from memory (Kafka's default), short bursts, each second | **2,207 MB** | 1,688 MB |
| The same for 30 seconds, until the drive is the limit, each second | 590 MB | **769 MB** |
| 99 of 100 confirmed within, in those 30 seconds | 278 ms | **31 ms** |

In the last two rows Kafka is ahead, and that is what we work on first. `bench/lab.sh` runs the same test against both servers.

## Why the data is safe

- **On disk first.** All partitions write into one journal. Records that arrive together share one write and one flush, which is why waiting for the disk costs so
  little. Kafka's weaker and lighter promise is there too: `--confirm system`.
- **Thousands of disasters before every change.** The real server code runs on a disk in memory, where a single number decides when the power goes, which
  sectors of a write survive and in what order threads go on. Afterwards every record that was confirmed has to be there, once and in order.
  `SEED=69 cargo test --test simulation` plays number 69 again.
- **Killed for real, too.** `bench/lab.sh kill` ends the server twice under load and compares every confirmed record. `bench/lab.sh full` lets the disk run full:
  producers wait, consumers go on, and everything continues once there is space.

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

- [How it is built](docs/DESIGN.md), and why
- [Roadmap](docs/ROADMAP.md): what people have asked Kafka for, for years, and when it comes here
- [Benchmarks and tests](bench)
- [The look of velocior](brand/README.md): the fox, the dog and what is on the tape

## Licence

[Apache License 2.0](LICENSE), all of it. No limit on cores, no feature behind a key.

Kafka and Apache Kafka are trademarks of the Apache Software Foundation. velocior is a project of its own and has no tie to it.
