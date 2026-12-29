<picture>
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/wordmark-night.svg">
  <img src="brand/files/wordmark-day.svg" width="240" alt="velocior">
</picture>

# Self-hosted Kafka alternative on one log

Kafka-compatible server for event streams. Records are on disk before they are acknowledged, with less than half the CPU time of Kafka.

**Version 1.0 is in development.** Ready for evaluation, not for production data. Today velocior runs on one server, without replication, transactions
or compaction of topics. [Project status](docs/ROADMAP.md#project-status)

[Website](https://velocior.io) · [Features](docs/FEATURES.md) · [Benchmarks](docs/BENCHMARKS.md) · [Migration](docs/MIGRATION.md) · [Installation](docs/INSTALL.md) · [Roadmap](docs/ROADMAP.md)

<a href="docs/FEATURES.md">
<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/features-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/features-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/features-night.svg">
  <img src="brand/files/features-day.svg" width="100%" alt="Disk-First Writes: on disk, then acknowledged. Crash-Tested: 71,808 simulated crashes, no acknowledged record lost. Gapless Scaling: 41 of 41 records received while partitions are added, Kafka 16. Lean Core: 7.0 s of CPU time, Kafka 20.3. Small Footprint: 82 MB of memory, Kafka 1,002. Instant Recovery: 0.15 s without an answer after a crash, Kafka 15.1. Drop-In Switch: clients for Java, Python, Go, Node.js, .NET and C/C++ keep their code. One-Command Migration: 18,219 of 18,219 records identical. Unlimited Cores: free for any number of cores.">
</picture>
</a>

Each name leads to its test in [Features](docs/FEATURES.md).

## One Log

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/paths-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/paths-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/paths-night.svg">
  <img src="brand/files/paths-day.svg" width="100%" alt="8 partitions, 307 MB per second, every record on disk before it is acknowledged. Kafka: 8 logs, 8 flushes, 20.3 s of CPU time. velocior: 1 log, 1 flush, 7.0 s of CPU time.">
</picture>

## Performance

**First in 30 of 49 measurements.** Least CPU time in all seven loads. Others lead in median latency and maximum throughput.

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="brand/files/five-phone-night.svg">
  <source media="(max-width: 640px)" srcset="brand/files/five-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="brand/files/five-night.svg">
  <img src="brand/files/five-day.svg" width="100%" alt="CPU time: velocior 10.0 s, Kafka 21.3, Confluent 20.9, NATS 26.5, Redpanda 35.9. Peak memory: velocior 75 MB, Kafka 991, Confluent 998, NATS 210, Redpanda 7,262. Maximum latency: velocior 0.77 ms, Kafka 3.29, Confluent 2.99, NATS 9.84, Redpanda 4.37.">
</picture>

All five acknowledge before the disk write here, as Kafka does by default. With the [disk first](docs/BENCHMARKS.md#disk-before-acknowledgement) on all five,
velocior used 7.0 s of CPU time and Kafka 20.3 s. [All results, and where other systems are faster](docs/BENCHMARKS.md)

## Start

```sh
git clone https://github.com/blackshrub/velocior && cd velocior
cargo install --locked --path .
velocior
```

Any Kafka tool can write and read the first record, for example kcat:

```sh
echo hello | kcat -b 127.0.0.1:9092 -t first -P
kcat -b 127.0.0.1:9092 -t first -C -e
```

[Container, systemd and requirements](docs/INSTALL.md)

## Switch from Kafka

Copy a running Kafka, then change one address. The same steps apply to Confluent, Redpanda, WarpStream and AutoMQ.

```sh
velocior --data /var/lib/velocior --follow kafka-1:9092
```

```diff
- bootstrap.servers=kafka-1:9092,kafka-2:9092
+ bootstrap.servers=velocior:9092
```

[Migration in three steps, and the way back](docs/MIGRATION.md)

## Next

| Version 1.0 | After version 1.0 |
| --- | --- |
| Quorum Replication, Exactly-Once, Global Order | Tamper-Evident Log, Key-Based Erasure |
| Live Backup, Point-in-Time Recovery, Audit Trail | Tiered Storage, Iceberg Tables, Mirror Cluster, Web Console |

[What each name means](docs/FEATURES.md#next)

## Documentation

[Local development](docs/LOCAL.md) · [Configuration](docs/CONFIGURATION.md) · [Encryption and access](docs/ENCRYPTION.md) · [Monitoring](docs/MONITORING.md) · [Troubleshooting](docs/TROUBLESHOOTING.md) · [Design](docs/DESIGN.md) · [Comparison with ten systems](docs/COMPARISON.md) · [Questions and answers](docs/FAQ.md) · [Report a vulnerability](SECURITY.md) · [Contributing](CONTRIBUTING.md)

*Velocior* is Latin for "faster" and is pronounced veh-LOH-see-or. [PolyForm Perimeter 1.0.1](LICENSE): free to use in your business, not in a product that competes with velocior. Kafka, Pulsar and Iggy are trademarks of the Apache Software
Foundation. All other names belong to their respective owners. velocior is not affiliated with any of them.
