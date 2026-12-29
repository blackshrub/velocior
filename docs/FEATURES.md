# Features

Every feature has a name, one sentence and its proof.

## One Log

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="../brand/files/paths-phone-night.svg">
  <source media="(max-width: 640px)" srcset="../brand/files/paths-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="../brand/files/paths-night.svg">
  <img src="../brand/files/paths-day.svg" width="100%" alt="8 partitions, 307 MB per second, every record on disk before it is acknowledged. Kafka: 8 logs, 8 flushes, 20.3 s of CPU time. velocior: 1 log, 1 flush, 7.0 s of CPU time.">
</picture>

**One flush for every partition.** All topics and partitions are written to one log, and the records are sorted into segments afterwards. Kafka keeps a log for each
partition and flushes each one separately. The picture shows the [test with the disk first](BENCHMARKS.md#disk-before-acknowledgement). [Design](DESIGN.md)

## Reliability

### Disk-First Writes

**On disk, then acknowledged.** This is the default. Kafka acknowledges records before they are on disk unless it is configured otherwise, and velocior does the same
with `--confirm system`. [Comparison](COMPARISON.md)

### Crash-Tested

**No acknowledged record lost.** Before every change, the server code runs on a simulated disk. A number, the seed, determines when the power fails, which sectors
of a write survive and in which order threads continue. In the 10,000 runs of 28 December 2026, a server with the default setting crashed 71,808 times.
`SEED=117 cargo test --test simulation` repeats run 117, and `bench/lab.sh kill` ends a real server twice under load.

### Gapless Scaling

**Added partitions, no missed records.** While a topic grew from 1 to 4 partitions, a Kafka consumer group with `auto.offset.reset=latest` received 16 of 41 records.
With velocior it received all 41. `bench/lab.sh grow` repeats the test.

### Exactly-Once

**A transaction counts everywhere or nowhere.** One entry in the log decides it, with all partitions and consumer group offsets. Kafka Streams with
`exactly_once_v2` counted 39,000 words without an error although it was stopped with `kill -9` at work. `tests/tools/run.sh streams-once` repeats the test.
It also counts [together with a database](MIGRATION.md#transactions-together-with-a-database). [Differences to Kafka](MIGRATION.md#transactions)

## Security

### Role-Based Access

**One rule for a whole team.** The access rules are those of Kafka, and the tools of Kafka change them. A line in the file of users gives somebody a role, and a rule
for this role then counts for everybody who has it. Confluent and Redpanda sell roles with their [enterprise licences](COMPARISON.md).
[Encryption and access](ENCRYPTION.md#access-rules)

### Quantum-Safe TLS

**Recorded today, unreadable later.** The encrypted port agrees on its keys with X25519MLKEM768, a classical and a post-quantum method together. As far as research
knows, a future quantum computer cannot decrypt a connection that is recorded today. Clients with OpenSSL 3.5, Java 27 or Go 1.24 use it by default.
[Encryption and access](ENCRYPTION.md)

## Efficiency

### Lean Core

**Less than half the CPU time.** At 307 MB per second, with every record on disk before it is acknowledged, velocior used 7.0 CPU-seconds, Kafka 20.3, Confluent 20.1
and Redpanda 58.4. NATS did not keep up. If all five acknowledge before the disk write, as Kafka does by default, velocior uses the least in all seven loads.
[Benchmarks](BENCHMARKS.md)

### Small Footprint

**Less than a tenth of the memory.** In the same test, velocior used 82 MB, Confluent 997, Kafka 1,002 and Redpanda 7,258, which it reserves at the start.
[Benchmarks](BENCHMARKS.md#disk-before-acknowledgement)

### Instant Recovery

**Back after a crash under load.** velocior answered within 0.08 to 0.15 s and Kafka within 14.4 to 15.1 s (26 December 2026, shared server).
`bench/lab.sh kill` repeats the test.

### Single Binary

**One process, no Java runtime.** velocior needs 4 MB of memory without load and answers 31 milliseconds after its first start.

## Adoption

### Drop-In Switch

**Change the address, keep the code.** Kafka, Confluent, Redpanda, WarpStream and AutoMQ use the same protocol. Ten client libraries work without a change, among
them those for Java, Python, Go, Node.js, .NET and C/C++, and so do Kafka Connect, Kafka Streams and Confluent Schema Registry. [Tested versions](MIGRATION.md#tested-client-libraries)

### One-Command Migration

**Kafka keeps running during the copy.** `velocior --follow kafka-1:9092` copies topics, records, offsets and the position of every consumer group. In the test with
Kafka 4.4, all 18,219 records were identical in offset, timestamp, key, value and headers. [Migration in three steps](MIGRATION.md#migration-in-three-steps)

### Built-In Metrics

**Prometheus without an exporter.** `--metrics` provides 26 metrics, six alert rules and the health checks for a load balancer. [Monitoring](MONITORING.md)

### Unlimited Cores

**Free for any number of cores.** Every feature above is open source, without a licence key. The Community Edition of Redpanda is free for
[up to 50 cores per organization](https://docs.redpanda.com/current/get-started/licensing/overview/). [What the licence allows](FAQ.md#what-does-the-licence-allow)

## Next

None of these features is available yet. The [roadmap](ROADMAP.md) contains the complete list.

| Name | Purpose | Version | Status |
| --- | --- | --- | --- |
| **Global Order** | One position for every change | 1.0 | In development |
| **Quorum Replication** | Replication to several servers | 1.0 | Planned |
| **Live Backup** | Copy during operation | 1.0 | Planned |
| **Point-in-Time Recovery** | Back to before an error | 1.0 | Planned |
| **Audit Trail** | Every change with its author | 1.0 | Planned |
| **Tamper-Evident Log** | Proof that nothing was changed | After 1.0 | Planned |
| **Key-Based Erasure** | Delete the key, erase the data | After 1.0 | Planned |
| **Tiered Storage** | Older records in object storage | After 1.0 | Planned |
| **Iceberg Tables** | Topics as database tables | After 1.0 | Planned |
| **Mirror Cluster** | Second cluster, same offsets | After 1.0 | Planned |
| **Web Console** | Administration in the browser | After 1.0 | Planned |
