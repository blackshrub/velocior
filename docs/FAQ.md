# Questions and answers

## Is velocior a replacement for Apache Kafka?

Yes, for applications that use the Kafka protocol. They connect without a change of code, and so do Kafka Connect and Kafka Streams. Today velocior runs on one
server, without transactions. [Project status](ROADMAP.md#project-status)

## Is velocior ready for production?

Not yet. Version 1.0 will be, and its [criteria](ROADMAP.md#criteria-for-the-release) are public. Until then, velocior is suitable for evaluation and for
[local development and tests](LOCAL.md).

## Do applications have to change?

No. They keep their client library, code, topics and consumer groups. Only the address in `bootstrap.servers` changes.

## Does velocior need Java or ZooKeeper?

No. velocior is one program, without a Java runtime, ZooKeeper or a separate metadata service.

## How much memory does velocior need?

4 MB without load, and 82 MB at 307 MB per second. Kafka used 1,002 MB for the same load. [Benchmarks](BENCHMARKS.md#disk-before-acknowledgement)

In addition, velocior borrows up to half of the memory of the machine for the records that were written last. Tools such as `top` count this
memory, but the operating system takes it back as soon as another program needs it. The option `--recent-memory` sets the limit.

## Can an acknowledged record be lost?

A crash of the program, the system or the power supply does not lose it, because it is on disk before it is acknowledged. In
[71,808 simulated crashes](FEATURES.md#crash-tested), none was lost. There is no copy on a second server yet, so a broken disk loses its records.

## Which client libraries work?

Ten libraries are tested, among them those for Java, Python, Go, Node.js, .NET and C/C++. [Versions](MIGRATION.md#tested-client-libraries)

## How do I move from Kafka to velocior?

`velocior --follow kafka-1:9092` copies topics, records and the positions of consumer groups while Kafka keeps running. Then the applications get the new address.
[Migration](MIGRATION.md#migration-in-three-steps)

## How does velocior compare with Redpanda, Confluent and NATS?

velocior needs the least CPU time in all seven loads. The others lead in median latency and maximum throughput. In detail:
[Redpanda](https://velocior.io/redpanda-alternative), [Confluent](https://velocior.io/confluent-alternative), [NATS](https://velocior.io/nats-alternative)

## What does velocior cost?

Nothing. Every available feature is free, for any number of processor cores and without a licence key. Some of the planned features may become part of a paid
edition.

## What does the licence allow?

velocior is source-available under the [PolyForm Perimeter License 1.0.1](../LICENSE). You may use it in your business, also in production, change it, pass it
on, and build it into products of another kind. You may not provide a product to others that competes with velocior, neither as a service nor for installation,
also not free of charge. The text of the licence decides, not this summary.

## Where does velocior run?

On Linux, on x86-64 and ARM64, as a program, a systemd service or a container. [Installation](INSTALL.md)
