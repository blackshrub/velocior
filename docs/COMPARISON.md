# Kafka and its alternatives compared

The table names one documented limitation of each system, with its source, and the corresponding property of velocior. Where the vendor documents an option that
removes the limitation, the table names it. It is not a complete comparison: what velocior does not offer yet is listed under [project status](ROADMAP.md#project-status).
Sources accessed on 27 December 2026.

In detail, with measurements: [Redpanda](https://velocior.io/redpanda-alternative), [Confluent](https://velocior.io/confluent-alternative), [NATS JetStream](https://velocior.io/nats-alternative)

| System | Documented limitation | velocior |
| --- | --- | --- |
| **Apache Kafka** 4.4 | By default, records are acknowledged before they are on disk, and copies on other servers protect against data loss. The documentation recommends the default settings, ["which disable application fsync entirely"](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md). The option [`flush.messages=1`](https://github.com/apache/kafka/blob/4.4/clients/src/main/java/org/apache/kafka/common/config/TopicConfig.java#L58) flushes after every message | Records are on disk before they are acknowledged. Copies on other servers are planned |
| **Confluent Platform** 8.4 | Role-based access, audit logs, tiered storage and cluster linking belong to the [Enterprise licence](https://docs.confluent.io/platform/current/installation/license.html), a paid subscription in production. The developer licence is free for one broker per cluster outside production | One edition without a licence key. [Role-based access](ENCRYPTION.md#access-rules) is available, and the other features are planned |
| **Redpanda** 26.3 | The Community Edition is free for [up to 50 cores per organization](https://docs.redpanda.com/current/get-started/licensing/overview/). More cores and the enterprise features need a paid licence. The [public repository](https://github.com/redpanda-data/redpanda) was archived on 12 November 2026, and its last release is 26.2.2 | Every feature free for any number of cores, under the [Elastic License 2.0](FAQ.md#what-does-the-licence-allow) |
| **NATS JetStream** 2.15 | By default, records are flushed [every 2 minutes](https://docs.nats.io/learn/clustering/replication-and-r3) and acknowledged before that. In a [Jepsen test of version 2.12.1](https://jepsen.io/analyses/nats-2.12.1) with this default, simulated power failures lost 131,418 of 930,005 messages. The option [`sync_interval: always`](https://docs.nats.io/reference/config/jetstream) flushes before the acknowledgement, "at the cost of the slowest writes" | Records are on disk before they are acknowledged. Every test run includes simulated power failures |
| **Apache Pulsar** 5.0 | A cluster consists of brokers, bookies and a metadata store. The documentation recommends ["at least 6 Linux machines or VMs"](https://pulsar.apache.org/docs/5.0.x/deploy-bare-metal/). [Standalone mode](https://pulsar.apache.org/docs/5.0.x/getting-started-standalone/) runs everything in one process, for "local development and testing" | One server process without a separate metadata store. Clusters are planned |
| **Apache Iggy** 0.10 | By default, one server can acknowledge messages that ["exist only in the server process's memory"](https://github.com/apache/iggy-website/blob/main/content/docs-0.10/server/durability.mdx). The topic option `durability=persisted` waits for stable storage | Acknowledged records survive the end of the process |
| **WarpStream** | Depends on the vendor's cloud. Without the connection, agents ["reject the Produce request by default"](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/ripcord). The option Ripcord accepts these requests. Consumers remain unavailable, and idempotent producers and transactions do not work with it | No external service |
| **AutoMQ** 1.7 | The open source edition writes to object storage with ["P99 600+ milliseconds"](https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features). Storage with lower latency belongs to the commercial edition | Acknowledgement from the local disk |
| **Aeron** 1.54 | By default, the archive leaves the disk to the operating system, ["which may mean some data loss in the event of a power failure"](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/src/main/java/io/aeron/archive/Archive.java). The option [`aeron.archive.file.sync.level=1`](https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/README.md) forces the data to disk | Records are on disk before they are acknowledged |
| **ZeroMQ** 4.3 | Does not store messages. A full queue leads to ["blocking or dropping sent messages"](https://github.com/zeromq/libzmq/blob/v4.3.5/doc/zmq_setsockopt.txt), depending on the socket type | Records are stored and can be read again |

## Planned features that other vendors license separately

velocior has one edition. The following features belong to commercial editions of other vendors. They are planned for the one edition of velocior. None
is available yet.

| Feature | Commercial edition | Approach in velocior | Planned for |
| --- | --- | --- | --- |
| Audit log | Confluent, Redpanda, Synadia, AutoMQ | Every change is an entry in the log, with its position and its author | Version 1.0 |
| Point-in-time recovery | Redpanda, WarpStream | One order for all topics, so any position can be restored | Version 1.0 |
| Sign-in with OpenID Connect | Confluent, Redpanda, Synadia, AutoMQ | As in Kafka, with the settings that clients already have | Version 1.0 |
| Field encryption and erasure of personal data | Confluent | One key per customer. When the key is deleted, the records are unreadable in every copy | After version 1.0 |
| Web console | Confluent, Redpanda, Synadia, AutoMQ | Part of the server, without a separate database | After version 1.0 |
| Second cluster with identical offsets | Confluent, Redpanda, AutoMQ | The copy is the same log, so offsets are not translated | After version 1.0 |
| Automatic load balancing | Confluent, Redpanda, AutoMQ | Partition leadership moves without copying data | Version 1.0 |
| Object storage for older records | Confluent, Redpanda | A few large files instead of several per partition, including compacted topics | After version 1.0 |
| Topics as Iceberg tables | Confluent, Redpanda | Records are sorted once, and the sorted file is the table | After version 1.0 |

The [roadmap](ROADMAP.md) contains the complete list with sources.
