# Migration from Kafka, Confluent or Redpanda

Kafka, Confluent, Redpanda, WarpStream and AutoMQ use the Kafka protocol. Applications keep their client library, code, topics and consumer groups. Only the address
of the server changes, and the data is copied while the existing system remains in use.

## Suitability today

| Requirement | Test migration possible today | Wait for version 1.0 |
| --- | --- | --- |
| Servers | One server | Several brokers |
| Network | Any network, with TLS, SASL and access control lists | Sign-in with OAUTHBEARER |
| Processing | At least once and exactly once, with idempotent producers and transactions, also together with a database | No need to wait |
| Topics | Retention by age, size or offset, and compacted topics | No need to wait |

## Migration in three steps

1. **Copy everything during operation.** Start velocior next to the existing system with the address of one of its brokers, for example `kafka-1:9092` or
   `redpanda-1:9092`. It copies all topics with their configuration, records and offsets, and the position of every consumer group. It only reads there. The source
   needs a port without TLS and sign-in, and for all others there is [MirrorMaker 2](#migration-with-mirrormaker-2).

   ```sh
   velocior --data /var/lib/velocior --follow kafka-1:9092
   ```

   If the source supports ListConfigResources version 1, the copy includes explicit group settings, even for groups without members or positions.
   The source needs to allow DescribeConfigs on the cluster and on each group. Broker defaults and settings already present here stay local.
   After a restart, changes and deletions still apply to settings copied from the same cluster. Conflicting local edits, a different source
   cluster or an unsupported setting prevent a successful switch. Removing the last copied setting locally also counts as an edit.
   To resolve that conflict, restore its source value here or remove it at the source too.
   On older sources, transfer group settings separately.

2. **Stop the applications.** Wait for the message `caught up`, which says that all existing records are copied, and stop the producers and consumers. Then end
   velocior with Ctrl+C or `SIGTERM`. It copies the last records and positions, reports `all records are here` and returns the exit code 0. If records are missing, it
   states their number and returns the exit code 1.

   A transaction counts here once the existing system has decided it. If a program ended in the middle of one, the copy waits at its first record, and velocior names the
   program (`transactional.id`) and the command that ends the transaction. Then start with `--follow` again.

3. **Change the address.** Start velocior without `--follow`, and the applications with one changed line in their configuration. Every consumer group continues at its
   exact position.

   ```sh
   velocior --data /var/lib/velocior
   ```

   ```diff
   - bootstrap.servers=kafka-1:9092,kafka-2:9092
   + bootstrap.servers=velocior:9092
   ```

### Verification

`tests/follow/run.sh` moves a running system with these steps while applications write and read, and compares every offset, timestamp, key, value and header, in every
compression and also in a topic with a deleted beginning. All records were identical, none twice and none missing:

- Apache Kafka 4.4: 18,219 of 18,219 records, 27 December 2026
- Confluent Community 8.4.1: 17,917 of 17,917 records, 28 December 2026
- Redpanda 26.2.2: 18,023 of 18,023 records, 28 December 2026

Programs with transactions move too. In the test of 29 December 2026, one program adds up what three others write in transactions. Its total was correct after the switch,
although one of the others had stopped in the middle of a transaction.

With Kafka, one consumer group moved in the middle of its work: it had read 7,076 records there and read the remaining 11,217 in velocior.

### The way back

The copy does not change Kafka. To keep Kafka up to date after the switch, start MirrorMaker 2 with [this configuration](../bench/return.properties)
before the producers. It copies every new record back, and after a return, consumers can receive some records twice. `bench/lab.sh move` tests this direction.

### Migration with MirrorMaker 2

`--follow` copies all topics and reads from Kafka 2.5 or later without encryption and authentication. For other sources, or for
selected topics, use MirrorMaker 2, which is part of Kafka, with [this configuration](../bench/move.properties). It rounds the positions down: in the test, a
consumer group received 476 of 12,000 records twice. If Kafka has already deleted the beginning of a topic, it counts the offsets of the copy from 0.

### Not yet tested

WarpStream and AutoMQ as the source, and sources with several brokers or compacted topics.

## Compatibility today

Programs and features of a Kafka installation, tested on 27 December 2026. Rows without a script were checked by hand.

| In use today | Result with velocior | Status |
| --- | --- | --- |
| Java client and nine further client libraries | Work without a change: `tests/clients/run.sh` | Available |
| MirrorMaker 2 | Copies topics, configurations, records and consumer offsets in both directions: `bench/lab.sh move` | Available |
| Kafka Connect 4.4 | All 1,000 lines arrived although the worker was stopped with `kill -9`. About 100 lines arrived twice, because Connect delivers at least once. With `exactly.once.source.support=enabled`, each of 2,000 lines from a source arrived once: `tests/tools/run.sh connect connect-once` | Available |
| Kafka Streams 4.4 | Counts were correct after the local state had been deleted. With `processing.guarantee=exactly_once_v2`, 39,000 words were each counted once although the program was stopped with `kill -9` at work: `tests/tools/run.sh streams streams-once` | Available |
| Confluent Schema Registry 8.4, Karapace 6.2 | Schemas were present after a restart with `kill -9`, and an incompatible version was refused | Available |
| Command-line tools of Kafka 4.4 | Manage topics, configurations and consumer groups. `kafka-features.sh` and `kafka-metadata-quorum.sh` show the version 4.4 and the state of the controller | Available |
| kafka_exporter 1.12, kcat 1.7, Kafbat UI 1.5 | Show brokers, topics, consumer groups and records. kafka_exporter reports the lag of each group | Available |
| Consumer groups that change to the new protocol (`group.protocol=consumer`) | Both protocols work: `tests/groups/run.sh`. All members of a group have to use the same one, so the old members stop before the first new one starts. The positions of the group stay | Available |
| Consumers with the old and the new protocol in one group at the same time | Kafka allows it since 4.0. velocior refuses the second kind until the members of the first kind have left | Planned |
| Compacted topics | The newest record of each key stays, with the settings of Kafka: [Topic settings](CONFIGURATION.md#topic-settings) | Available |
| Transactions, exactly-once processing | Producers, consumer groups and the tools of Kafka use them without a change: [Transactions](#transactions) | Available |
| TLS | TLS 1.3, with the settings of the clients: `tests/tls.rs` | Available |
| SASL, client certificates | SCRAM-SHA-256, SCRAM-SHA-512 and PLAIN: `tests/sign_in.rs` | Available |
| Access control lists | As in Kafka, changed with `kafka-acls.sh`: `tests/access` | Available |
| Quotas | As in Kafka, for client IDs and users, changed with `kafka-configs.sh`: `tests/limits/run.sh`. Limits for the connections of an address (`connection_creation_rate`) are not supported | Available |
| Clusters of several brokers | One velocior server takes the place of the cluster | Planned |

### Transactions

One entry in the log decides a whole transaction, with all its partitions and consumer group offsets. An application can notice two differences to Kafka:

- **No markers.** Kafka ends a transaction with a marker in every partition, and each marker takes an offset. velocior writes none, so the records of a transaction
  are followed directly by the next record. Programs that expect the additional offset count one less for each transaction.
- **Aborted records go early.** velocior removes them when it sorts the log into segments, and Kafka keeps them until the retention or compaction of the topic. A
  consumer with `isolation.level=read_uncommitted` can therefore receive fewer aborted records. With `read_committed`, it receives none from either.

### Transactions together with a database

A program writes to its database and to a topic, and both have the same in the end, also if the program or the server fails between the two writes. No release of Kafka
offers this yet. velocior follows [KIP-939](https://cwiki.apache.org/confluence/x/qxU0Dw):

1. The program sends its records and waits until all of them are stored.
2. It commits in its database, and stores the producer id and the epoch of the transaction with its rows.
3. It commits the transaction.

After a failure, the program starts with `KeepPreparedTxn`, and velocior names the transaction that is still open. If the database has the same id and epoch, the program
commits it, and otherwise it aborts it. An administrator allows this for the server and for the program:

```bash
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type brokers --entity-default --add-config transaction.two.phase.commit.enable=true
kafka-acls.sh --bootstrap-server localhost:9092 --add --allow-principal User:transfers --operation TwoPhaseCommit --operation Write --transactional-id transfers
```

- **Clients.** The program needs a client that sends version 6 of `InitProducerId`. The producer of Kafka 4.4 does not send it yet. [The test](../tests/tools/TwoPhase.java)
  shows how a program does it today with the classes of Kafka. Kafka can still change this version until it releases it.
- **Open transactions.** Such a transaction has no time limit, and consumers with `read_committed` wait at its first record. If the program does not return,
  `kafka-transactions.sh --bootstrap-server localhost:9092 forceTerminateTransaction --transactionalId transfers` aborts it.
- **Limits by size.** `retention.bytes` can remove records of a transaction that is still open, and a commit then shows only the others. Leave it at its default,
  `-1`, for these topics, or set it to more than they receive while a transaction is open.
- **Turning it off.** Programs can still commit or abort what is open, but nobody can begin another transaction of this kind.
- **Power failure.** Keep the default `--confirm disk`. With `--confirm system`, a power failure can take the newest records, and with them a transaction that the database
  has already committed.

## Tested client libraries

Ten client libraries work without a change. [The test](../tests/clients/run.sh) writes with every compression, reads as a consumer group, continues at the committed
offset and reads from a point in time. The Java client is tested with the tools of Kafka 4.4.

| Java | Python | Go | Node.js | Rust | .NET |
| --- | --- | --- | --- | --- | --- |
| kafka-clients 4.4 | confluent-kafka 2.16<br>kafka-python 3.0<br>aiokafka 0.15 | franz-go 1.22<br>Sarama 1.62<br>kafka-go 0.4 | kafkajs 2.2 | rdkafka 0.40 | Confluent.Kafka 2.16 |

confluent-kafka, rdkafka and Confluent.Kafka are built on librdkafka. 112 of the tests of librdkafka run against a server, and velocior passes 92 of them. Of the other
20, fifteen need share groups, three expect the offset of a transaction marker, one needs several servers and one needs settings that change while the server runs,
[listed by name](../tests/librdkafka/missing.txt).

## Migration by current system

Applications of NATS, Pulsar and the other systems in this table need a Kafka client today. Support for their protocols is planned. All protocols will use the
same log, so that applications can move one at a time.

| Current system | Change in applications | Status |
| --- | --- | --- |
| **Kafka, Confluent, Redpanda, WarpStream, AutoMQ** | Address: `velocior:9092` | Available |
| **NATS**, including JetStream and key-value | Address: `nats://velocior:4222` | Planned |
| **Pulsar** | Address: `pulsar://velocior:6650` | Planned |
| **RabbitMQ, MQTT, ZeroMQ, Iggy** | Address, with a port for each protocol | Planned |
| **Aeron** | No change. Aeron carries the messages between programs on one machine, and velocior stores them | Planned |

[Migration in the roadmap](ROADMAP.md#migration)
