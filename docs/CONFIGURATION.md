# Configuration

Options set the starting values for the server. You can change [broker settings](#broker-settings), [group settings](#group-settings) and [topic settings](#topic-settings) while the server runs.

## Options of the server

`velocior --help` prints a short version of this table.

| Option | Default | Meaning | When to change it |
| --- | --- | --- | --- |
| `--listen ADDRESS` | `[::]:9092` | IP address and port for clients. Host names are not accepted. `[::]` stands for all addresses of the machine, `0.0.0.0` for all IPv4 addresses. Without IPv6 the default is `0.0.0.0:9092`. | To serve one network only. `127.0.0.1:9092` admits only clients on the same machine. This port has no encryption: for clients on other machines there is `--tls`. |
| `--advertise ADDRESS` | The address a client connected to | Host name or IP address, with port, that the server gives to clients. They use it for all further connections. Clients of the encrypted port are given the same name with the port of `--tls`. | If clients reach the server through an address that it does not know: a container with a mapped port, port forwarding or a load balancer. |
| `--data FOLDER` | `./data` | Folder for records, offsets and settings. It is created if it does not exist. A relative path begins at the folder in which the server was started. | For every permanent installation, for example `/var/lib/velocior`. |
| `--confirm WHEN` | `disk` | When a record counts as stored. `disk`: once it is on disk, so that it survives a power failure. `system`: once the operating system has it, as in Kafka by default. It then survives a crash of velocior, but a power failure can take the most recent records. They reach the disk a moment later, or some seconds later while the disk cannot keep up. | `system`, if this loss is acceptable and the disk limits the throughput. |
| `--max-log-size SIZE` | None | How much of the disk all topics together may take, as a size (`800GB`, `1.5TiB`) or as a share of the disk (`80%`), at least 1 GB. Above it the oldest records are deleted first, whatever topic they belong to. Topics without a retention limit and topics that are only compacted keep all their records, and the newest quarter of the size always stays. | To protect the disk with one number, instead of a limit for every partition. |
| `--recent-memory SIZE` | `50%` | Memory for the records that were written last, as a size (`8GB`, `1.5GiB`) or as a share of the memory of the machine or container, at least 100 MB. Consumers that are behind get these records without a wait for the disk. The memory is only borrowed: the operating system takes it back as soon as another program needs it. `0`: no such memory. It has no effect with `--confirm system`, because the operating system keeps the records in memory then. | More, if consumers often fall behind by more records than fit. [How to see that](MONITORING.md#what-to-watch) |
| `--follow ADDRESS` | None | Host and port of a running Kafka. velocior copies all its topics with their settings, records and offsets, and the positions of all consumer groups. Producers of velocior are told to wait until it starts without this option. | For a [migration](MIGRATION.md#migration-in-three-steps). |
| `--node-id N` | `1` | Broker number reported to clients, zero or greater. | To match the broker number used by administration tools. |
| `--config KEY=VALUE` | None | Starting value of a [broker setting](#broker-settings) for groups, transactions or producers. Give this option once per key. | For example, `--config group.max.size=50` allows up to 50 members per classic group. |
| `--partitions NUMBER` | `1` | Partitions of a new topic when nobody names a number, from 1 to 200,000. Existing topics do not change. The server holds at most 200,000 partitions, all topics together. | If applications create their topics themselves and several consumers of a group have to share the work. |
| `--auto-create yes\|no` | `yes` | Whether a topic is created when a client asks for one that does not exist. | `no`, if a wrong name must not create a topic. Every topic then has to be created before its first use. |
| `--tls ADDRESS` | None | IP address and port for encrypted connections, for example `[::]:9093`. It needs `--cert` and `--key`. The port of `--listen` stays without encryption. | If clients connect over a network that others can read. See [Encryption and access](ENCRYPTION.md). |
| `--cert FILE` | None | The certificate of the encrypted port as PEM, followed by those that vouch for it. If the file changes, new connections use it within a minute. | Together with `--tls`. |
| `--key FILE` | None | The private key of this certificate as PEM. | Together with `--tls`. |
| `--client-ca FILE` | None | Clients of the encrypted port have to show a certificate that is signed by one of those in this PEM file. | If only clients with a certificate may connect. |
| `--users FILE` | None | Every client has to sign in as a user in this file, with SCRAM-SHA-256 or SCRAM-SHA-512, and on the encrypted port also with PLAIN. `velocior user NAME` prints a line for it. A change counts within a minute. | If not everybody who reaches the server may use it. |
| `--admin NAME` | None | This user may do everything, and all others need an [access rule](ENCRYPTION.md#access-rules) for what they do. It may be given more than once, and it needs `--users`. | If users may do different things. |
| `--without-rule deny\|allow` | `deny` | Whether everyone who has signed in may use a topic, a group or the server while no access rule is about it. It needs `--admin`. | `allow`, if your rules come from a Kafka cluster with `allow.everyone.if.no.acl.found=true`. |
| `--threads NUMBER` | One for each processor, at most 4 | Threads that serve the connections of clients. | If four threads are not enough for the connections, or if other programs need the processors. In our tests, eight threads needed up to 40 percent more CPU time than four, for at most 3 percent more throughput. |
| `--metrics ADDRESS` | None | IP address and port for monitoring over HTTP. `/metrics` is for Prometheus, `/live` and `/ready` are health checks. `/ready` returns 503 while the server starts and while the disk is full. There is no authentication. | For monitoring. `127.0.0.1:9308` is reachable only from the same machine. |
| `--version`, `--help` | | Prints the version or the options, and ends. | |

An option and its value are two words: `--data /var/lib/velocior`. The form `--data=/var/lib/velocior` is refused. There is no configuration file, and velocior
defines no environment variables. Live settings override the corresponding startup values. The options are in the line `ExecStart` of
[the systemd unit](../packaging/velocior.service) and under `command` in [the compose file](../packaging/compose.yml).

The exit code is 0 after `SIGTERM` or Ctrl+C, 1 if the server could not start, for example because its address is in use, and 2 if an option is wrong. With
`--follow` it is also 1 if records are still missing at the end.

## Group settings

Use Kafka's `kafka-configs.sh` while clients are connected. For example, give consumers in the `orders` group 50 seconds
to send a heartbeat, check the result, then restore the inherited timeout.

```sh
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name orders --alter --add-config consumer.session.timeout.ms=50000
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name orders --describe --all
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type groups --entity-name orders --alter --delete-config consumer.session.timeout.ms
```

## Broker settings

For a broker setting, use `--entity-type brokers` with `--entity-default` for the cluster or `--entity-name 1` for broker 1.
The first value found wins, in order from the group to the broker, the cluster, the startup option and the built-in default.
With access rules, reading needs DescribeConfigs and writing needs AlterConfigs on the group or, for a broker setting, the cluster.

A change takes effect without disconnecting clients. Session times apply when a member joins or renews its session.
If a value is invalid, none of the changes for that resource take effect. Changes survive a restart and have the same
power loss guarantee as records under `--confirm`. Incompatible startup values prevent the server from starting.

| Broker setting | Default | Effect |
| --- | --- | --- |
| `num.partitions` | `--partitions` | Number of partitions for new topics without an explicit count, from 1 to 100,000. Existing topics keep their partitions. |
| `auto.create.topics.enable` | `--auto-create` | Set to `true` or `false` to allow or prevent creation by a metadata request. |
| `log.cleaner.compaction.strategy` | offset | Default choice of record for each key on compacted topics. |
| `log.cleaner.compaction.strategy.header` | version | Default header name for the header strategy. |
| `message.max.bytes` | 1048588 | Largest batch in bytes for topics without their own `max.message.bytes`, including existing topics. A produce request keeps the limit it started with. |
| `velocior.max.log.bytes` | `--max-log-size` | Retention budget in bytes, at least 1000000000, or `-1` for unlimited. Lowering it starts cleanup in the background. Allow extra disk space for journal and spare files. |
| `transaction.max.timeout.ms` | 900000 | Longest time that a producer may ask for to finish a transaction, in milliseconds. A producer that asks for more is refused. Flink asks for 3600000 (one hour) unless its `transaction.timeout.ms` is set. |
| `transaction.two.phase.commit.enable` | false | Whether a producer may keep a transaction open without a time limit, until it has decided together with a database ([KIP-939](https://cwiki.apache.org/confluence/x/qxU0Dw)). The producer also needs the right `TwoPhaseCommit` on its transactional id. See [Transactions together with a database](MIGRATION.md#transactions-together-with-a-database). |
| `transactional.id.expiration.ms` | 604800000 | How long a transactional id is remembered that nobody uses, in milliseconds. After that its producer has to start again. |
| `producer.id.expiration.ms` | 86400000 | How long a partition remembers a producer that sends nothing, in milliseconds. So long a batch that is sent again is recognized. A producer with an open transaction is never forgotten. |
| `group.min.session.timeout.ms`, `group.max.session.timeout.ms` | 6000, 1800000 | Range of session times for classic groups in milliseconds. |
| `group.max.size`, `group.consumer.max.size` | 2147483647 each | Maximum members per classic group and per consumer group, respectively. Lowering a limit does not evict members. |
| `group.consumer.session.timeout.ms` | 45000 | How long a consumer may stay silent, in milliseconds. |
| `group.consumer.min.heartbeat.interval.ms`, `group.consumer.heartbeat.interval.ms` | 5000 each | Minimum and usual time between heartbeats, in milliseconds. The interval must be shorter than the session. |
| `group.consumer.assignment.interval.ms` | 1000 | Minimum time in milliseconds between assignments when consumers join. As long as nobody sets it, the wait ends earlier, once no consumer has joined for 100 ms. Zero: no wait. |
| `group.coordinator.rebalance.protocols` | `classic,consumer` | Use `classic` to disable the consumer protocol for new clients. |

| Group setting | Default | Effect |
| --- | --- | --- |
| `consumer.session.timeout.ms`, `consumer.heartbeat.interval.ms`, `consumer.assignment.interval.ms` | Inherited | Override the corresponding broker setting for one consumer group. The minimum heartbeat interval still applies. |
| `share.auto.offset.reset` | `latest` | Stores `earliest` or `latest`. Share consumption is not available yet. |

## Topic settings

Names, defaults and allowed values are those of Kafka 4.4.

### Settings with an effect

| Setting | Default | Allowed values | Effect |
| --- | --- | --- | --- |
| `cleanup.policy` | `delete` | `delete`, `compact`, or both with a comma | `delete`: records are removed when they exceed `retention.ms` or `retention.bytes`. `compact`: the newest record of each key stays, and older ones are removed. A record with a key and without a value deletes the key. A batch that has a record without a key is refused with error 87, `INVALID_RECORD`, and so is `kafka-delete-records.sh`. Both: records are compacted, and those that exceed the retention are removed too. |
| `retention.ms` | `604800000` (7 days) | `-1` or more | How long records are kept, in milliseconds. The age counts from the time in the records. `-1`: no limit. |
| `retention.bytes` | `-1` | `-1` or more | How many bytes each partition keeps. `-1`: no limit. |
| `min.cleanable.dirty.ratio` | `0.5` | `0` to `1` | With `compact`: a partition is compacted when this share of its bytes is new since the last time. |
| `compaction.strategy` | `offset` | `offset`, `timestamp`, `header` | Keep the highest offset (also for an empty setting), record timestamp or header value. Ties go to the highest offset. |
| `compaction.strategy.header` | `version` | 1 to 1,024 bytes | Use the last header with this name. Its value is a signed 64-bit integer in big-endian order. A missing, null or wrongly sized value ranks below every number. |
| `min.compaction.lag.ms` | `0` | `0` or more | With `compact`: records stay for at least this long, in milliseconds. |
| `max.compaction.lag.ms` | `9223372036854775807` (no limit) | `1` or more | With `compact`: after this time a record is compacted, however small the share of new records is. |
| `delete.retention.ms` | `86400000` (1 day) | `0` or more | With `compact`: how long the marker of a deleted key stays, so that consumers can learn that the key is gone. |
| `max.message.bytes` | `1048588` | `0` to `2147483647` | The largest batch of records in bytes, as the producer sends it. Larger ones are refused. A batch above 64 MiB is always refused. |
| `message.timestamp.type` | `CreateTime` | `CreateTime`, `LogAppendTime` | `CreateTime`: records keep the time of the producer. `LogAppendTime`: the server replaces it with the time of arrival. |
| `message.timestamp.before.max.ms` | `9223372036854775807` (no limit) | `0` or more | With `CreateTime`: a batch is refused if its first record is older than this, in milliseconds. |
| `message.timestamp.after.max.ms` | `3600000` (1 hour) | `0` or more | With `CreateTime`: a batch is refused if one of its records is further in the future than this, in milliseconds. |

The server checks retention every five minutes and removes records in groups. Some records therefore stay longer than `retention.ms`, and a partition can be larger
than `retention.bytes`. If a transaction is open for longer than `retention.ms`, no record of its partitions is removed for its age until the transaction ends.
`retention.bytes` still applies to it, so that one open transaction cannot fill the disk.

All partitions share the files on the disk. Once half of a file is no longer needed, the server writes the rest into a new file and deletes the old one. A topic that
keeps its records for years therefore does not hold the disk space of the others.

**Compaction.** The newest records of all topics lie in the chunk that is being written, and compaction takes them once the chunk is full. On a server with few new
records, several versions of a key can therefore stay for a long time. `max.compaction.lag.ms` sets a limit for that: the server then ends the chunk early, at most
every ten seconds. Offsets do not change, and a compressed batch is compressed again in the same way.

For compatibility with Kafka clients, `CreateTopics` returns the two compaction strategy settings only when set on the topic or broker.
`DescribeConfigs` also shows their built-in defaults.

On a compacted topic a change of order applies on the next pass. It cannot restore discarded records. For example, with the header strategy a delayed
version 8 cannot replace version 9, even if version 9 deletes the key. Consumers rebuilding state before compaction need to compare versions too.
After a delete marker expires, an older version arriving later can create the key again.

**Labels.** A setting whose name begins with `label.`, such as `label.owner=billing`, is a note about the topic. The server only keeps it. The name can have up to
100 bytes after `label.`, and the value up to 1,024. Kafka does not allow such settings.

### Settings without an effect

The other topic settings of Kafka are accepted so that existing tools and scripts work. They change nothing. The server still checks the value: `segment.bytes=5`,
for example, is refused.

| Settings | Reason |
| --- | --- |
| `compression.type`, `compression.gzip.level`, `compression.lz4.level`, `compression.zstd.level` | Batches are stored the way the producer compressed them. |
| `segment.bytes`, `segment.ms`, `segment.jitter.ms`, `segment.index.bytes`, `index.interval.bytes`, `preallocate`, `file.delete.delay.ms`, `flush.messages`, `flush.ms` | They describe the files of Kafka. When records have to be on disk is decided by `--confirm`. |
| `min.insync.replicas`, `unclean.leader.election.enable`, `leader.replication.throttled.replicas`, `follower.replication.throttled.replicas` | One server keeps one copy. |
| `remote.storage.enable`, `remote.copy.lag.bytes`, `remote.copy.lag.ms`, `remote.log.copy.disable`, `remote.log.delete.on.disable`, `local.retention.bytes`, `local.retention.ms` | All records stay on the disk of the server. |
| `errors.deadletterqueue.group.enable`, `max.decompressed.message.bytes` | The server has no use for them. |

### Unknown settings

A name that is not on this page is refused with `Unknown topic config name`, and a value that is not allowed with `Invalid value`. The topic is then not created, or
it keeps the settings it had.

`--follow` leaves out settings of the source that velocior does not accept. If one of them is `cleanup.policy`, `retention.ms` or `retention.bytes`, the copy of the
topic keeps all its records.

## Show and change topic settings

`kafka-topics.sh` creates a topic with settings and shows the ones that were set:

```sh
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3 --config retention.ms=86400000
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

`kafka-configs.sh` shows and changes the settings of an existing topic:

```sh
# Show the settings that were set. With --all it also shows the defaults
kafka-configs.sh --bootstrap-server localhost:9092 --describe --topic orders
# Keep records for 7 days, and at most 1 GiB in each partition
kafka-configs.sh --bootstrap-server localhost:9092 --alter --topic orders --add-config retention.ms=604800000,retention.bytes=1073741824
# Return to the default
kafka-configs.sh --bootstrap-server localhost:9092 --alter --topic orders --delete-config retention.bytes
```

A value with a comma needs brackets: `--add-config 'cleanup.policy=[compact,delete]'`. A change applies at once and stays after a restart.

One server keeps one copy, so a `--replication-factor` above 1 is refused.

To give new topics four partitions by default on broker 1, inspect the result and then restore the inherited value, run

```sh
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 1 --alter --add-config num.partitions=4
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 1 --describe --all
kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 1 --alter --delete-config num.partitions
```

## Limits for clients

A client can have a limit for the bytes that it sends or reads each second, so that one application does not take the server away from the others. The limits are the
quotas of Kafka, and `kafka-configs.sh` sets, shows and removes them:

```sh
# The application with the client ID "report" reads at most 10 MB a second
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type clients --entity-name report --add-config consumer_byte_rate=10000000
# Every other client ID sends at most 50 MB a second
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type clients --entity-default --add-config producer_byte_rate=50000000
# Show the limits, and remove one
kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type clients
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type clients --entity-name report --delete-config consumer_byte_rate
```

| Limit | Meaning |
| --- | --- |
| `producer_byte_rate` | Bytes of records that the client sends each second |
| `consumer_byte_rate` | Bytes of records that the client reads each second |
| `request_percentage` | Time that the threads for connections work for the client, measured in percent of one processor |
| `controller_mutation_rate` | Partitions that the client creates or deletes each second |

A limit belongs to a client ID, to a user who has [signed in](ENCRYPTION.md#switch-on-sign-in) (`--entity-type users`), or to a client ID of a user (both). If several fit,
the one that names the client most exactly counts, in the order of Kafka. All connections with the same limit share it.

A client above its limit is told to wait, as with Kafka, and no record is refused. Only new topics and partitions are: the client gets an error and tries again by itself.
After a silence it may send or read as much at once as in one second. With Kafka it is ten seconds in the default setting, so a client is above its limit for longer
there.

A limit counts as soon as the command ends, also for clients that are connected already, and it is still there after a restart. `tests/limits/run.sh` sets the same limits
on Kafka and velocior, compares what the tools show and measures the speed of a producer.

## Settings of producers and consumers

Clients keep their configuration. These settings work differently than with Kafka:

| Setting | With velocior |
| --- | --- |
| `acks` | `1` and `all` mean the same: the server answers once the record counts as stored, which `--confirm` decides. |
| `transactional.id` | As in Kafka, but the end of a transaction takes no offset: [Transactions](MIGRATION.md#transactions). |
| `isolation.level` | As in Kafka. With `read_uncommitted`, a consumer can receive fewer records of aborted transactions, because velocior removes them early. |
| `auto.offset.reset` | `latest` does not apply to partitions that are added to a topic while a group reads it: the group begins with their first record. Kafka forgets the offsets of a group that was away for 7 days and then applies this setting. velocior keeps a committed offset for as long as the records after it. |
