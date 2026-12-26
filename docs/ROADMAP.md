# Roadmap

Kafka plans in public. Before each of our releases we read its proposals (KIPs), its release plan and the issues with the most votes, and move
what people wait for to the top of this list. State of Kafka in this document: 26 December 2026, with 4.4 as the current version.

Each line says how far it is here:

- **Works**: a test in this repository shows it, and the line names the test.
- **Building**: the code is there, the proof is not.
- **Planned**: not started.

There are no dates. The order is the order of the work.

## First release: one server

For everyone who runs one Kafka server today, or would like to.

| What you get | In Kafka | Here |
| --- | --- | --- |
| A confirmed record is on disk | Confirmed once the system has it in memory. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md) recommends to leave flushing to the system | Works: `bench/lab.sh kill` for a killed server, `tests/simulation` for power cuts |
| Ready 40 to 60 ms after the start, without a format step. After a crash under load, 0.08 to 0.15 s | 7.1 to 7.7 s with formatting, 4.4 to 4.9 s after that, 14.4 to 15.1 s after a crash. [KIP-1262](https://cwiki.apache.org/confluence/x/joE8G) removes the format step, planned for 4.5 | Works: `bench/lab.sh start`, `kill` |
| 5 MB of memory without load | 404 to 416 MB | Works: `bench/lab.sh start` |
| A full disk stops nobody. Producers wait, consumers go on, and everything continues once there is space | With one data folder the server shuts down. [KIP-1201](https://cwiki.apache.org/confluence/x/Nw9JFg) is under discussion | Works: `bench/lab.sh full` |
| A new group reads after 0.65 s, and most of that is the start of the client | 3.6 to 4.9 s. It waits [3 s](https://github.com/apache/kafka/blob/4.4/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorConfig.java) for more members by default | Works: `bench/lab.sh groups` |
| No record is skipped when a topic gets more partitions | A group that reads new records only missed 25 of 41 in the same test. The [documentation](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) warns that consumers can miss records. [KIP-1327](https://cwiki.apache.org/confluence/x/KY4mGQ) was withdrawn, [KIP-1282](https://cwiki.apache.org/confluence/x/mIY8G) is under discussion | Works: `bench/lab.sh grow` |
| A group finds its place again for as long as the records after it are there | Its offsets are deleted seven days after the last member left. [KIP-1411](https://cwiki.apache.org/confluence/x/XoUmGQ) is under discussion | Building |
| How far each group is behind, and the size of every partition, from the server itself | Needs another program. [KIP-999](https://cwiki.apache.org/confluence/x/nwqZE) is a draft, [KIP-1257](https://cwiki.apache.org/confluence/x/MAEXG) is accepted and in no release | Planned |
| One limit for all topics together, so the disk does not run full in the first place | Limits per partition only. [KAFKA-1489](https://issues.apache.org/jira/browse/KAFKA-1489), open since 2014 | Planned |
| Labels of your own on a topic, such as its owner | [KAFKA-5072](https://issues.apache.org/jira/browse/KAFKA-5072), open since 2017 | Works: `bench/lab.sh labels` |
| Reading old records does not slow down new ones | Reads from disk can hold up a network thread. [KAFKA-7504](https://issues.apache.org/jira/browse/KAFKA-7504), open since 2018 | Building |
| 100,000 partitions on one small server | Each partition has a folder with files that stay open | Planned |

## Second release: what developers have asked for since 2015

All of it works with the Kafka clients people already have. No new library.

| What you get | In Kafka | Here |
| --- | --- | --- |
| Filtered topics. `orders-eu` shows the records of `orders` with the header `region=eu`, and only those cross the network | [KAFKA-6020](https://issues.apache.org/jira/browse/KAFKA-6020), open since 2017 | Planned |
| Records that arrive later: a header says when | [KIP-1277](https://cwiki.apache.org/confluence/x/0oc8G) is under discussion | Planned |
| Write only if nobody was faster, for event sourcing | [KAFKA-2260](https://issues.apache.org/jira/browse/KAFKA-2260) and [KIP-27](https://cwiki.apache.org/confluence/x/CwydAw), open since 2015 | Planned |
| Queues where records with the same key stay in order | [KIP-1414](https://cwiki.apache.org/confluence/x/t4bcGw) is a draft | Planned |
| Queues that wait longer after each failure before they try again | [KIP-1395](https://cwiki.apache.org/confluence/x/KgeWGw) is accepted and in no release | Planned |
| Records that keep failing go to a topic of their own | Since 4.4 | Planned |
| The new protocol for consumer groups, where a change does not stop the others | Since 4.0 | Planned |
| Transactions, also together with a database (two-phase commit) | Transactions since 0.11. [KIP-939](https://cwiki.apache.org/confluence/x/qxU0Dw) for databases is accepted and in no release | Planned |
| Compaction that keeps the newest version, even if it arrived first | [KIP-280](https://cwiki.apache.org/confluence/x/AFeHB), accepted and in no release. [KAFKA-7061](https://issues.apache.org/jira/browse/KAFKA-7061), open since 2018 | Planned |
| The server refuses records that do not match the schema | [KIP-940](https://cwiki.apache.org/confluence/x/MRc0Dw) is under discussion | Planned |
| New TLS certificates are used as soon as the file changes | Somebody has to tell the server. [KAFKA-10731](https://issues.apache.org/jira/browse/KAFKA-10731), open since 2020 | Planned |
| A client without TLS on a TLS port gets a closed connection | Java clients run out of memory. [KAFKA-4090](https://issues.apache.org/jira/browse/KAFKA-4090), open since 2016 | Planned |
| A console in the browser, in the same program | None included | Planned |
| Runs directly on Windows and macOS | Windows is [not well supported](https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md). [KAFKA-2170](https://issues.apache.org/jira/browse/KAFKA-2170), open since 2015 | Planned |

## Third release: more than one server

| What you get | In Kafka | Here |
| --- | --- | --- |
| Load moves to where there is room by itself | The [included tool](https://github.com/apache/kafka/blob/4.4/docs/operations/basic-kafka-operations.md) cannot work out a plan | Planned |
| One command takes a server out | An administrator writes the plan. [KAFKA-1753](https://issues.apache.org/jira/browse/KAFKA-1753), open since 2014 | Planned |
| A copy in another cluster, with the same offsets | [KIP-1279](https://cwiki.apache.org/confluence/x/LYs8G) is accepted and in no release | Planned |
| Several teams on one cluster, each with topics and groups of its own | [KIP-1134](https://cwiki.apache.org/confluence/x/eI1EF) is under discussion | Planned |
| Back to the previous version if an update goes wrong | [KIP-1155](https://cwiki.apache.org/confluence/x/sQq9F) is under discussion | Planned |
| Fewer partitions than before | Not possible. [KIP-694](https://cwiki.apache.org/confluence/x/cyvZCQ) is under discussion | Planned |

## Fourth release: object storage

| What you get | In Kafka | Here |
| --- | --- | --- |
| Topics that live in object storage and need no copies on local disks | [KIP-1150](https://cwiki.apache.org/confluence/x/agyWF) is accepted and in no release | Planned |
| Compacted topics too | Excluded from tiered storage. [KIP-1272](https://cwiki.apache.org/confluence/x/bYM8G) is under discussion | Planned |
| Topics that a database can read as tables | [KIP-1008](https://cwiki.apache.org/confluence/x/XBCZE), Parquet inside of Kafka's files, is under discussion | Planned |

After that: the same records through the protocols of Redis, a search engine and Postgres.

## Where Kafka is ahead today

Kafka has clusters, transactions, queues, compaction, access control and fifteen years of use in production. This project has none of these
yet. If you need one of them now, use Kafka.

While the disk is saturated for a long time, the slowest one percent of our confirmations takes longer than in Kafka. We work on it.

## Missing something?

Open an issue and link the Kafka issue or proposal you wait for. Those with the most interest move up.
