# What this is

An open source streaming platform that takes the place of Apache Kafka, for people who want Kafka's clients and tools without Kafka's weight.

**For** a developer who needs a durable event stream on a laptop or one small server today, and a platform team that runs clusters tomorrow.

**The main job:** change the address in the client configuration, and everything keeps working, faster and with the data on disk.

## Rules the product keeps

1. Acknowledged means on disk.
2. Kafka clients work unchanged. A difference is a defect.
3. Nothing has to be configured before the first message.
4. A claim is published only with the script that proves it, at the same guarantee for everyone, including where others win.
5. The whole program is open source under the Apache License 2.0. No limit on cores, no feature behind a key.

## Not in scope

A language of its own for clients, a hosted service, running connectors inside the broker.

## Terms

| Term | Meaning |
| --- | --- |
| Record, batch, topic, partition, offset, group | As in Kafka |
| Journal | The ring on disk that makes records durable first |
| Group commit | All records that go to the journal in one write |
| Segment | A file with settled records, sorted by partition |
| Settle | Move records from the journal into a segment |
| Core | The one thread that makes all decisions |

## Decisions

- 2026-12-25 One journal for all partitions, reused for ever. Reason: `bench/disk`.
- 2026-12-25 One thread owns all state. Reason: speed without locks, and tests that can be replayed.
- 2026-12-25 Messages generated from Kafka's definitions. Reason: every version right, no dependency.
- 2026-12-25 No async runtime. Network threads wait on sockets directly, so it also runs where io_uring is blocked, as in Docker by default.
