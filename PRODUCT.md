# What this is

velocior is a source-available streaming platform that takes the place of Apache Kafka, for people who want Kafka's clients and tools without Kafka's weight.

**For** a developer who needs a durable event stream on a laptop or one small server today, and a platform team that runs clusters tomorrow.

**The main job:** change the address in the client configuration, and everything keeps working, faster and with the data on disk.

## Rules the product keeps

1. Acknowledged means on disk, unless the owner of the server asks for Kafka's weaker promise.
2. Kafka clients work unchanged. A difference is a defect.
3. Nothing has to be configured before the first message.
4. A claim is published only with the script that proves it, at the same guarantee for everyone, including where others win.
5. The program in this repository is free to use, also in production, and its source is public under the PolyForm Perimeter License 1.0.1. No limit on cores, no feature behind a key. Nobody may use it for a product that competes with velocior. A paid edition with further features may follow. It has a repository of its own.

## Not in scope

A language of its own for clients, a hosted service, running connectors inside the broker.

## Terms

| Term | Meaning |
| --- | --- |
| Record, batch, topic, partition, offset, group | As in Kafka |
| Journal | Where every change goes first, for all partitions together |
| Chunk | A part of the journal, 64 MB. A full one becomes a segment |
| Lane | One of the files a chunk lies in |
| Group commit | All records that go to the journal in one write |
| Segment | A chunk with an index, or its records sorted by partition. It never changes |
| Settle | Turn a full chunk into a segment |
| Cell | A part of all partitions and groups that makes its decisions alone, under one lock. There is one so far, called the core in the code |
| Home | The cell that also decides about topics and their settings |
| Directory | What everybody may know about topics. Threads read it without asking a cell |
| Front | What a network thread does with a request before and after the decision |
| Helper | A thread that reads large requests and writes long answers |
| Run | The time from one start of the server to the next |

## Decisions

- 2026-12-25 One journal for all partitions, in files whose blocks were written before. Reason: `bench/disk`.
- 2026-12-25 One thread at a time makes all decisions. Reason: speed, and tests that can be replayed.
- 2026-12-26 A chunk of the journal becomes the segment. Reason: large streams are written once.
- 2026-12-26 Kafka's promise as a choice (`--confirm system`), on disk stays the default. Reason: a fair comparison, and it is what Kafka users have.
- 2026-12-25 Messages generated from Kafka's definitions. Reason: every version right, no dependency.
- 2026-12-26 Many cells instead of one lock. Reason: with one lock, 16 cores were slower than 8.
- 2026-12-26 Everything that is no decision happens in the network threads. Reason: the lock was held 90% of the time at 8 cores.
- 2026-12-25 No async runtime. Network threads wait on sockets directly, so it also runs where io_uring is blocked, as in Docker by default.
- 2026-12-26 The name is velocior, Latin for faster, always in lower case. Look and language: `brand/README.md`. Reason: the owner chose it, and velocior.io and velocior.dev are ours. The site is at velocior.io, the other address leads there.
- 2026-12-27 Public pages use formal language and plain charts, and the fox appears only in the logo. Reason: a page has to help readers decide, and effects got in the way.
