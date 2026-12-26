# Design

One program that speaks the Kafka protocol. Existing Kafka clients and tools work with it unchanged.

This document says how it is built and why. Numbers come from `bench/` and name the machine they were taken on.

## What has to be true

1. An acknowledged record is on disk. Not in the page cache, on disk. That is the default. Who prefers Kafka's weaker promise can ask for it.
2. One binary, no JVM, nothing to tune before the first message.
3. The cost of a partition is a few hundred bytes of memory. No file handles, no threads.
4. Starting takes the same time after a clean stop or a crash, and does not grow with the stored data.
5. Every rule above has a test that tries to break it.

## The shape

```
 clients ──► network threads ──► core ──► writers ──► journal: a chain of chunks
              sockets, framing,   all                    │
              checksums, replies  decisions              ▼ a chunk that is full
                  ▲                                   segment: sorted, or just an index next to the chunk
                  └── reads: memory, or a reader thread for older data
```

### One owner for every decision

All state that changes belongs to the core: topics, offsets, producers, groups, waiting fetches. It takes messages in, gives messages out,
and never touches a socket, a file or a clock. The time is part of each message.

One thread at a time runs the core, and no thread belongs to it. Whoever has work for it takes it, and also handles what other threads left
in the meantime. With few messages, none of them waits for another thread to wake up. With many, the work of all threads is done in one go.

That gives two things at once. It is fast, because a decision costs a few hundred nanoseconds and nothing in it waits. And it can be
tested like a calculation: the same messages in the same order always give the same result, so a test can run years of crashes in minutes
and replay any failure from its number.

Work that costs time happens around it. Network threads split the bytes into requests, check every checksum and send the replies. Others
carry the journal to the disk, and one thread turns full chunks into segments.

### One journal for all partitions

Kafka keeps files per partition and leaves it to the operating system when they reach the disk. Asking Kafka to flush each batch means one
flush per partition, so the promise becomes expensive exactly when there are many partitions.

Here every partition writes to the same journal. Whatever arrived while the last write was on its way goes out in the next one, for all
partitions together. The batch grows with the load by itself, so there is nothing to tune.

The journal is a chain of *chunks*, files of 64 MB, and all their blocks were written before the first use. This matters more than it looks. A
write into fresh space makes the file system record that the space is now in use, which costs extra writes and a second flush. A write into
used space is one single write. Measured on ext4 on a virtual SSD (`bench/disk`), each write durable:

| 64 KB writes | Writes/s | p50 | p99 |
| --- | --- | --- | --- |
| Page cache and fdatasync, one at a time | 193 | 4.50 ms | 7.71 ms |
| Direct, fresh space, 4 at a time | 496 | 8.13 ms | 9.81 ms |
| **Direct, used space, 4 at a time** | **1,874** | **2.06 ms** | **4.40 ms** |

A thread makes the next chunks ready ahead of time, and files that are not needed any more are used again.

Several writes travel at the same time. A record is acknowledged when its own write and all writes before it are complete, so what survives a
crash is always an unbroken beginning.

Each group of records carries the checksum of the group before it. After a crash, reading stops at the first group that does not continue the
chain. An old group from an earlier use of the same file can never be mistaken for a new one.

### The weaker promise

With `--confirm system`, a record counts once the operating system has it, as in Kafka's default. It survives a crash of the program, but the
last moments before a power cut may be lost. What is left then is still an unbroken beginning, for all partitions together. A file named
`flushed` says up to which segment everything is certainly on disk, and a start checks every checksum after it.

Two things decide the speed here:

- A system lets only one thread at a time write to a file. So a chunk lies in several files, its *lanes*, and each write on its way has one
  for itself. The chain of checksums leads from lane to lane, so there is still one order for everything.
- A disk that cannot keep up makes the system stop every writer, for seconds at a time. The server slows down before that happens. The more
  data waits for the disk, the slower the next write goes, and a write that has to wait does so on a thread that no client depends on.

### A chunk becomes a segment

A full chunk turns into a segment, and there are two ways:

- **Long pieces stay.** If most records of the chunk already lie together in pieces of 32 KB or more, its files stay where they are. One small
  file is added: a sorted copy of the short pieces, an index and a snapshot of the state. These records are written once.
- **Short pieces are sorted.** With many partitions and small batches, the records are written again, each partition in one piece. The records
  are still in memory at that point, so nothing is read back. The files of the chunk are used again for the journal.

Finding a piece costs a disk about as much time as reading 32 KB, so reading stays fast both ways, and large streams do not pay for a second
write.

- A segment never changes. It can be copied to object storage as it is.
- A segment goes once all its records are expired, and its files are used again for the journal. As long as one partition still needs it, the
  whole segment stays. Giving back a part of a segment is planned.
- Starting means reading the snapshot of the last segment and the journal after it. Nothing about older segments is read or kept in memory.

Work in the background goes in small steps, so that it does not get in the way of the journal.

### Reading

New records are still in memory, and consumers that keep up are served from there without copying. Older records come from segments, and only
reader threads touch those. One consumer that reads from last week does not slow down anybody else.

A fetch that finds nothing waits in the core and is answered the moment its records are durable.

## Protocol

The messages are generated from Kafka's own definitions (`protocol/messages`, Apache License 2.0), so that every field of every version is
right. Reading a request copies nothing: names and records point into the bytes that arrived.

Record batches are stored exactly as the producer sent them, compressed or not. The broker fills in the offset, checks the checksum and leaves
the rest alone.

## Clusters (planned)

Partitions are grouped into a few hundred placement groups, and each group is replicated by consensus. Heartbeats, elections and journals are
shared by the group, so a million partitions cost as much as a few hundred. The journal write is the same write that replication needs, no
second log. The first cluster version comes only after the single broker passes its crash tests.

## More protocols on the same data (planned)

A compacted topic is a table. With the journal as the only source of truth, the same record can be read by a Kafka consumer, looked up through
the Redis protocol and found by a search, in the order it was written and without a pipeline in between.

## How it is tested

- **Simulation (in work).** The core runs against a simulated disk that loses, tears and reorders what was not durable. Random clients
  produce, consume, retry and crash. After every crash: each acknowledged record is there once, in order, and nothing was made up.
- **Real programs.** Kafka's own command line tools and the common client libraries run against the real binary.
- **Real crashes.** The process is killed under load, started again, and every confirmed record is compared (`bench/lab.sh kill`).
- **Speed.** One load tool (`bench/load`), the same settings and the same promise for every broker, with the script in the repository.
