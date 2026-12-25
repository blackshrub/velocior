# Design

One program that speaks the Kafka protocol. Existing Kafka clients and tools work with it unchanged.

This document says how it is built and why. Numbers come from `bench/` and name the machine they were taken on.

## What has to be true

1. An acknowledged record is on disk. Not in the page cache, on disk. This is the default, not an option.
2. One binary, no JVM, nothing to tune before the first message.
3. The cost of a partition is a few hundred bytes of memory. No file handles, no threads.
4. Starting takes the same time after a clean stop, a crash or a power cut, and does not grow with the stored data.
5. Every rule above has a test that tries to break it.

## The shape

```
 clients ──► network threads ──► core ──► journal writers ──► journal (a ring, reused for ever)
              sockets, framing,   all        parallel,
              checksums, replies  decisions  each write is durable
                  ▲                │
                  │                └──► settler ──► segments (sorted by partition, never changed)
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

Work that costs time happens around it. Network threads split the bytes into requests, check every checksum and send the replies. Writer
threads carry the journal to the disk. A settler thread builds segments.

### One journal for all partitions

Kafka keeps files per partition and leaves it to the operating system when they reach the disk. Asking Kafka to flush each batch means one
flush per partition, so the promise becomes expensive exactly when there are many partitions.

Here every partition writes to the same journal. Whatever arrived while the last write was on its way goes out in the next one, for all
partitions together. The batch grows with the load by itself, so there is nothing to tune.

The journal is a ring of fixed size, and its blocks were all written before. This matters more than it looks. A write into fresh space makes
the file system record that the space is now in use, which costs extra writes and a second flush. A write into reused space is one single
write. Measured on ext4 on a virtual SSD (`bench/disk`), each write durable:

| 64 KB writes | Writes/s | p50 | p99 |
| --- | --- | --- | --- |
| Page cache and fdatasync, one at a time | 193 | 4.50 ms | 7.71 ms |
| Direct, fresh space, 4 at a time | 496 | 8.13 ms | 9.81 ms |
| **Direct, reused space, 4 at a time** | **1,874** | **2.06 ms** | **4.40 ms** |

Several writes travel at the same time. A record is acknowledged when its own write and all writes before it are complete, so what survives a
crash is always an unbroken beginning.

Each group of records carries the checksum of the group before it. After a crash, reading stops at the first group that does not continue the
chain. An old group from the previous round of the ring can never be mistaken for a new one.

### Segments sorted by partition

The journal is small, so its content has to move on. When enough has gathered, the settler writes it into a segment: one file in which the
records of each partition lie next to each other, followed by an index. The records are still in memory at that point, so nothing is read back.

- Reading old data of one partition is one long read, however many partitions shared the journal.
- A segment never changes. It can be copied to object storage as it is.
- Expired data of one partition is given back to the file system by punching a hole. No file is written again.
- Together with the segment a snapshot of the state is stored. Starting means reading the snapshot and the part of the journal after it.

Every record is written twice, once to the journal and once to a segment. Kafka writes once and flushes later. Large batches will go straight
to their segment with only a note in the journal (see the plan), which brings this close to one.

The settler spreads its writes over the time it has, so that they do not get in the way of the journal.

### Reading

New records are still in memory, and consumers that keep up are served from there without copying. Older records come from segments. A network
thread asks the operating system for data only if it is in the page cache already. If it is not, a reader thread fetches it. One consumer that
reads from last week does not slow down anybody else.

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

- **Simulation.** The core runs against a simulated disk that loses, tears and reorders what was not durable. Random clients produce, consume,
  retry and crash. After every crash: each acknowledged record is there once, in order, and nothing was made up.
- **Real programs.** Kafka's own command line tools and the common client libraries run against the real binary.
- **Real crashes.** The process is killed under load, started again and checked.
- **Speed.** Kafka's own load tools, the same settings and the same promise for every broker, with the script in the repository.
