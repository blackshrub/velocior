# Design: one log for all partitions

velocior is one program that receives records from producers, stores them and delivers them to consumers. It uses the Kafka protocol, so existing Kafka clients
and tools work with it unchanged. Further protocols for the same data are planned.

This document describes the architecture and the reasons for it. Parts that do not exist yet are marked *planned*. Numbers come from `bench/` and name the machine
on which they were measured.

*In development:* several cells and readers. Until they are available, one lock protects all decisions, and only those: the directory and the front
work without it.

## Requirements

1. An acknowledged record is on disk, not only in the page cache. This is the default. The durability of Kafka's default can be selected with `--confirm system`.
2. One program without a Java runtime, ready for the first message without configuration.
3. Throughput increases with the number of cores, up to all cores of the machine.
4. A partition needs a few hundred bytes of memory, no file handles and no threads.
5. The start takes the same time after a clean stop and after a crash, independent of the amount of stored data.
6. The only limits are those of the machine: memory, disk, files. Clients with low usage have priority over clients with high usage.
7. Each of these requirements has a test that tries to violate it.

## Overview

```
 clients ──► network threads ──────────► cells ──────────► log: a chain of chunks
              sockets, protocols,         decisions           │
              checksums, readers,         one lock each       ▼ a chunk that is full
              names of topics            ┌──┬──┬──┬──┐      segments: sorted, or just an index next to the chunk
                  ▲                      └──┴──┴──┴──┘        │
                  └── new records from memory, old ones from segments ◄──┘
```

### Cells

A decision is what cannot be undone or done twice: which offset a record gets, whether it was sent before, who belongs to a group, where a group
has read up to. All of that lives in *cells*. A cell takes messages in and gives messages out. It never touches a socket, a file or a clock. The
time is part of each message.

Every partition belongs to one cell, and so does every group. One cell, the *home*, also holds the topics and their settings. A cell has a lock and
no thread. A thread with a message for a cell takes the lock and also handles the messages that other threads have left there in the meantime. With few messages, none
of them waits for another thread to wake up. With many for the same cell, the work of all threads is done in one go.

This has two advantages. It is fast, because a decision is short and nothing in it waits. It can also be tested like a calculation: the same
messages in the same order always give the same result, so a test can run years of crashes in minutes and replay any failure from its number.

The first version had one lock for everything. Measured with 100-byte records from 256 clients, on two Xeon 6138 at 2.0 GHz:

| Cores for the server | 4 | 8 | 16 | 32 |
| --- | --- | --- | --- | --- |
| Requests a second with one lock | 382,000 | 552,000 | 464,000 | 397,000 |
| Time in which the lock is held | 53% | 90% | 95% | 96% |

A decision takes 0.65 µs if one core makes all of them, and 1.4 to 3.2 µs if the lock moves from core to core. Sixteen cores are slower than eight.
In a trial with 32 threads, one lock allowed 247,000 decisions a second and 256 locks 1,877,000.

Two rules keep cells independent of each other:

- No thread holds the locks of two cells at the same time.
- A cell tells another one about a change only after that change is safe. So cells need no common order, and after a crash none of them knows of
  something that never happened.

### Directory of topics

Every request names topics, and topics change rarely. So the home decides about them, and once a change is safe it appears in the *directory*, a
table that all network threads read without asking a cell. A question for metadata is answered right there.

A topic holds its partitions as runs of numbers, called *slots*: "partitions 0 to 999 are the slots from 5,000 on". A number is never used twice.
The cell of a partition follows from its slot. A partition takes memory in its cell once it gets its first record, so a million unused partitions cost as much as one.

### The front

Each network thread has a *front*. It reads a request, finds the slots it means, checks the checksum and the limits of every batch, and immediately answers what does not need a decision. A cell only gets small messages with what it has to decide, such as "this batch for that slot". When all results
are there, the front writes the answer. Of the time that a request with one small record takes, 0.7 µs go to the front and 0.2 µs to the cell
(`bench/decisions`).

Connections on the same thread have to wait for each other. The front therefore works in slices, and a connection with a long request continues after the others
have had their turn. Three kinds of work go to other threads:

- Requests with more than 1 MB of records or 64 KB of names go unread to a *helper*, a thread with a front and no connections.
- Long answers are written by helpers too.
- Old records are read from the disk by threads that do nothing else. A slow disk holds up only those who asked for them.

### One log for all partitions

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="../brand/files/logs-phone-night.svg">
  <source media="(max-width: 640px)" srcset="../brand/files/logs-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="../brand/files/logs-night.svg">
  <img src="../brand/files/logs-day.svg" width="100%" alt="Kafka: six partitions, each with a log and a numbering of its own, so there are six logs to flush. velocior: the records of the same six partitions stand in one log, in one order, which is flushed once.">
</picture>

Kafka keeps files per partition and leaves it to the operating system when they reach the disk. Asking Kafka to flush each batch means one
flush per partition, so durability becomes expensive exactly when there are many partitions.

Here every partition writes to the same log, which the source code calls the journal. Whatever arrived while the last write was on its way goes out in the next one, for all
partitions together. The batch grows with the load by itself, so there is nothing to tune.

Every entry of the log holds its *moment*: how many records and other changes came before it, over all topics and partitions. A batch covers one
moment for each of its offsets, any other change covers one, and a start goes on behind the last change that counts. An offset means something else in
each partition. A moment means the same in every topic, partition and group, so any two changes have an order.

The log is a chain of *chunks*, each a file of 64 MB. What was in that file before has a large effect. A write into fresh space makes the file
system record that the space is now in use, which costs extra writes and a second flush. A write into used space is one single write. Measured on
ext4 on a virtual SSD (`bench/disk`), each write durable:

| 64 KB writes | Writes/s | p50 | p99 |
| --- | --- | --- | --- |
| Page cache and fdatasync, one at a time | 193 | 4.50 ms | 7.71 ms |
| Direct, fresh space, 4 at a time | 496 | 8.13 ms | 9.81 ms |
| **Direct, used space, 4 at a time** | **1,874** | **2.06 ms** | **4.40 ms** |

A thread makes the next chunks ready ahead of time. It writes all blocks of a new file once, as long as the load leaves time for that. Under heavy
load it does not: writes are large then, and filling the files first would be half of all that the disk has to do. The file system records the
space together with each write instead. Files that are not needed any more are used again.

What goes into one write is a *group*: the changes that one thread has made in its round, together with others that had to wait. Several writes are on
their way at the same time, and no group waits for another one. Every change has the next number of its cell.

These numbers make one order out of all groups. After a crash any of the last writes can be missing while others behind them are there. A start
collects every complete group and puts the changes together, cell by cell, by number. What counts is an unbroken beginning of every cell. For the
same reason a record is acknowledged once its own write and those with earlier changes of the same cell are done. It never waits for an unrelated write. One rule tells a start where to stop looking: no write begins more than 8 MB behind the oldest one that is still on its way. Every
run writes down the distance it keeps, so what a start finds never depends on the options of today.

Each start of the server begins a *run* with a random number that no client ever sees. A group names its run and its place. So an old group from
an earlier use of a file is never taken for a new one, and neither is a record whose content imitates a group.

### Acknowledgement by the operating system

With `--confirm system`, a record counts once the operating system has it, as in Kafka's default. It survives a crash of the program, but the
last moments before a power cut may be lost. What is left then is still an unbroken beginning of every cell. A file named `flushed` says up to
which segment everything is certainly on disk, and a start checks every checksum after it.

Groups then go to the memory of the operating system. How they get there depends on what the last chunks were like:

- **Long batches** are copied into the file of the chunk, and that file later becomes part of a segment as it is. So they are copied once and written
  once. The server keeps only the header of such a batch. Consumers get the records from the file, and the memory of the request is free for the next
  one.
- **Many short batches** have to be sorted into a segment anyway. Such a group is put together right in the memory of its file, and that file never
  has to reach the disk: a moment later its chunk is part of a segment. A few files go round like this, and only segments are written.

A disk that cannot keep up makes the system stop every writer, for seconds at a time. The server does not let it come to that. It knows how much
still waits for the disk and how fast the disk takes it, and gives out room in the log in small steps, so that every connection gets its part. A
client that sends more than the disk can take gets its answers later. The others notice nothing.

*Planned:* the durability as a setting of a topic. A topic with acknowledgement by the operating system lives in cells of its own that write to a log
of their own, so neither kind slows down the other. A third kind stays in memory only.

### From chunk to segment

A full chunk turns into a segment, and there are two ways:

- **Long pieces stay.** If most records of the chunk already lie together in pieces of 32 KB or more, its file stays where it is. One small
  file is added: a sorted copy of the short pieces and an index. These records are written once.
- **Short pieces are sorted.** With many partitions and small batches, the records are written again, each partition in one piece. The records
  are still in memory at that point, so nothing is read back. The file of the chunk is used again for the log.

Finding a piece costs a disk about as much time as reading 32 KB, so reading stays fast both ways, and large streams do not pay for a second
write.

Behind its records a segment has *parts*: where the records of each partition lie, a row for each partition, the state after it, the moment of each
batch, and a few numbers about the segment itself. A list at the end says what each part is, where it lies and which checksum it has. One read of
the last 512 bytes gets this list, and one more gets the index or the state.

A segment sorts its records by partition, so their places no longer say what came first. The moments still do: they take 4 bytes for each batch, as
distances from the first moment of the segment. Only whoever needs that order reads them, so a start and a normal read do not get slower.

Another part connects the moments with the clock: for each 100 ms in which something came, the latest time and the moment that was next at that time.
That is about three bytes for each of those pieces. So the moment of any time can be found, and it parts the log in a precise way: whatever was acknowledged more
than 100 ms before that time comes before it, and whatever arrived at that time or later comes after it. Going back to a point in time needs this.
If the clock of the computer was set back, a time occurs twice, and the server chooses one of the two.

Each segment also names its cluster. The identity of a cluster is created at the first start, in the file `identity` in the data folder, and clients see
it in the metadata. A server refuses data without this file and segments of another cluster, and leaves them as they are.

A later version can add a part, and the segments that are there already stay as they are. The list also says which parts a server has to understand.
An older server skips the others. If it does not know one that it has to understand, it says that a later version wrote this segment, and leaves the
segment as it is.

*Planned:* with a hundred thousand partitions even a sorted segment has only short pieces. Such segments are merged into longer ones, several at a
time, until the pieces are long enough.

- A segment never changes. It can be copied to object storage as it is.
- A segment is deleted once all its records are expired, and its files are used again for the log. That waits until no consumer reads it any more, and
  until the system has let go of the pages that may still be on their way to one. The age of a record without a time counts from when it was stored.
- A topic that is kept for years does not hold back the expired records of all others. As soon as half of a segment is not needed any more, the rest
  moves into a merged segment, together with that of its neighbours. What has to be written for that is never more than what becomes free. Eight or
  more small segments beside each other are merged too. With `--max-log-size` the oldest segments give up their records in the same way, except those of topics
  that have no limit of their own. The state after a merged segment is the one after the last of those it stands for, and its
  file gets its name only after everything is on disk that was decided before.
- Compacted records lie in files of their own beside the segments, sorted by partition and offset, and a list names the files that count. For each partition the
  list says up to which offset it is compacted: older records come from these files, newer ones from the segments. A step of the compaction writes new files, waits until everything is on
  disk that was decided before, and then replaces the list. So a crash leaves the state before the step or the one after it. A step has limits for the bytes it reads and opens and for the
  keys it holds in memory. A batch with more keys than that is read several times, each time for another part of its keys.
- With each segment goes the state after it: topics, groups, offsets, producers. The state is a table of keys and values. *Planned:* the thread that
  makes the segment writes only what the chunk has changed in that table, and merges old changes from time to time. No cell stops for it.
- Starting means reading that table and the log after it. Nothing about older segments is read or kept in memory.

Work in the background goes in small steps, so that it does not get in the way of the log.

### Reading

A consumer is a *reader* on the network thread that has its socket. The reader knows which partitions it follows and up to where. It takes new
records from the cell without copying them: from the memory of the server, or right from the file where long batches already are. At the end of a partition it leaves its number there, and the cell calls once when
more records are safe. So a question for news about ten thousand partitions costs as much as the few that have some.

Older records come from segments, and only threads for old records touch those. A consumer that reads old records does not slow down the others.

### Requests for more than one cell

The network thread cuts such a request into parts, one for each cell, and puts the answers together. A part is small, so a request with ten thousand
partitions never keeps a cell from others for long.

### Transactions

A transaction is a list of partitions, each with the first and the last offset that it has there, and the offsets that it commits for groups. One entry in the log
decides all of it. Once this entry is safe the client has its answer, and so a transaction counts everywhere or nowhere, also after a crash. No partition gets a marker.

- **Reading.** A consumer that wants only what is committed reads up to the first offset that is still undecided. The server leaves out what was aborted before that,
  so the client gets no list of aborted transactions to compare with.
- **Segments.** A segment leaves out every batch that is known to be aborted when it is written. What is decided later goes when segments are merged or compacted. One small
  control batch then stands for all offsets that are gone, so readers find no gap.
- **Memory.** For each aborted transaction the server keeps one entry per partition: the producer, the first and the last offset. As soon as no segment and no batch in
  memory needs the entry, it goes. So the memory does not grow with the number of transactions that were ever aborted.
- **Turns.** A transaction can have very many partitions. After the decision they are told in small steps, and others are served in between.
- **Two-phase commit.** A program that comes back to decide a transaction gets a new epoch, so the one before it can do nothing more. The transaction keeps the id it began
  with, because that is what the database has. It can only be committed or aborted, and takes no further records. The time limit does not apply to it, and neither does the
  age of its records.

*Planned:* with several cells, the one that the name of a transaction belongs to decides it, and the partitions in the others hear about it. A partition repeats nothing
that it has heard before, so the message may come twice.

## Protection against individual clients

- **Turns.** Every thread serves the clients in a fair order: first by address, then by connection. Clients with less usage come first, and the work that one request can cause at a time is limited. A thousand connections from one address receive the same share as one connection from another.
  With `--confirm system`, up to four connections keep their turn until they have sent four times what they had in line when it began. The average wait
  stays the same, but more than half of all batches do not wait at all (`src/turns.rs`).
- **Pieces.** A request with long lists goes through the cells in pieces. Others come in between.
- **Memory** (*planned*): one number for the whole server. An address may hold as much as is still free, so a server that is alone with one client
  gives it a lot, and a crowd shares.
- **Disconnected clients.** Their waiting requests are discarded. The end of a connection is noticed at once, also while the server is busy with what came
  before. Work whose result only the sender would have received is not done, and a group does not wait for a member that never got its id.

## Further features on the same records (planned)

The architecture allows the following features without a second system.

**Queues.** Several workers share a topic, and each record is acknowledged by itself. A queue is a state in the cell of the partition: which records are
acknowledged, which are out with whom and until when, and an order by time and priority for those that wait. The record itself is stored once, no
matter how many queues it is in. Share groups of Kafka, consumers of NATS and queues of RabbitMQ are the same thing from here.

**Names with wildcards.** A sorted index of keys in each segment finds the last record of a key, all records of `orders.eu.*`, or that a key is still
at the version somebody has seen.

**Messages without storage.** They pass from one network thread to another, without cell and log, on the same connection as all others.

**Protocols.** NATS, AMQP 0-9-1 and MQTT next to Kafka. Each one is a front of the network threads. What it stores can be read through all others.

## Clusters (planned)

A cell is what is copied. Its numbered changes go to the same cell on other servers, and a change counts once most of them have it. All cells of a
server share its log, so the write that makes a change safe here is the same one that a copy needs, and what goes from one server to another
at the same moment travels together. Moving load means that another server becomes the first for a cell. When there are more servers than the
cells can serve, every cell splits in two.

**Object storage.** Segments are copied there as they are. For topics that ask for it the log goes there too: a group becomes an object, any server
in the reach of the client takes the records, and the cell only gets to know where they lie. The loss or the addition of a server then moves no data.

## Protocol

The messages are generated from Kafka's own definitions (`protocol/messages`, [Apache License 2.0](../protocol/LICENSE)), so that every field of every version is correct. Reading a request copies nothing: names and records point into the bytes that arrived.

Record batches are stored exactly as the producer sent them, compressed or not. The server sets the offset, verifies the checksum and does not change the rest.

## Memory

The server takes memory in the normal pages of the system. Huge pages looked faster in short tests, but the first touch of one makes the system reorganise its memory first, and a request of 76 bytes then took 150 ms.

The memory for recent records (`src/recent.rs`) is different. Records go to the disk without a copy in the page cache, so a consumer that is a little
behind would have to wait for the disk. That is why every group for the disk is put together in a ring of memory and stays there until newer records
need its place.

- **Nobody who writes waits for memory.** A helper gets the next parts of the ring ahead of time, as huge pages. If none is ready, the group takes
  normal memory, and its records are read from the disk later.
- **The memory is only borrowed.** Whatever nobody uses at the moment is offered to the operating system (`MADV_FREE`). It takes this memory page by
  page when a program or container needs some, without a swap file and without a word to the server.
- **A page that was taken is never read as records.** Such a page is empty. Before the server uses a page again, it writes one word to it, the same that
  was there. From then on the system leaves the page alone, and only then the server looks whether it is empty. In that case the records come from the disk.

## How it is tested

- **Simulation** (`tests/simulation`). The real cells, the real code for files and segments and the real order of requests on a connection run on
  a disk in memory that loses, tears and reorders what was not durable. Random clients produce, consume, retry, join groups, and one of them is hostile. The server crashes at any moment. After every crash each acknowledged record is present once and in order, and no
  other record exists. With `--confirm system` a power failure may take the latest records, and those before them have to be complete. One number repeats one run exactly. Rare moments have separate tests.
- **Threads** (`tests/connections.rs`). The real server with sockets, hundreds of clients, and rules that make everything happen in small steps.
- **Real programs.** The command line tools of Kafka, ten client libraries (`tests/clients`) and librdkafka's own tests (`tests/librdkafka`) run against the real program. A running Kafka moves to it with one command, and Kafka's own client library compares both (`tests/follow`).
- **Real crashes.** The process is killed under load, started again, and every acknowledged record is compared (`bench/lab.sh kill`).
- **Speed.** One load tool (`bench/load`), the same settings and the same durability for every broker, with the script in the repository.
