# Design

velocior is one program that takes records from many senders, keeps them safe, and hands them out to many readers. It speaks the Kafka protocol, so existing
Kafka clients and tools work with it unchanged. Other protocols on the same data come later.

This document says how it is built and why. Parts that do not exist yet are marked *planned*. Numbers come from `bench/` and name the machine
they were taken on.

*Being built right now:* many cells and readers. Until they are here, one lock holds all decisions, and only those: the directory and the front
work without it.

## What has to be true

1. A confirmed record is on disk. Not in the page cache, on disk. That is the default. Who prefers Kafka's weaker promise can ask for it.
2. One binary, no JVM, nothing to tune before the first message.
3. More cores give more speed, from one to all that the machine has.
4. The cost of a partition is a few hundred bytes of memory. No file handles, no threads.
5. Starting takes the same time after a clean stop or a crash, and does not grow with the stored data.
6. The only limits are those of the machine: memory, disk, files. Whoever uses little goes before whoever uses much.
7. Every rule above has a test that tries to break it.

## The shape

```
 clients ──► network threads ──────────► cells ──────────► journal: a chain of chunks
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
no thread. Whoever has a message for it takes the lock, and also handles what other threads left there in the meantime. With few messages, none
of them waits for another thread to wake up. With many for the same cell, the work of all threads is done in one go.

This gives two things at once. It is fast, because a decision is short and nothing in it waits. And it can be tested like a calculation: the same
messages in the same order always give the same result, so a test can run years of crashes in minutes and replay any failure from its number.

The first version had one lock for everything. Measured with 100-byte records from 256 clients, on two Xeon 6138 at 2.0 GHz:

| Cores for the server | 4 | 8 | 16 | 32 |
| --- | --- | --- | --- | --- |
| Requests a second with one lock | 382,000 | 552,000 | 464,000 | 397,000 |
| Time in which the lock is held | 53% | 90% | 95% | 96% |

A decision takes 0.65 µs if one core makes all of them, and 1.4 to 3.2 µs if the lock moves from core to core. Sixteen cores are slower than eight.
In a trial with 32 threads, one lock allowed 247,000 decisions a second and 256 locks 1,877,000.

Two rules keep cells independent of each other:

- Nobody holds the locks of two cells at the same time.
- A cell tells another one about a change only after that change is safe. So cells need no common order, and after a crash none of them knows of
  something that never happened.

### Topics, for everybody to read

Every request names topics, and topics change rarely. So the home decides about them, and once a change is safe it appears in the *directory*, a
table that all network threads read without asking a cell. A question for metadata is answered right there.

A topic holds its partitions as runs of numbers, called *slots*: "partitions 0 to 999 are the slots from 5,000 on". A number is never used twice.
The cell of a partition follows from its slot. A partition takes memory in its cell once it gets its first record, so a million partitions that
nobody has used yet cost as much as one.

### The front

Each network thread has a *front*. It reads a request, finds the slots it means, checks the checksum and the limits of every batch, and answers at
once what everybody may know. A cell only gets small messages with what it has to decide, such as "this batch for that slot". When all results
are there, the front writes the answer. Of the time that a request with one small record takes, 0.7 µs go to the front and 0.2 µs to the cell
(`bench/decisions`).

Whoever shares a thread with somebody waits for him. So the front works in slices, and a connection whose request is long goes on with it once
the others had their turn. Three kinds of work go to other threads:

- Requests with more than 1 MB of records or 64 KB of names go unread to a *helper*, a thread with a front and no connections.
- Long answers are written by helpers too.
- Old records are read from the disk by threads that do nothing else. A slow disk holds up only those who asked for them.

### One journal for all partitions

Kafka keeps files per partition and leaves it to the operating system when they reach the disk. Asking Kafka to flush each batch means one
flush per partition, so the promise becomes expensive exactly when there are many partitions.

Here every partition writes to the same journal. Whatever arrived while the last write was on its way goes out in the next one, for all
partitions together. The batch grows with the load by itself, so there is nothing to tune.

The journal is a chain of *chunks*, files of 64 MB, and all their blocks were written before the first use. This matters more than it
looks. A write into fresh space makes the file system record that the space is now in use, which costs extra writes and a second flush. A write
into used space is one single write. Measured on ext4 on a virtual SSD (`bench/disk`), each write durable:

| 64 KB writes | Writes/s | p50 | p99 |
| --- | --- | --- | --- |
| Page cache and fdatasync, one at a time | 193 | 4.50 ms | 7.71 ms |
| Direct, fresh space, 4 at a time | 496 | 8.13 ms | 9.81 ms |
| **Direct, used space, 4 at a time** | **1,874** | **2.06 ms** | **4.40 ms** |

A thread makes the next chunks ready ahead of time, and files that are not needed any more are used again.

What goes into one write is a *group*: the changes that one thread has made in its round, together with others that had to wait. Several writes are on
their way at the same time, and no group waits for another one. Every change has the next number of its cell.

These numbers make one order out of all groups. After a crash any of the last writes can be missing while others behind them are there. A start
collects every complete group and puts the changes together, cell by cell, by number. What counts is an unbroken beginning of every cell. For the
same reason a record is confirmed once its own write and those with earlier changes of the same cell are done. It never waits for the write of a
stranger. One rule tells a start where to stop looking: no write begins more than 8 MB behind the oldest one that is still on its way. Every
run writes down the distance it keeps, so what a start finds never depends on the options of today.

Each start of the server begins a *run* with a random number that no client ever sees. A group names its run and its place. So an old group from
an earlier use of a file is never taken for a new one, and neither is a record that somebody made to look like a group.

### The weaker promise

With `--confirm system`, a record counts once the operating system has it, as in Kafka's default. It survives a crash of the program, but the
last moments before a power cut may be lost. What is left then is still an unbroken beginning of every cell.

There are two ways to give a group to the system:

- **Put it into the file.** The file lies in memory (`mmap`), and the network thread puts the group together right there, in the page cache. The
  bytes are copied once. A normal write to a file would copy them once more. Whoever reads these records later finds them in memory.
- **Send it to the disk.** The write goes around the page cache. The system takes it, carries it out by itself, and says later that it is done.
  From the moment it has the write, killing the program does not stop it any more.

Kafka knows the page cache only. The system lets only so much wait there for the disk. Then it stops everybody who writes, and that takes
seconds. So a thread keeps asking the system how much more it takes, for the whole machine and for the limits of the container. As long as more
than an eighth of that room is left, every group goes into the page cache. After that the disk is behind, and groups are sent to it as well, at
most 8 MB at a time. With more, every write only waits longer in the queue of the disk, and so does everybody else who needs that disk. Chunks
have half the size here, so that memory is free again sooner.

Producers slow down before the room is gone, and evenly instead of standing still. The rest of the room is given out a little slower with every
second, until groups go exactly as fast as the disk takes them. 64 MB stay free, because no disk works evenly. Meanwhile the clients take turns, so
nobody waits much longer than the others.

The system begins to write by itself when it has much, or after five seconds. It takes the oldest files first, and those are chunks that would be
gone a moment later. It also sends as much as it can at once, and then everybody else who needs the disk waits behind that. So the server stays
below that level. Only a burst can go above it, for up to three seconds. The server has the disk write complete segments much earlier, one after
the other, with 4 MB on their way at a time. How long that takes tells it how fast the disk is.

A flush makes everything certain that came before it, except for chunks of the last two seconds whose records are about to go into a segment.

Two details keep the file system from standing still as well:

- After each megabyte that was put into a file, one block stays empty. When the system brings a longer row to the disk, ext4 waits for the disk
  in the middle of a change to its own records, and until then nobody can change anything in the whole file system.
- A file only takes groups if its space was reserved before, so none can run out of space after it has counted. Finding that space can take
  seconds when the disk is busy. That is why a heavy load has the files for up to 512 chunks made ahead of time, as long as they take no more than
  a twentieth of the free space.

Flushing, making files, deleting them and sorting have threads of their own. No producer waits for any of them.

*Planned:* the promise as a setting of a topic. A topic with the weaker promise lives in cells of its own that write to a journal of their own, so
neither kind slows down the other. A third kind stays in memory only.

### A chunk becomes a segment

A full chunk turns into a segment, and there are two ways:

- **Long pieces stay.** If most records of the chunk already lie together in pieces of 32 KB or more, its file stays where it is. A small one
  is added: a sorted copy of the short pieces and an index. These records are written once.
- **Short pieces are sorted.** With many partitions and small batches, the records are written again, each partition in one piece. The records
  are still in memory at that point, so nothing is read back. The file of the chunk is used again for the journal. With the weaker promise most
  of these files are gone before the system has written them, so the disk gets the records once.

Finding a piece costs a disk about as much time as reading 32 KB, so reading stays fast both ways, and large streams do not pay for a second
write.

*Planned:* with a hundred thousand partitions even a sorted segment has only short pieces. Such segments are merged into longer ones, several at a
time, until the pieces are long enough. This is also the moment to keep only the newest record of each key, for topics that ask for it.

- A segment never changes. It can be copied to object storage as it is.
- A segment goes once all its records are expired, and its file is used again for the journal. As long as one partition still needs it, the
  whole segment stays. Giving back a part of a segment is planned.
- With each segment goes the state after it: topics, groups, offsets, producers. The state is a table of keys and values. *Planned:* the thread that
  makes the segment writes only what the chunk has changed in that table, and merges old changes from time to time. No cell stops for it.

Work in the background goes in small steps, so that it does not get in the way of the journal.

### Starting again

A start reads the state of the last segment and the journal after it. Nothing about older segments is read or kept in memory, so it takes the same
time with a gigabyte of records as with ten terabytes.

With the weaker promise, a gigabyte may still be on its way to the disk when the server is killed. A start does not wait for that, and it does not
read it again to see whether it is whole:

- **A note that is only in memory.** A program can tell the kernel how long the content of a file will live (`F_SET_RW_HINT`). No file system
  writes that down. The kernel has it beside the pages of the file and loses both together: when the power goes, when the disk is taken away, or
  when somebody starts the server from a copy of the folder. The server sets this hint on each file before the first write. A file that still has
  it has everything that was written to it.
- **Checksums for all others.** A file named `flushed` says up to which segment everything is certainly on disk. Each segment after it that has
  lost its note is compared with its checksums, many at the same time. The first one that is not whole ends what counts.
- **The journal after the last segment** is always read and checked. The disk gets all requests at once, and ext4 and XFS say which parts of the
  files are empty.

What earlier runs have written is flushed later, while the server already works. A new run says what it was built on. If a power cut comes before
that flush and takes something away that the new run needs, the journal ends before that run. Nothing is ever put on top of a hole.

### Reading

A consumer is a *reader* on the network thread that has its socket. The reader knows which partitions it follows and up to where. It takes new
records from the cell, still in memory and without copying them. At the end of a partition it leaves its number there, and the cell calls once when
more records are safe. So a question for news about ten thousand partitions costs as much as the few that have some.

Older records come from segments, and only threads for old records touch those. One consumer that reads from last week does not slow down
anybody else.

If the page cache has a long piece, the system sends it from there to the client (`sendfile`), and the server never has it in its own memory. It
stays where it is until the client has it, also when its records become too old meanwhile: a file is not used again while somebody reads it.

### Requests for more than one cell

The network thread cuts such a request into parts, one for each cell, and puts the answers together. A part is small, so a request with ten thousand
partitions never keeps a cell from others for long.

*Planned:* a transaction is decided in one cell, the one that its name belongs to. Once that decision is safe the client has its answer, and the
partitions hear about it. A partition repeats nothing that it has heard before, so the message may come twice.

## Clients that misbehave

- **Turns.** Every thread serves the clients in a fair order: first by address, then by connection. Whoever has used less comes first, and the work
  that one request can cause at a time is limited. A thousand connections from one address get as much as one from another.
- **Pieces.** A request with long lists goes through the cells in pieces. Others come in between.
- **Memory** (*planned*): one number for the whole server. An address may hold as much as is still free, so a server that is alone with one client
  gives it a lot, and a crowd shares.
- **Dead clients** take their waiting requests with them. The end of a connection is noticed at once, also while the server is busy with what came
  before. What only the sender would have heard is not done any more, and a group does not wait for a member that never got its id.

## More kinds of work on the same records (planned)

The parts above are made so that these need no second system next to them.

**Queues.** Several workers share a topic, and each record is confirmed by itself. A queue is a state in the cell of the partition: which records are
confirmed, which are out with whom and until when, and an order by time and priority for those that wait. The record itself is stored once, no
matter how many queues it is in. Share groups of Kafka, consumers of NATS and queues of RabbitMQ are the same thing from here.

**Names with wildcards.** A sorted index of keys in each segment finds the last record of a key, all records of `orders.eu.*`, or that a key is still
at the version somebody has seen.

**Messages that nobody has to keep.** From one network thread to another, without cell and journal, on the same connection as all others.

**Protocols.** NATS, AMQP 0-9-1 and MQTT next to Kafka. Each one is a front of the network threads. What it stores can be read through all others.

## Clusters (planned)

A cell is what is copied. Its numbered changes go to the same cell on other servers, and a change counts once most of them have it. All cells of a
server share its journal, so the write that makes a change safe here is the same one that a copy needs, and what goes from one server to another
at the same moment travels together. Moving load means that another server becomes the first for a cell. When there are more servers than the
cells can serve, every cell splits in two.

**Object storage.** Segments are copied there as they are. For topics that ask for it the journal goes there too: a group becomes an object, any server
in the reach of the client takes the records, and the cell only gets to know where they lie. Then losing a server or adding one moves no data.

## Protocol

The messages are generated from Kafka's own definitions (`protocol/messages`, Apache License 2.0), so that every field of every version is
right. Reading a request copies nothing: names and records point into the bytes that arrived.

Record batches are stored exactly as the producer sent them, compressed or not. The broker fills in the offset, checks the checksum and leaves
the rest alone.

## Memory

The server takes memory in the normal pages of the system. Huge pages looked faster in short tests, but the first touch of one makes the system
tidy up its memory first, and a request of 76 bytes then took 150 ms.

## How it is tested

- **Simulation** (`tests/simulation`). The real cells, the real code for files and segments and the real order of requests on a connection run on
  a disk in memory that loses, tears and reorders what was not durable. Random clients produce, consume, retry, join groups, and one of them does
  whatever it can to do harm. The server crashes at any moment. After every crash each confirmed record is there once, in order, and nothing
  was made up. One number replays one story. Moments that chance hardly finds have tests of their own.
- **Threads** (`tests/connections.rs`). The real server with sockets, hundreds of clients, and rules that make everything happen in small steps.
- **Real programs.** Kafka's own command line tools run against the real binary. The common client libraries follow.
- **Real crashes.** The process is killed under load, started again, and every confirmed record is compared (`bench/lab.sh kill`).
- **Speed.** One load tool (`bench/load`), the same settings and the same promise for every broker, with the script in the repository.
