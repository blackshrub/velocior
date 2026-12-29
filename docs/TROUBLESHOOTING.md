# Troubleshooting

This page lists the messages of the server, what they mean and what to do. Words in CAPITALS stand for the parts that change, such as a name, a number or the
reason that the system gives.

With the systemd service from [Installation](INSTALL.md), `journalctl -u velocior` shows the messages. `Ready on` and the messages of `--follow` go to standard
output, all others to standard error.

## Exit codes

| Code | Meaning | What to do |
| --- | --- | --- |
| 0 | The server ended after SIGTERM or SIGINT. `--help` and `--version` also end with 0. | Nothing. |
| 1 | The server could not start, stopped after a disk error, or did not finish `--follow`. | Read the last lines it printed. |
| 2 | An option is wrong. | Correct it. The systemd service waits for `systemctl restart velocior`. |

## Messages at the start

| Message | Meaning | What to do |
| --- | --- | --- |
| `Ready on ADDRESS after N ms, data in FOLDER` | Clients can connect. | Nothing. |
| `Still starting after N s: waiting for the disk with the data in FOLDER` | The server reads its data and flushes them. A disk that other programs keep busy can take seconds for it. | Wait. If it happens at every start, `iostat -x` shows how busy the disk is. |
| `velocior: there is no option NAME, see --help` | The option does not exist. | Compare it with the list of `velocior --help`. |
| `velocior: NAME needs a value` | Nothing follows the last option. | Add its value. |
| `velocior: NAME does not accept VALUE` | The option exists, but this value is not allowed. | Choose a value from [Configuration](CONFIGURATION.md). |
| `velocior: VALUE is not an address like 0.0.0.0:9092` | `--listen` needs an IP address and a port. | Replace a host name with its IP address. |
| `velocior: VALUE is not an address like 127.0.0.1:9308` | `--metrics` needs an IP address and a port. | Replace a host name with its IP address. |
| `velocior: VALUE is not a number` | `--threads` needs a whole number. | Correct the value. |
| `velocior: cannot listen on ADDRESS for --listen: REASON`, or `for --metrics` | The address of this option cannot be used. The exit code is 1, and the systemd service tries again every second. | If the port is in use, find the program with `ss -ltnp`, or choose another port. |
| `velocior: cannot use the folder FOLDER: REASON` | The folder of `--data` cannot be created, or its file `lock` cannot be opened. | Correct what REASON names. The user that runs the server needs write access. |
| `velocior: another server uses FOLDER` | Another server runs with this data. | Stop the other server, or choose another folder with `--data`. |
| `velocior: cannot lock FOLDER: REASON` | The file `lock` in the folder cannot be locked, for example because the file system has no file locks. | Correct what REASON names, or choose a folder on another file system with `--data`. |
| `velocior: cannot read the data in FOLDER: a newer version wrote it, or it is damaged. Start the newest version of velocior` | The stored state cannot be read. | If the newest version prints the same message, see [Damaged data](#damaged-data). |
| `velocior: cannot read the data in FOLDER: an older version wrote it in another format, or the file identity was removed. Put that file back, or start the older version again and copy the data to a new folder with --follow` | The data has no file `identity`. Versions before 1.0 did not write it. The server has changed nothing. | If somebody removed the file, copy it from a backup. Otherwise follow [Data in an older format](INSTALL.md#data-in-an-older-format). |
| `velocior: cannot read the data in FOLDER: it has format NUMBER, and this version of velocior only knows format NUMBER` | A newer version wrote the data. The server has changed nothing. | Start the newest version of velocior. |
| `velocior: cannot read the data in FOLDER: the file identity REASON` | The file `identity` is damaged, or its access rights are wrong. | Copy the file from a backup, or correct the access rights. |
| `velocior: the file FOLDER/flushed is damaged` | This file in the data folder does not match its checksum. | See [Damaged data](#damaged-data). |
| `velocior: segment NUMBER is damaged: REASON` | A file with stored records is too short, or does not match its checksum. | See [Damaged data](#damaged-data). |
| `velocior: REASON` | The system reported an error while the server read its data or started its threads. The message does not name the file. | Check the access rights of all files in the data folder, then the system log. |

### Damaged data

Do not delete or change anything in the data folder. Copy the whole folder to another disk first. Then check the disk and the system log for errors.

## Messages during operation

| Message | Meaning | What to do |
| --- | --- | --- |
| `The disk is full. New records are refused until there is space again, and old ones are deleted if their topic allows it.` | Only the reserve of the server is free. Clients send refused records again. | See [The disk is full](#the-disk-is-full). |
| `There is space on the disk again.` | New records are accepted. | Nothing. |
| `No new file for the journal: REASON. Producers wait once the last one is full.` | Records are still stored, until the present files of the journal are full. The server tries again every second. | If space is missing, see [The disk is full](#the-disk-is-full). Otherwise correct what REASON names. |
| `A segment cannot be written: REASON.` | Records cannot be moved from the journal to their final file. If the disk is full, the line returns every second. After any other error the server stops. | See [The disk is full](#the-disk-is-full), or the next line. |
| `The server stops. Nothing that was confirmed is lost, a start continues here.` | The line before it states the error. The exit code is 1. | Check the disk and the system log, then start the server. |
| `The journal cannot be written: REASON. The server stops, so that nothing is confirmed that is not there.` | A write failed, and the disk is not full. The exit code is 1. | Check the disk and the system log, then start the server. |
| `The journal cannot be flushed: REASON. The server stops.` | With `--confirm system`, the system could not bring records from its memory to the disk. The exit code is 1. | Check the disk and the system log, then start the server. |
| `The disk is full, so the last records are only safe while the system runs.` | With `--confirm system`, the last records are in the memory of the system and not on the disk. | Make space before the machine restarts. |
| `Old records cannot be read: REASON` | Records for a client could not be read from the disk. The server closes this connection and goes on. | Check the disk and the system log. If REASON says `is damaged`, see [Damaged data](#damaged-data). |
| `Old segments cannot be removed: REASON` | Records past their retention still use space. The server tries again at the next check, 5 minutes later. | Check the access rights in the data folder and the system log. |
| `Old segments cannot be merged: REASON` | A file of which most records have expired could not be rewritten, so it still uses its whole space. No record is lost. | If REASON says `is damaged`, see [Damaged data](#damaged-data). Otherwise check the disk and the system log. |
| `The records on disk take N bytes, and only N are allowed. The rest belongs to topics without a limit or is too new.` | Everything that `--max-log-size` may remove is gone, and the limit is still exceeded. | Give the topics without a limit a retention, or raise `--max-log-size`. |

## Messages of `--follow`

SOURCE is the address after `--follow`. An error with a number is an error code of the Kafka protocol. For example, 29 means that access to the topic is denied.

| Message | Meaning | What to do |
| --- | --- | --- |
| `Following SOURCE: copying all its topics. Until --follow is gone, clients can only read here` | The copy begins. Producers cannot write to these topics here while the server runs with `--follow`. | Wait for the line with `caught up`. |
| `Following SOURCE: caught up with N topics, N records copied. New ones follow as they come` | The records of the source are here, and new ones are copied at once. `, N partitions are left out` can stand after `copied`. | If partitions are left out, look for their lines with `is not copied any further`. |
| `Following SOURCE: REASON. It tries again until it works` | The source does not answer, or answers with an error. The line appears at most once a minute. | Check the address, the network and the source. Records need Kafka 2.3 or later there, positions of groups 2.5. |
| `Following SOURCE: topic TOPIC waits: its settings cannot be read (error N)` | The topic is not copied until the source gives its settings. | Allow access to the settings of the topic at the source. |
| `Following SOURCE: topic TOPIC is left out: REASON` | The topic was deleted here, has more partitions here, or cannot get its partitions or settings here. | Correct what REASON names, or copy into an empty data folder. |
| `Following SOURCE: a setting of topic TOPIC is left out: REASON` | The topic is copied without a setting that is not accepted here. | [Configuration](CONFIGURATION.md) states what this means for retention. |
| `Topic TOPIC partition N is not copied any further: REASON` | The partition differs from the source, was deleted here, or may not be read. | If reading is not allowed, allow it at the source and restart. Otherwise copy into an empty data folder. |
| `Following SOURCE: all records are here` | After SIGTERM or SIGINT, the server compared itself with the source. No record is missing. | Read the line about the positions of the groups too. |
| `Following SOURCE: records missing here: N (in N of N partitions, for example ONE). Before programs write here, start it with --follow again` | The last records did not arrive within 10 seconds. The exit code is 1. | Start with `--follow` again. Stop the producers at the source, wait for `caught up`, then end the server. |
| `Following SOURCE: topic TOPIC partition N waits at offset N for a transaction that is still open there (transactional.id NAME). If its program does not come back, end the transaction: kafka-transactions.sh ...` | A program has begun a transaction at the source and has neither committed nor aborted it. velocior copies the records behind it once the source has decided. The line appears after 15 minutes, or when the server ends. | If the program still runs, let it finish. Otherwise run the command from the message, which aborts the transaction in this partition, or wait until its timeout is over. Redpanda has no such command, so the message names only the timeout. If other partitions wait too, the next one is named afterwards. |
| `Following SOURCE: nobody can say whether all records are here, REASON` | The comparison with the source failed. The exit code is 1. | Make the source reachable, then proceed as for missing records. |
| `Following SOURCE: it ends, and the positions of the groups are here` | The positions of the consumer groups are complete. | If all records are here too, start the server without `--follow`. |
| `Following SOURCE: it ends, and the positions of the groups may be older here than there: REASON` | Consumers could read some records twice. The exit code is 1. | Proceed as for missing records. |

## The disk is full

velocior leaves 150 to 350 MB of a disk free, and in addition 2 percent of it, at most 1 GB. With this reserve it can store offsets and settings and delete old
records at any time. Once only the reserve is free, the server refuses new records with `KAFKA_STORAGE_ERROR`, and `/ready` answers 503. Clients send these
records again until their time limit is over, by default after 2 minutes. Consumers continue to read, also after a start with a full disk.

The server then looks every 5 seconds for records past their retention, instead of every 5 minutes, and accepts new ones without a restart. If the space is
still not enough:

1. Shorten the retention of the largest topics. `retention.bytes` applies to each partition:

```sh
kafka-configs.sh --bootstrap-server localhost:9092 --alter --topic orders --add-config retention.ms=86400000,retention.bytes=1073741824
```

2. Or enlarge the file system, or delete files of other programs on it. Do not delete files in the data folder.

To prevent this, start the server with `--max-log-size 80%`. All topics together then stay below that share of the disk, and the oldest records are deleted
first.

Records are deleted in whole segments of up to 64 MB, and every partition keeps the segment with its newest records.
[Monitoring](MONITORING.md) shows how to see a day ahead that the disk will be full.
