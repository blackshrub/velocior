# Kafka for local development and tests

velocior answers Kafka clients on a laptop and in a test run, without a Java runtime or ZooKeeper.

| | velocior | Redpanda | Kafka |
| --- | ---: | ---: | ---: |
| First answer after the start | **31 ms** | 468 ms | 1,717 ms |
| Memory without load | **4 MB** | 741 MB | 400 MB |

[Conditions of the measurement](BENCHMARKS.md#conditions)

## With Docker

```sh
git clone https://github.com/blackshrub/velocior && cd velocior
docker compose -f packaging/compose.yml up -d
```

The first start builds the image, which takes a few minutes. Applications on this computer then connect to `localhost:9092`, without a user name or password. Other
computers cannot reach the port.

## In automated tests

Give each run a folder and a port of its own. With port 0, the system chooses a free port, and the first line of the output names it:

```sh
velocior --data "$(mktemp -d)" --listen 127.0.0.1:0
```

```text
Ready on 127.0.0.1:41253 after 42 ms, data in /tmp/tmp.zaoNsE6Njq
```

End the program with `SIGTERM` and delete the folder. The [installation](INSTALL.md#build-from-source) describes the build of the program.

## Topics

A topic is created when a client uses it for the first time, with one partition. `--partitions 6` changes the number. With `--auto-create no`, applications have to
create their topics first, as in many production clusters.

## Start again without data

```sh
docker compose -f packaging/compose.yml down --volumes
```

## What cannot be tested yet

Transactions, compacted topics and access control. [Compatibility today](MIGRATION.md#compatibility-today)
