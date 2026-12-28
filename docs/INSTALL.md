# Installation on Linux

This page is for administrators. It describes how to install one velocior server on Linux, check it, update it and remove it.

Version 1.0 is in development. Until it is published, velocior is suitable for evaluation, and not for production data. By default, everyone who reaches port 9092
may do everything, so it should be reachable only from machines that you trust. [Encryption and access](ENCRYPTION.md) shows how to change that.

## Requirements

| Part | Requirement |
| --- | --- |
| System | Linux on x86-64 or ARM64. The ready programs of version 1.0 will need glibc 2.34 or later: Debian 12, Ubuntu 22.04, RHEL 9 and newer versions. |
| Disk | A local disk with ext4 or XFS, and at least 2 GB more space than the records that you keep. The log reserves 256 MB at the first start. Old records are deleted in whole files, and every partition keeps the file with its newest records. |
| Memory | Up to 256 MB for the records that velocior keeps in memory, and in addition what the connections need. The compose file and the unit for systemd set no limit. If you set one, choose it well above 256 MB. In addition, velocior borrows up to a quarter of the memory for recent records. The operating system takes it back when it is needed elsewhere. |
| Network | TCP port 9092 for clients. |

## Build from source

Ready programs come with version 1.0. Until then, the build needs Git, Rust 1.93 or later and a C compiler:

```sh
git clone https://github.com/blackshrub/velocior
cd velocior
cargo build --release --locked --bin velocior
```

The result is `target/release/velocior`. The commands on this page start in the folder `velocior`.

## Container

The image is built inside Docker, so the machine needs no compiler:

```sh
docker build -f packaging/Dockerfile -t velocior .
docker compose -f packaging/compose.yml up -d
docker compose -f packaging/compose.yml logs
```

The log contains a line that begins with `Ready on 0.0.0.0:9092`. The data are in the volume `velocior_data` and remain when
the container is replaced. The port is open only to programs on the same machine.

**The address for clients.** A Kafka client uses the address in its configuration for the first connection only. The server then tells it the address for all
further connections. Inside a container, velocior knows only the address of the container, for example `172.18.0.2:9092`, and other machines cannot reach it.
`--advertise` therefore has to be the address that clients use. The compose file contains `localhost:9092`, which is correct for programs on the same machine.

For clients on other machines, change these lines in `packaging/compose.yml`, with the name of your server instead of `broker.example.com`, and run
`docker compose -f packaging/compose.yml up -d` again:

```yaml
    command: ["--data", "/data", "--listen", "0.0.0.0:9092", "--advertise", "broker.example.com:9092"]
    ports:
      - "9092:9092"
```

## systemd service

Run these commands as root:

```sh
install -m 755 target/release/velocior /usr/local/bin/
install -m 644 packaging/velocior.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now velocior
```

- **Data:** `/var/lib/velocior`. systemd creates the folder and runs the server with an account that has no privileges. The unit
  gives the server no other folder for data.
- **Log:** `journalctl -u velocior`. With `-f`, it shows new lines as they arrive.
- **Network:** the server listens on port 9092 of every address of the machine. `--listen` limits it to one address. `--advertise` is needed only if clients
  reach the server through port forwarding or a load balancer.
- **Options:** `systemctl edit velocior` opens a file for changes. It needs an empty `ExecStart=` and then the whole new line, as in the example below.
  `systemctl restart velocior` applies it. [Configuration](CONFIGURATION.md) describes all options.

```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/velocior --data /var/lib/velocior --metrics 127.0.0.1:9308
```

## Check that it works

The health checks need the option `--metrics`. The example above sets it for the service. For the container, add `"--metrics", "0.0.0.0:9308"` to `command` and
`"127.0.0.1:9308:9308"` to `ports` in `packaging/compose.yml`, and run `docker compose -f packaging/compose.yml up -d` again.

```sh
curl -i http://127.0.0.1:9308/live
curl -i http://127.0.0.1:9308/ready
```

Both return status 200. `/ready` returns 503 while the server starts and while the disk is full.

Then create a topic, write three records and read them. The tools are in the folder `bin` of the Kafka download and need Java.

```sh
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic first --partitions 1
printf 'one\ntwo\nthree\n' | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic first
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic first --from-beginning --max-messages 3
```

The last command prints `one`, `two` and `three`, and then `Processed a total of 3 messages`.

## Update

An update keeps the data. Before version 1.0, the format of the files can still change. A new program then refuses the data of the older one and leaves the folder as
it is. See [Data in an older format](#data-in-an-older-format).

The server ends within seconds after the signal SIGTERM, with exit code 0. `systemctl stop` and Docker send this signal. For the service, build the new program and
run as root:

```sh
systemctl stop velocior
install -m 755 target/release/velocior /usr/local/bin/
systemctl start velocior
```

For the container, build the image again. The second command replaces the container and keeps the volume:

```sh
docker build -f packaging/Dockerfile -t velocior .
docker compose -f packaging/compose.yml up -d
```

### Data in an older format

The new program ends with a message that begins with `cannot read the data in FOLDER: an older version wrote it in another format`. Copy the data into a new folder, in the same way
as from Kafka. Records keep their offsets, and consumer groups their positions.

1. Start the older program with its folder on another port.

   ```sh
   velocior-old --listen 127.0.0.1:9192 --data /var/lib/velocior
   ```

2. Start the new program with an empty folder and the address of the older one.

   ```sh
   velocior --data /var/lib/velocior-new --follow 127.0.0.1:9192
   ```

3. Wait for the message `caught up`, stop the producers and consumers, and end the new program with Ctrl+C or `SIGTERM`. It copies the last records and reports
   `all records are here`.

4. End the older program. Start the new one again without `--follow`. Keep the old folder until the applications work.

## Remove it

**These commands delete all records.** For the service, run as root:

```sh
systemctl disable --now velocior
rm -rf /usr/local/bin/velocior /etc/systemd/system/velocior.service /etc/systemd/system/velocior.service.d
rm -rf /var/lib/velocior /var/lib/private/velocior
systemctl daemon-reload
```

`/var/lib/velocior` is a link to `/var/lib/private/velocior`, where systemd keeps the data of such services. Both have to be deleted.

For the container:

```sh
docker compose -f packaging/compose.yml down --volumes
docker image rm velocior
```

## Problems at the start

The first four messages are in the log: `journalctl -u velocior`, or `docker compose -f packaging/compose.yml logs`. systemd tries again every second until the cause
is gone. Only after a wrong option does it wait for `systemctl restart velocior`.

| Message | Reason | Remedy |
| --- | --- | --- |
| `cannot listen on [::]:9092 for --listen: Address already in use (os error 98)` | Another program uses the port. | `ss -ltnp` as root shows which one. Stop it, or choose another port with `--listen`. |
| `another server uses FOLDER` | A second velocior runs with the same data folder. | Stop one of the two, or give each its own folder with `--data`. |
| `cannot use the folder FOLDER: Permission denied (os error 13)` | The account of the server may not write to the data folder. | Make this account the owner of the folder. If a container uses a folder of the machine instead of the volume: `chown -R 65532:65532 FOLDER`. |
| `there is no option --dta, see --help` | An option is misspelled. The program ends with exit code 2. | Compare the options with `velocior --help` and correct the unit or the compose file. |
| In the client: `Connection to node 1 (localhost/127.0.0.1:9092) could not be established`, or `UnknownHostException` | The client reached the server once, but not the address that the server then told it. | Set `--advertise` to a name or address that the machine of the client can reach, as described under [Container](#container). |

## Suggested evaluation

1. **Copy one topic** from the existing system with [this configuration](../bench/move.properties).
2. **Connect one consumer group** to velocior and compare its results with those of the existing system.
3. **End the process under load** with `kill -9`, start it again and compare the records. `bench/lab.sh kill` does this automatically.
4. **Measure the actual workload** on the intended hardware, with and without `--confirm system`.

`velocior --help` lists all options. `--confirm system` acknowledges records before they are on disk, as Kafka does by default. The published benchmarks use this
option. `--partitions 6` gives a new topic six partitions if the client names no number. The default is one, as in Kafka. With `--auto-create no`, a topic exists only
after somebody has created it.

**Monitoring.** With `--metrics 127.0.0.1:9308`, the server reports its state to Prometheus at `/metrics`: the lag of every consumer group, the offsets of every
partition, throughput, connections and free disk space. Groups and partitions have the metric names of kafka_exporter, so dashboards made for it can be used. `/live`
and `/ready` answer health checks. [Six alert rules](alerts.yml) state the cause and what to do. The address needs no access from outside: the metrics have no
authentication. [docs/MONITORING.md](MONITORING.md) explains what to watch, every metric and every alert.
