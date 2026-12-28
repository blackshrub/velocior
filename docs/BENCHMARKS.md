# Benchmark: velocior, Kafka, Redpanda, NATS and Confluent

<picture>
  <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="../brand/files/five-phone-night.svg">
  <source media="(max-width: 640px)" srcset="../brand/files/five-phone-day.svg">
  <source media="(prefers-color-scheme: dark)" srcset="../brand/files/five-night.svg">
  <img src="../brand/files/five-day.svg" width="100%" alt="CPU time: velocior 10.0 s, Kafka 21.3, Confluent 20.9, NATS 26.5, Redpanda 35.9. Peak memory: velocior 75 MB, Kafka 991, Confluent 998, NATS 210, Redpanda 7,262. Maximum latency: velocior 0.77 ms, Kafka 3.29, Confluent 2.99, NATS 9.84, Redpanda 4.37.">
</picture>

## Conditions

300,000 records of 1 KB per second for 20 seconds. One server at a time on the same dedicated machine, rented for this test, with 8 cores and
8 GB of memory for each. The disk was a volume in memory, limited to 500 MB per second for every server, so results on a physical drive will differ. All
servers acknowledged records before they were on disk, as Kafka does by default. For velocior this is the option `--confirm system`. Without it, velocior waits
for the disk. 27 December 2026.

On 28 December 2026, velocior began to write its log in a new way. The 49 measurements in the next two sections are from the version before, and will be repeated on
the same machine. The section on [the disk before the acknowledgement](#disk-before-acknowledgement) shows the current version.

## Result

Seven loads were measured: constant load, consumers without lag, consumers that start 8 seconds late, small batches, bursts, and maximum throughput
with batches of 128 KB and of 4 KB. velocior used the least CPU time in all seven, at most 54 percent of the next system. In **49 measurements it ranks first in
30 and is equal in 3**, which means a difference below 5 percent. Another system ranks first in 16. By measure, velocior ranks first in 7 of 7 loads for CPU time,
5 for peak memory, 1 for median latency, 5 for the latency of 99 percent of the records, 6 for that of 99.9 percent and 5 for the maximum latency.

## Where other systems are faster

In 4 of the 49 measurements, velocior ranks last of the five systems. Three of them are the median latency in bursts (9.46 ms,
Redpanda 1.17 ms) and at maximum throughput (20.2 ms with batches of 128 KB, Redpanda 0.84 ms, and 0.53 ms with batches of 4 KB, Redpanda 0.12 ms). The fourth is
the maximum throughput with batches of 4 KB (458 MB per second, NATS 494). Redpanda has the lowest median latency in six of seven loads. Kafka has a lower one than
velocior in five loads, and NATS in three. NATS also starts faster. With batches of 128 KB, Kafka and Confluent write 4 to 5 percent more.

## Disk before acknowledgement

velocior waits for the disk by default. In this comparison all five systems do: Kafka and Confluent with `log.flush.interval.messages=1`, NATS with
`sync_interval: always`, and Redpanda without write caching, which is its default. Same machine and cores, on its NVMe drive. 28 December 2026. The values are the
average of three to eight runs, and the highest one for memory and maximum latency. velocior uses less CPU time here than in the tables above, because it writes directly to
the drive, without a copy in the memory of the operating system.

| Constant load, 307 MB per second | velocior | Kafka | Confluent | Redpanda | NATS |
| --- | ---: | ---: | ---: | ---: | --- |
| CPU time | **7.0 s** | 20.3 s | 20.1 s | 58.4 s | Did not keep up |
| CPU time with two consumers | **8.1 s** | 26.8 s | 26.9 s | 96.1 s | |
| Peak memory | **82 MB** | 1,002 MB | 997 MB | 7,258 MB | |
| Latency, median | **0.39 ms** | 0.55 ms | 0.55 ms | 0.49 ms | |
| Latency, 99% | **0.58 ms** | 0.72 ms | 0.71 ms | 18.0 ms | |
| Latency, 99.9% | **0.69 ms** | 1.38 ms | 1.59 ms | 31.3 ms | |
| Latency, maximum | **3.43 ms** | 3.53 ms | 7.00 ms | 59.4 ms | |

| Maximum throughput | velocior | Kafka | Confluent | Redpanda | NATS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Batches of 128 KB | **1,024 MB/s** | 852 MB/s | 847 MB/s | 754 MB/s | 77 MB/s |
| Bursts of one second | **1,052 MB/s** | 842 MB/s | 849 MB/s | 709 MB/s | 86 MB/s |
| Batches of 4 KB | **512 MB/s** | 137 MB/s | 137 MB/s | 227 MB/s | 74 MB/s |
| CPU time, batches of 128 KB | **16.7 s** | 63.9 s | 63.7 s | 106.4 s | 42.0 s |
| 99.9% of the records, batches of 128 KB | 19.3 ms | **17.6 ms** | 17.9 ms | 56.9 ms | 264 ms |
| 99.9% of the records in bursts | 18.4 ms | **17.5 ms** | 17.6 ms | 51.7 ms | 248 ms |

| Consumers that start 8 seconds late | velocior | Kafka | Confluent | Redpanda | NATS |
| --- | ---: | ---: | ---: | ---: | --- |
| Up to date after | 1.78 s | **0.53 s** | **0.53 s** | 1.18 s | Did not catch up |
| 99% of the records meanwhile | 1.63 ms | 0.74 ms | **0.73 ms** | 18.1 ms | |

Kafka and Confluent are faster here in two cases. Late consumers find their records in the memory of the operating system there, while velocior reads them from the
drive. At maximum throughput, 99.9% of their answers arrive 5 to 9 percent earlier and the slowest one 18 to 19 percent earlier, while velocior writes at least
20 percent more.
[Individual runs](../bench/results/2026-12-28-disk.md)

## Not measured yet

Pulsar, Iggy and AutoMQ.

[All results and individual runs](../bench/results/2026-12-27.md) · [Test script](../bench/compare.sh)
