# How to put a record on disk

A small trial that decided how the journal writes. Run it on your own disk:

```sh
cargo run --release -p disk-trial -- /path/on/that/disk
```

Measured on 2026-12-25 on ext4 on a virtual SSD, on a server that was also doing other work, one run of 0.9 seconds per row. Every write is
on disk before it counts.

| Way | Writes at once | 4 KB: writes/s, p50, p99 | 64 KB: MB/s, p50, p99 | 512 KB: MB/s, p50, p99 |
| --- | --- | --- | --- | --- |
| Page cache, then fdatasync | 1 | 259, 3.74 ms, 6.21 ms | 13, 4.50 ms, 7.71 ms | 51, 7.22 ms, 45.64 ms |
| Page cache, durable write | 4 | 562, 7.10 ms, 8.80 ms | 33, 7.98 ms, 10.67 ms | 157, 13.08 ms, 24.53 ms |
| Direct, fresh space | 4 | 511, 7.84 ms, 9.17 ms | 33, 8.13 ms, 9.81 ms | 153, 13.36 ms, 26.64 ms |
| Direct, space written before | 1 | 685, 1.45 ms, 2.08 ms | 31, 2.06 ms, 2.68 ms | 144, 3.52 ms, 5.92 ms |
| **Direct, space written before** | **4** | **2,524, 1.53 ms, 2.88 ms** | **123, 2.06 ms, 4.40 ms** | **409, 5.03 ms, 8.59 ms** |

So the journal is a ring that is written once when it is made and reused for ever, with four writes on their way at the same time.
