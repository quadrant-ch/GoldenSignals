# Diagnosing slow OTLP acknowledgements

GoldenSignals acknowledges a successful export after syncing the local WAL.
A single client waiting for each reply cannot hide a slow sync behind the
next request. Test the filesystem you intend to use for the data directory.

```sh
just bench-latency --directory "$PWD" --seconds 30
just bench-latency --directory "$PWD" --transport grpc --gzip --seconds 30
just bench-ingest --directory "$PWD" --clients 8
```

Set `--directory` to an existing parent on each volume. Each run creates
and removes its own temporary directory. Omitting the flag uses Python's
temporary directory, which can be on another device. A RAM filesystem is
a useful diagnostic control and loses acknowledged data on power loss.

The latency probe cycles through 64 prebuilt synthetic batches of 1,024
points on one persistent connection. It times each export, reads the
change in the server's WAL timer and checks that exactly one commit
occurred. WAL time includes file operations and directory sync on rotation.
The status request falls outside the export timer but adds a pause between
exports. Use `bench-ingest` for throughput. Both benchmarks verify accepted
batches and the sealed point count.

- `ack_ms` and `wal_ms` report p50, p99, p99.9 and maximum in milliseconds.
- `ack_ge_20ms` counts slow replies. `both_ge_20ms` counts the subset whose
  own WAL commit also took at least 20 ms.
- `rss_kib` samples server resident memory roughly once a second.
  `drained_kib` is the reading after sealing and count verification.

## Sustained control

One native release binary ran HTTP Protobuf for 30 seconds per location
on Linux. Both NVMe devices used encrypted Btrfs with Zstandard compression.
This first run polled status once per second to minimize interruptions.
All accepted points were accounted for after sealing.

| Storage | Exports | Replies ≥20 ms | Max ms | Highest sampled RSS KiB |
| --- | ---: | ---: | ---: | ---: |
| System NVMe | 10,097 | 83 | 78.93 | 25,164 |
| Second NVMe | 8,668 | 1 | 65.35 | 18,820 |
| RAM filesystem | 36,985 | 0 | 2.65 | 21,220 |

On the system volume, median reply time rose from roughly 2.3 ms to
38 ms for three consecutive seconds. The WAL timer accounted for over
940 ms in each of those seconds. Pending seals grew during the stall.

## Matching slow replies to commits

The per-export probe ran six pairs of six-second HTTP Protobuf trials,
alternating which device ran first with fresh storage each time. Both
used the [same optimized binary](ingest.md).

| Storage | Exports | Replies ≥20 ms | Of those, WAL ≥20 ms | Worst reply ms |
| --- | ---: | ---: | ---: | ---: |
| System NVMe | 10,061 | 167 | 164 | 83.510 |
| Second NVMe | 9,950 | 16 | 16 | 29.313 |

Long stalls clustered in a few trials. Pooled counts describe those
specific runs. Benchstat could not resolve a consistent difference in
run-level percentiles across volumes. Here `home` denotes the second
volume and `p999` is the 99.9th percentile.

~~~
         │     system     │                 home                  │
         │     sec/op     │     sec/op      vs base               │
Ack/p50    2.396m ±   30%    2.615m ±   5%        ~ (p=0.310 n=6)
Ack/p99    3.802m ± 1834%    5.956m ± 292%        ~ (p=0.394 n=6)
Ack/p999   4.986m ± 1575%    7.531m ± 285%        ~ (p=0.394 n=6)
Ack/max    7.729m ±  980%   10.788m ± 172%        ~ (p=0.589 n=6)
geomean    4.328m            5.964m         +37.79%
~~~

A separate control ran without the server. Each trial appended 1,024
random 64 KiB blocks to a fresh file, flushing and syncing after each
write. Across six alternating pairs, 12 writes including sync reached
20 ms on the system device and one did on the second device. The timing
excluded random data generation. This reproduces stalls outside the
ingestion code. The test cannot separate Btrfs, encryption, competing
I/O and device firmware. No ext4 or XFS volume was available.

## Sync trace

A separate 30-second system-volume run under `strace -f -T -y` traced
`fsync` and `fdatasync`. All 85 replies at or above 20 ms coincided with
a WAL commit at or above 20 ms. The worst reply took 77.605 ms, including
76.534 ms in the WAL. A new WAL can require both a file and directory
sync. The directory counts below also include background work and startup.
Tracing adds overhead, so use these data for attribution only.

| Target | Syncs | Syncs ≥20 ms | Max ms |
| --- | ---: | ---: | ---: |
| WAL | 7,997 | 80 | 37.684 |
| Directory | 6,470 | 91 | 48.009 |
| Segment | 1,617 | 6 | 34.584 |
| Manifest | 1,617 | 21 | 38.858 |

Choose the data directory using repeated measurements under representative
load. A sender can batch points to reduce the number of syncs per point,
but every acknowledged group still waits for its own durable write.

## Transport check

Each of the six ingestion paths ran for ten seconds on the second NVMe.
Of 14,830 exports, two took at least 20 ms. Both included a slow commit.
The longest reply took 86.760 ms, including 85.335 ms in the WAL. The
highest sampled server RSS was 18,388 KiB. These short runs cannot
establish long-term memory stability or a latency bound.

The [per-run results](latency.jsonl) include the alternating pairs,
the traced trial and the six transport checks.
