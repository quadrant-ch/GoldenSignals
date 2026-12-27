# HTTP query isolation

```sh
just bench-isolation --rounds 6
```

The baseline runs queries inline on one of four HTTP reactors. The new
version gives all four reactors one shared query task. An HTTP connection
waiting on a scan can no longer hold up exports on other connections
assigned to the same reactor. Both versions admit one scan at a time.

## Method

Start each run with a fresh copy of the same sealed history containing
262,144 metrics and 262,144 logs. Use two concurrent senders, each
submitting 64 batches of 1,024 items with one outstanding request at a
time over loopback OTLP/HTTP Protobuf. Each metric has a distinct bucket
and each log has a distinct request ID. Immediate sealing keeps the file
layout reproducible. Throughput includes both senders until the final
durable acknowledgement. The benchmark checks final counts after sealing.

The reader runs continuously during exports. Each request looks up the
first log by ID, verifies one match and checks completeness. The window
case covers only the first 1,024 timestamps. The full case includes the
growing history. The off case runs without a reader. Scan totals include
the last in-flight request and depend on how long the writers run.

The comparison used six alternating pairs per case on Linux x86-64 with
local Btrfs. The same driver ran both native builds, reversing case and
binary order every round. The baseline and new uncommitted binaries have
SHA-256 identifiers
`54ca6d4f2fad04978b64365f837efce7a0ba964b67d7e50125e39a2091fcc622`
and `83670d891e7a80a7fc1ba861da6860e3d9ffd2a0057142bb45200639198fbc74`.
Benchstat compares per-run p95 export latencies, median query latency,
throughput, completed scans and peak server RSS through sealing. A tilde
marks an inconclusive difference.

## Results

Under full-history scans, mixed ingestion rose 58.54% and p95
acknowledgement latency fell about 63% for both signals. The same
comparison showed a 30.84% increase in median query latency and about
4.7 MiB more peak server RSS. Both clients still share the machine's CPU
and storage. With no reader the comparison did not resolve a throughput
or p95 latency change.

```text
                      │     base     │                head                 │
                      │    sec/op    │    sec/op     vs base               │
off/metrics_p95_ns      11.78m ± 26%   12.02m ± 11%        ~ (p=0.937 n=6)
off/logs_p95_ns         11.83m ±  9%   12.14m ± 10%        ~ (p=0.132 n=6)
window/metrics_p95_ns   18.20m ± 33%   12.09m ± 10%  -33.57% (p=0.002 n=6)
window/logs_p95_ns      20.07m ± 16%   11.89m ± 10%  -40.78% (p=0.002 n=6)
window/query_ns         12.23m ± 17%   12.28m ±  9%        ~ (p=0.937 n=6)
full/metrics_p95_ns     32.21m ± 17%   12.06m ± 13%  -62.55% (p=0.002 n=6)
full/logs_p95_ns        34.06m ± 14%   12.63m ± 16%  -62.93% (p=0.002 n=6)
full/query_ns           28.20m ±  6%   36.90m ±  5%  +30.84% (p=0.002 n=6)
geomean                 19.30m         13.97m        -27.64%

               │     base     │                head                │
               │   items/s    │   items/s    vs base               │
off/items_s      263.8k ±  3%   260.2k ± 3%        ~ (p=0.589 n=6)
window/items_s   205.1k ±  8%   259.4k ± 4%  +26.44% (p=0.002 n=6)
full/items_s     162.0k ± 10%   256.9k ± 6%  +58.54% (p=0.002 n=6)
geomean          206.2k         258.8k       +25.52%

                │    base     │                head                │
                │   KiB/op    │   KiB/op     vs base               │
off/peak_kib      44.65k ± 4%   45.07k ± 4%        ~ (p=0.818 n=6)
window/peak_kib   44.67k ± 1%   47.32k ± 1%   +5.92% (p=0.002 n=6)
full/peak_kib     41.72k ± 8%   46.56k ± 3%  +11.59% (p=0.002 n=6)
geomean           43.66k        46.31k        +6.06%

             │    base     │                head                │
             │  scans/op   │  scans/op    vs base               │
window/scans   53.00 ± 19%   37.00 ± 14%  -30.19% (p=0.002 n=6)
full/scans     26.50 ± 17%   13.00 ± 15%  -50.94% (p=0.002 n=6)
geomean        37.48         21.93        -41.48%
```

## Sealed storage

```sh
just bench-storage
```

Each case imports 256 batches of 1,024 items, waits for default sealing
and verifies the count. The ratio divides uncompressed binary OTLP body
bytes by sealed logical bytes including manifests. It measures the entire
storage layout, including dictionary sharing and numeric encoding. The
comparison excludes HTTP framing, temporary WAL space, physical filesystem
allocation and a second copy on S3.

| Synthetic workload | OTLP bytes | Sealed bytes | Bytes per item | Ratio |
| --- | ---: | ---: | ---: | ---: |
| Regular integer gauges | 11,527,680 | 113,855 | 0.434 | 101.25× |
| Mixed metrics, 64 buckets | 17,504,000 | 358,287 | 1.367 | 48.85× |
| Mixed metrics, unique buckets | 25,541,178 | 1,676,968 | 6.397 | 15.23× |
| Request logs, unique IDs | 32,264,436 | 9,976,551 | 38.058 | 3.23× |

The regular gauges have predictable integer increments at fixed intervals.
The mixed cases count an OTLP histogram as one point. The logs contain
short recurring text, independent trace and span IDs and one request ID
per record. Different label churn, body entropy and seal timing can change
these numbers substantially. The tests do not compare different products
or isolate the effect of switching compression codecs.

## Large mixed run

`just bench-mixed --batches 4096 --seal-ms 100` sent 8,388,608 items
with a continuous reader. An initial attempt stopped on a retryable 503.
With the retry-aware driver, one log export retried after one second,
with 33,019,136 pending log WAL bytes observed near the 32 MiB limit.
No metric export retried. All eight checks passed before and after restart.

This single run completed 389 live scans and acknowledged 405,873 items/s
including the retry delay. Metric and log p95 were 8.0 and 8.7 ms. The
slowest log export took 1.007 seconds. Peak server RSS through sealing was
52.4 MiB. Throughput excludes draining the final WAL backlog. This short
burst does not establish a sustainable ingestion rate.
