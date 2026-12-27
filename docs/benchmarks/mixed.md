# M5 mixed metrics and logs

Run the native server on a fresh local store for each measurement.

```sh
just bench-mixed --batches 32
just bench-mixed --batches 256
just bench-mixed --batches 2048 --seal-ms 100
just bench-mixed --batches 4096 --seal-ms 100
```

Two concurrent senders replay prebuilt OTLP/HTTP Protobuf batches of 1,024
items each. Every metric point has a different bucket and every log has a
different request ID. Logs share 64 buckets. A third client alternates
between looking for the last request ID and counting duration histograms.
The senders run at maximum speed with one request outstanding each. All
clients use new loopback connections. There is no S3 traffic.

Throughput includes both senders through the last durable acknowledgement.
The reader may finish one outstanding query afterwards.
The current driver also reports `drained_items_s`, which includes this last
query and the wait for both sealers to finish. Peak RSS and CPU
time come from the server after the last seal. Bytes are logical local
storage including manifests. Each query time is the median of five HTTP
count requests after sealing. The benchmark checks completeness and exact
counts, kills the process, reopens the same store and repeats all eight
checks. Fixture creation, final sealing, query checks and restart are
outside the throughput timer.
The current driver retries a 503 with `Retry-After: 1` up to three times per
request. Retry delays count toward acknowledgement latency and throughput.
It reports retries and the largest pending byte count observed at rejection.
The original runs below used a client that stopped on any rejection.

## Raw attribute filtering

The engine now skips dictionaries and individual series when an unescaped
point value is absent. A possible match still needs an exact key and typed
value comparison. JSON escapes force a fallback. A matching resource or
scope header can satisfy all filters once for every series sharing it.
A header miss still checks literal point keys such as `resource.service.name`.
The raw path caches match decisions without building a grouping descriptor
per series. This adds no persistent index and changes no stored bytes.

## Paired runs

The comparison used Linux x86-64, local Btrfs and immediate sealing for
repeatable segment sizes. Each size ran six pairs, reversing order every
round. The two uncommitted native builds have SHA-256 identifiers
`477ae5baca12464b5e5114885e5a21c0bf65f4bed99a43d39a0160765355b911`
and `54ca6d4f2fad04978b64365f837efce7a0ba964b67d7e50125e39a2091fcc622`.
Benchstat reports medians across runs. A tilde means the comparison was
inconclusive. Times include client overhead. The number of live scans
varies with the duration of ingestion and query latency.

### 32768 items per signal

```text
               │     base      │                head                 │
               │    sec/op     │    sec/op     vs base               │
metrics_p95_ns    19.31m ± 49%   15.09m ± 26%  -21.82% (p=0.041 n=6)
metrics_max_ns    24.35m ± 34%   18.50m ± 32%  -24.03% (p=0.041 n=6)
logs_p95_ns       18.64m ± 39%   16.32m ± 29%        ~ (p=0.180 n=6)
logs_max_ns       21.23m ± 44%   18.56m ± 37%  -12.56% (p=0.041 n=6)
metrics_ns        394.0µ ± 29%   387.8µ ± 12%        ~ (p=0.589 n=6)
duration_ns       1.197m ±  5%   1.240m ± 10%        ~ (p=0.093 n=6)
metric_id_ns     17.137m ±  3%   2.721m ±  4%  -84.12% (p=0.002 n=6)
logs_ns           492.7µ ± 12%   445.9µ ± 10%        ~ (p=0.132 n=6)
request_id_ns    14.408m ±  4%   2.185m ±  5%  -84.84% (p=0.002 n=6)
bucket_ns        14.252m ±  3%   4.238m ±  3%  -70.26% (p=0.002 n=6)
resource_ns      19.271m ±  2%   3.432m ±  4%  -82.19% (p=0.002 n=6)
errors_ns         6.882m ± 11%   6.827m ±  2%        ~ (p=0.310 n=6)
geomean           7.223m         3.853m        -46.66%

        │     base     │             head             │
        │   items/s    │   items/s    vs base         │
items_s   199.9k ± 17%   225.7k ± 7%  ~ (p=0.093 n=6)

           │    base     │                head                │
           │  scans/op   │  scans/op    vs base               │
live_scans   28.50 ± 12%   37.00 ± 16%  +29.82% (p=0.004 n=6)

              │     base     │                 head                 │
              │     B/op     │     B/op      vs base                │
metrics_bytes   248.6Ki ± 0%   248.6Ki ± 0%       ~ (p=1.000 n=6) ¹
logs_bytes      1.201Mi ± 0%   1.201Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean         552.9Ki        552.9Ki       +0.00%
¹ all samples are equal

         │    base     │               head                │
         │   KiB/op    │   KiB/op     vs base              │
peak_kib   34.76k ± 4%   36.43k ± 4%  +4.82% (p=0.026 n=6)

            │    base     │             head             │
            │    s/op     │    s/op      vs base         │
cpu_seconds   416.2m ± 7%   400.1m ± 7%  ~ (p=0.310 n=6)
```

### 262144 items per signal

```text
               │     base      │                head                 │
               │    sec/op     │    sec/op     vs base               │
metrics_p95_ns    73.17m ± 32%   42.39m ± 47%  -42.07% (p=0.004 n=6)
metrics_max_ns   108.23m ± 17%   62.81m ± 43%  -41.96% (p=0.002 n=6)
logs_p95_ns       79.04m ± 20%   43.63m ± 15%  -44.81% (p=0.002 n=6)
logs_max_ns      114.46m ±  9%   73.37m ± 36%  -35.90% (p=0.002 n=6)
metrics_ns        1.516m ±  9%   1.653m ±  4%   +9.04% (p=0.041 n=6)
duration_ns       7.640m ±  2%   7.545m ±  3%        ~ (p=0.240 n=6)
metric_id_ns     133.39m ±  1%   18.52m ±  4%  -86.11% (p=0.002 n=6)
logs_ns           2.202m ± 12%   2.117m ±  5%        ~ (p=0.310 n=6)
request_id_ns    111.68m ±  1%   15.36m ±  5%  -86.25% (p=0.002 n=6)
bucket_ns        111.99m ±  1%   32.22m ±  3%  -71.23% (p=0.002 n=6)
resource_ns      149.52m ±  1%   26.18m ±  2%  -82.49% (p=0.002 n=6)
errors_ns         53.29m ±  3%   53.22m ±  1%        ~ (p=0.937 n=6)
geomean           41.25m         19.42m        -52.93%

        │    base     │                head                │
        │   items/s   │   items/s    vs base               │
items_s   116.7k ± 8%   154.6k ± 8%  +32.49% (p=0.002 n=6)

           │    base     │            head             │
           │  scans/op   │  scans/op   vs base         │
live_scans   116.0 ± 10%   113.5 ± 6%  ~ (p=0.091 n=6)

              │     base     │                 head                 │
              │     B/op     │     B/op      vs base                │
metrics_bytes   1.936Mi ± 0%   1.936Mi ± 0%       ~ (p=1.000 n=6) ¹
logs_bytes      9.596Mi ± 0%   9.596Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean         4.310Mi        4.310Mi       +0.00%
¹ all samples are equal

         │    base     │               head                │
         │   KiB/op    │   KiB/op     vs base              │
peak_kib   44.35k ± 2%   46.34k ± 3%  +4.48% (p=0.006 n=6)

            │    base    │               head                │
            │    s/op    │    s/op     vs base               │
cpu_seconds   6.007 ± 8%   4.975 ± 5%  -17.18% (p=0.002 n=6)
```

### Interpretation

At 262,144 items per signal, combined throughput rose 32.49% and CPU
time through sealing fell 17.18%. The smaller run did not resolve a
throughput change. Peak server RSS rose in both comparisons, by about
2 MiB in the larger one. Both versions wrote identical logical byte
counts. The combined severity, bucket and body query still needs the
record frame and showed no resolved improvement.

Unfiltered metric counts took 0.14 ms longer in the larger comparison.
An isolated rerun used one fixed set of 256 sealed metric segments across
ten alternating pairs. Each process warmed up with three counts, then
reported the median of 51. This did not resolve a difference.

```text
           │    base     │             head              │
           │   sec/op    │   sec/op     vs base          │
metrics_ns   1.448m ± 8%   1.441m ± 3%  ~ (p=0.684 n=10)
```

## Default sealing

A single run with the default 100 ms seal interval ingested 2,097,152
points and as many logs in 27.2 seconds. It completed 730 live scans
and all eight checks passed before and after restart. The server peaked
at 37.9 MiB through sealing. The client holds prebuilt batches separately.
Metric and log acknowledgements reached 67.2 and 64.3 ms at p95, with
maxima of 124.8 and 156.4 ms. These are local observations under continuous
scanning. They do not establish a sustained production capacity or isolate
filesystem latency.

A second single run doubled the workload to 8,388,608 items. Ingestion
took 92.7 seconds at 90,446 items/s, with 1,274 live scans. All checks
passed again. Peak server RSS through sealing was 38.3 MiB. Metric and
log p95 acknowledgement times were 133.8 and 143.2 ms, with maxima of
234.2 and 280.3 ms. The final request ID lookup took 232 ms and the
combined error query took 826 ms. Both readers scan the growing history.
To investigate the tail, compare the same load with a fixed query window
and with no reader before changing how HTTP workers schedule scans.
