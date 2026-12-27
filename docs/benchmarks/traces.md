# M6 trace ingestion and search

The optimized native build stores trace IDs and span status in separate
compressed columns. It shares repeated span headers and reconstructs
timestamps and empty fields when returning rows.

## Reproduce

```sh
just bench-traces --rounds 12
just bench-traces --mixed --batches 64 --seal-ms 100 --rounds 12
just bench-traces --rich --seal-ms 100 --rounds 6
```

The first case sends 32 batches of 1,024 spans with immediate sealing.
Each synthetic S3 read produces four spans with a shared trace ID.
One read in 32 reports a timeout. The mixed case uses the normal 100 ms
seal window and adds simultaneous high-cardinality metric and log exports,
with 65,536 items per signal. The rich case adds an event and a unique
attribute to every span. The last control repeats the first case with
`--directory` pointing to a tmpfs mount. That control cannot measure
durable throughput.

Each sender has one outstanding OTLP/HTTP Protobuf request over loopback.
The driver builds inputs before timing and starts a fresh local server
for each run. The first rate ends at the last acknowledgement across all
senders. The drained rate also includes waiting for sealing and polling
status. Trace p95 measures a batch round trip. CPU and peak RSS cover
the server through sealing. Trace bytes include manifests and sealed
segments, excluding temporary WALs and filesystem allocation overhead.

After verifying all signal counts, the driver times five requests per
query and reports the median, including HTTP and client JSON decoding.
The hit returns all four spans of the last trace and checks their IDs.
The other queries count matches. All queries check completeness.
These are warm, local scans after ingestion. No S3 latency is included.

## Results

On 32,768 spans with immediate sealing, median throughput rose from
216,000 to 263,400 spans/s through acknowledgement and from 166,300 to
177,000 spans/s through sealing. The trace footprint fell from 29.4 to
16.4 bytes/span. Counting errors took 0.44 ms and retrieving a trace
took 0.69 ms. The duration-only scan showed no clear change.

Under concurrent exports, the median trace lookup fell from 11.59 to
0.90 ms. Server CPU time fell 16% and peak RSS fell 15%. Export latency
varied widely on the first filesystem. Neither the mixed nor the rich case established
a change in ingestion throughput or p95. The tmpfs control isolates
the effect of removing durable disk writes. It cannot identify the
cause of a particular stall.

A separate diagnostic counted calls to malloc in the server across
ten pairs of trace hits and error counts. The baseline made 958,849
calls and the optimized build made 1,824. This single observation
includes background activity and excludes other allocation APIs.
A syscall trace counted 217 and 215 fsync calls respectively over each
whole diagnostic run, including setup and sealing.

## Paired measurements

Both native builds used Blood 0.0.25 on Linux x86-64 with a Ryzen 9
7950X3D. Disk runs used fresh Btrfs directories with copy-on-write
disabled. The benchmark ran exclusively with the same driver and inputs,
alternating baseline then optimized and optimized then baseline. The
workspace had no commits. The baseline and optimized executable SHA-256
identifiers were
`aa6ccf8423b7b8a40a9d6407e39d80a8d6b2e1b7e7983606e00e6e8a4a0d504b`
and `cc8c0a2b7bb46ec207ebca460dd8a8059a46001bac8ed18f2a38c4c779f9caa0`.
Benchstat marks unresolved differences with a tilde. A displayed p-value
of 0.000 is rounded. Rows ending in `_ns` use scaled seconds in the output.

### Isolated

```text
          │  base.txt   │              head.txt               │
          │   items/s   │   items/s    vs base                │
items_s     216.0k ± 4%   263.4k ± 3%  +21.94% (p=0.001 n=12)
drained_s   166.3k ± 5%   177.0k ± 2%   +6.43% (p=0.003 n=12)
geomean     189.6k        215.9k       +13.92%

             │   base.txt    │              head.txt               │
             │    sec/op     │   sec/op     vs base                │
trace_p95_ns     6.045m ± 6%   5.137m ± 6%  -15.02% (p=0.003 n=12)
count_ns         421.1µ ± 7%   380.8µ ± 3%   -9.57% (p=0.000 n=12)
duration_ns      1.123m ± 4%   1.062m ± 8%        ~ (p=0.219 n=12)
bucket_ns        5.524m ± 8%   1.656m ± 5%  -70.02% (p=0.000 n=12)
name_ns          6.987m ± 1%   1.395m ± 4%  -80.03% (p=0.000 n=12)
errors_ns      12934.1µ ± 1%   441.7µ ± 7%  -96.58% (p=0.000 n=12)
hit_ns          7256.4µ ± 1%   687.1µ ± 6%  -90.53% (p=0.000 n=12)
miss_ns         7179.0µ ± 1%   574.2µ ± 6%  -92.00% (p=0.000 n=12)
geomean          4.064m        977.9µ       -75.94%

            │   base.txt   │               head.txt               │
            │     B/op     │     B/op      vs base                │
trace_bytes   941.0Ki ± 0%   525.5Ki ± 0%  -44.15% (p=0.000 n=12)

         │  base.txt   │              head.txt               │
         │   KiB/op    │   KiB/op     vs base                │
peak_kib   34.25k ± 4%   22.48k ± 1%  -34.37% (p=0.000 n=12)

            │   base.txt   │              head.txt               │
            │     s/op     │    s/op      vs base                │
cpu_seconds   103.32m ± 4%   67.38m ± 5%  -34.79% (p=0.000 n=12)
```

### Mixed

```text
          │   base.txt   │              head.txt               │
          │   items/s    │   items/s     vs base               │
items_s     669.2k ±  4%   688.8k ± 60%       ~ (p=0.291 n=12)
drained_s   492.3k ± 26%   511.2k ± 53%       ~ (p=0.178 n=12)
geomean     574.0k         593.4k        +3.38%

             │    base.txt    │               head.txt                │
             │     sec/op     │    sec/op      vs base                │
trace_p95_ns     8.046m ± 11%   7.971m ± 361%        ~ (p=0.755 n=12)
count_ns         404.8µ ±  6%   326.4µ ±  17%  -19.38% (p=0.000 n=12)
duration_ns      1.284m ±  3%   1.250m ±   8%        ~ (p=0.078 n=12)
bucket_ns        6.678m ±  4%   1.637m ±   8%  -75.49% (p=0.000 n=12)
name_ns         11.063m ±  1%   1.406m ±   2%  -87.29% (p=0.000 n=12)
errors_ns      25390.1µ ±  2%   426.2µ ±  12%  -98.32% (p=0.000 n=12)
hit_ns         11590.8µ ±  1%   904.2µ ±   6%  -92.20% (p=0.000 n=12)
miss_ns        11345.5µ ±  1%   706.5µ ±  11%  -93.77% (p=0.000 n=12)
geomean          5.645m         1.093m         -80.64%

            │   base.txt    │               head.txt               │
            │     B/op      │     B/op      vs base                │
trace_bytes   1646.8Ki ± 0%   944.1Ki ± 0%  -42.67% (p=0.000 n=12)

         │  base.txt   │              head.txt               │
         │   KiB/op    │   KiB/op     vs base                │
peak_kib   44.85k ± 3%   38.03k ± 2%  -15.20% (p=0.000 n=12)

            │  base.txt   │              head.txt               │
            │    s/op     │    s/op      vs base                │
cpu_seconds   356.5m ± 5%   300.4m ± 4%  -15.74% (p=0.000 n=12)
```

### Rich

```text
          │   base.txt   │              head.txt              │
          │   items/s    │   items/s     vs base              │
items_s     258.8k ± 64%   279.1k ± 93%       ~ (p=0.394 n=6)
drained_s   142.7k ± 50%   148.5k ± 88%       ~ (p=0.394 n=6)
geomean     192.2k         203.6k        +5.92%

             │    base.txt     │               head.txt                │
             │     sec/op      │     sec/op      vs base               │
trace_p95_ns     5.998m ± 559%   5.450m ± 1325%        ~ (p=0.394 n=6)
count_ns         370.3µ ±  13%   309.3µ ±   11%  -16.48% (p=0.015 n=6)
duration_ns     1018.1µ ±  14%   938.1µ ±    7%        ~ (p=0.180 n=6)
bucket_ns        6.755m ±   9%   6.328m ±   23%   -6.32% (p=0.026 n=6)
name_ns          8.021m ±   6%   5.367m ±   24%  -33.09% (p=0.002 n=6)
errors_ns      15300.0µ ±   2%   375.5µ ±    4%  -97.55% (p=0.002 n=6)
hit_ns          9293.8µ ±   1%   963.5µ ±   22%  -89.63% (p=0.002 n=6)
miss_ns         9036.3µ ±   2%   497.7µ ±    2%  -94.49% (p=0.002 n=6)
geomean          4.463m          1.328m          -70.25%

            │   base.txt    │              head.txt               │
            │     B/op      │     B/op      vs base               │
trace_bytes   1142.3Ki ± 0%   686.3Ki ± 1%  -39.92% (p=0.002 n=6)

         │  base.txt   │              head.txt               │
         │   KiB/op    │    KiB/op     vs base               │
peak_kib   36.93k ± 7%   32.09k ± 12%  -13.10% (p=0.009 n=6)

            │   base.txt   │           head.txt            │
            │     s/op     │     s/op      vs base         │
cpu_seconds   105.50m ± 5%   86.91m ± 31%  ~ (p=0.065 n=6)
```

### Memory

```text
          │   base.txt   │               head.txt               │
          │   items/s    │    items/s     vs base               │
items_s     775.1k ± 25%   1225.5k ± 10%  +58.11% (p=0.002 n=6)
drained_s   683.1k ± 22%   1210.7k ±  9%  +77.24% (p=0.002 n=6)
geomean     727.6k          1.218M        +67.40%

             │   base.txt    │              head.txt               │
             │    sec/op     │    sec/op     vs base               │
trace_p95_ns     2.421m ± 5%   1.613m ± 13%  -33.39% (p=0.002 n=6)
count_ns         422.1µ ± 4%   423.7µ ± 11%        ~ (p=0.937 n=6)
duration_ns      1.103m ± 7%   1.107m ±  7%        ~ (p=0.589 n=6)
bucket_ns        5.529m ± 7%   1.666m ±  8%  -69.87% (p=0.002 n=6)
name_ns          6.991m ± 4%   1.384m ±  8%  -80.20% (p=0.002 n=6)
errors_ns      13022.7µ ± 1%   429.1µ ±  8%  -96.71% (p=0.002 n=6)
hit_ns          7284.4µ ± 2%   683.9µ ±  5%  -90.61% (p=0.002 n=6)
miss_ns         7158.1µ ± 1%   580.3µ ±  5%  -91.89% (p=0.002 n=6)
geomean          3.622m        859.2µ        -76.27%

            │   base.txt   │              head.txt               │
            │     B/op     │     B/op      vs base               │
trace_bytes   941.0Ki ± 0%   525.5Ki ± 0%  -44.15% (p=0.002 n=6)

         │  base.txt   │              head.txt              │
         │   KiB/op    │   KiB/op     vs base               │
peak_kib   25.73k ± 2%   20.96k ± 1%  -18.54% (p=0.002 n=6)

            │   base.txt   │              head.txt              │
            │     s/op     │    s/op      vs base               │
cpu_seconds   64.12m ± 11%   35.33m ± 5%  -44.90% (p=0.002 n=6)
```

## Second local filesystem

The mixed and rich cases ran again on another Btrfs filesystem with
copy-on-write disabled, using six alternating pairs each. The repeat
still did not resolve a mixed throughput or trace p95 difference.
Rich throughput rose 11.83% through acknowledgement and 6.76% through
sealing on this filesystem. The difference between filesystems alone
does not establish the cause of the earlier latency spikes.

### Mixed repeat

```text
          │  base.txt   │             head.txt              │
          │   items/s   │   items/s    vs base              │
items_s     586.1k ± 4%   617.4k ± 9%       ~ (p=0.132 n=6)
drained_s   450.4k ± 3%   468.3k ± 7%       ~ (p=0.132 n=6)
geomean     513.8k        537.7k       +4.66%

             │    base.txt    │              head.txt               │
             │     sec/op     │    sec/op     vs base               │
trace_p95_ns     9.750m ± 29%   8.410m ± 16%        ~ (p=0.065 n=6)
count_ns         392.8µ ± 10%   324.7µ ±  8%  -17.34% (p=0.002 n=6)
duration_ns      1.252m ± 14%   1.220m ±  5%        ~ (p=0.394 n=6)
bucket_ns        6.605m ± 12%   1.679m ± 10%  -74.59% (p=0.002 n=6)
name_ns         11.066m ±  1%   1.444m ±  7%  -86.95% (p=0.002 n=6)
errors_ns      25381.9µ ±  2%   430.8µ ±  5%  -98.30% (p=0.002 n=6)
hit_ns         11603.7µ ±  1%   885.0µ ±  4%  -92.37% (p=0.002 n=6)
miss_ns        11265.2µ ±  2%   711.3µ ± 11%  -93.69% (p=0.002 n=6)
geomean          5.730m         1.103m        -80.75%

            │   base.txt    │              head.txt               │
            │     B/op      │     B/op      vs base               │
trace_bytes   1646.8Ki ± 0%   944.1Ki ± 0%  -42.67% (p=0.002 n=6)

         │  base.txt   │              head.txt              │
         │   KiB/op    │   KiB/op     vs base               │
peak_kib   45.46k ± 4%   38.28k ± 3%  -15.79% (p=0.002 n=6)

            │  base.txt   │              head.txt              │
            │    s/op     │    s/op      vs base               │
cpu_seconds   342.3m ± 7%   293.7m ± 5%  -14.19% (p=0.002 n=6)
```

### Rich repeat

```text
          │  base.txt   │              head.txt              │
          │   items/s   │   items/s    vs base               │
items_s     208.7k ± 5%   233.3k ± 8%  +11.83% (p=0.009 n=6)
drained_s   126.2k ± 4%   134.7k ± 6%   +6.76% (p=0.009 n=6)
geomean     162.3k        177.3k        +9.26%

             │    base.txt    │              head.txt               │
             │     sec/op     │    sec/op     vs base               │
trace_p95_ns     6.949m ± 14%   6.827m ± 16%        ~ (p=0.180 n=6)
count_ns         358.4µ ±  7%   316.1µ ±  8%  -11.79% (p=0.004 n=6)
duration_ns     1039.7µ ± 13%   991.8µ ± 13%        ~ (p=0.818 n=6)
bucket_ns        6.738m ±  4%   6.443m ±  4%   -4.39% (p=0.026 n=6)
name_ns          8.059m ±  1%   5.488m ±  6%  -31.90% (p=0.002 n=6)
errors_ns      15501.4µ ±  3%   366.4µ ±  9%  -97.64% (p=0.002 n=6)
hit_ns          9343.8µ ±  2%   915.9µ ± 11%  -90.20% (p=0.002 n=6)
miss_ns         9064.1µ ±  2%   503.6µ ±  2%  -94.44% (p=0.002 n=6)
geomean          4.553m         1.375m        -69.79%

            │   base.txt    │              head.txt               │
            │     B/op      │     B/op      vs base               │
trace_bytes   1142.3Ki ± 0%   686.3Ki ± 0%  -39.92% (p=0.002 n=6)

         │  base.txt   │             head.txt              │
         │   KiB/op    │   KiB/op     vs base              │
peak_kib   36.60k ± 2%   33.08k ± 3%  -9.63% (p=0.002 n=6)

            │   base.txt   │              head.txt               │
            │     s/op     │     s/op      vs base               │
cpu_seconds   105.32m ± 7%   83.68m ± 14%  -20.54% (p=0.002 n=6)
```
