# WAL replay and sealing

```sh
just bench-sealing --segments 40
```

Each run starts a new server with 40 closed WALs for a single signal.
The files are copies of one real WAL containing four 1,024-item synthetic
OTLP batches. The metrics have a new bucket per point. The logs have a
unique request ID per record within each WAL. The timer starts before
launch and ends when the status endpoint reports zero pending segments.
It includes replay, compression, durable segment and manifest writes,
WAL removal and catalog updates. The driver checks the replay count, total
and filtered record counts, remaining WALs and segment count.

## Results

On Linux x86-64 with Blood 0.0.25 and local Btrfs, the new sealer drained
163,840 points in 446 ms and as many logs in 481 ms. Throughput increased
52% for metrics and 63% for logs. Process CPU time fell 11% and 14%.
Peak server memory increased about 7.4 MiB and 8.7 MiB respectively.
Logical storage was identical. In a separate cross-version check, 14
native segments with varying WAL lengths were byte-identical, and both
binaries verified the other build's files. These are recovery rates with a ready
backlog. They exclude request validation at ingestion and S3 publication.

Each comparison ran six pairs per signal, reversing binary and signal
order every round. Benchstat reports medians. A tilde indicates an
unresolved difference. The uncommitted native builds have these SHA-256
identifiers.

| Build | SHA-256 |
| --- | --- |
| base | `83670d891e7a80a7fc1ba861da6860e3d9ffd2a0057142bb45200639198fbc74` |
| reuse | `59754d2d907f97a9d62fc4b32847490fc756eb9e390c7b8b4f1b09e5155acd95` |
| paired | `d40cbc7c3521dd7d35614a661acdea52d74e6822375e62838289136298d7c388` |
| grouped | `a855838a64874789859dc8dd887ff0da4682ff39913d0d3876bfc6ad516be4ca` |
| head | `7bd8608ee49a8e883cf29957dc81b68f52d8783c401d068b6ff78a339d627cbb` |

The final build (head) removes an unused clock dependency from grouped.
The second comparison isolates buffer reuse. The third measures reuse plus
parallel preparation. The fourth compares the pair with and without sharing
the directory sync after WAL removal.
A separate syscall count with 12 WALs per signal, including fixture setup,
recorded 134 fsync calls before and 122 after. Each of the 12 pairs saved
one directory sync. Each individual manifest still gets a durable write.

### Baseline to final

```text
                   │    base     │                head                 │
                   │   sec/op    │    sec/op     vs base               │
metrics/elapsed_ns   677.0m ± 1%   445.8m ± 13%  -34.16% (p=0.002 n=6)
logs/elapsed_ns      783.8m ± 2%   480.8m ±  3%  -38.66% (p=0.002 n=6)
geomean              728.5m        463.0m        -36.45%

                │    base     │                head                 │
                │   items/s   │   items/s     vs base               │
metrics/items_s   242.0k ± 1%   367.5k ± 11%  +51.88% (p=0.002 n=6)
logs/items_s      209.0k ± 2%   340.8k ±  3%  +63.03% (p=0.002 n=6)
geomean           224.9k        353.9k        +57.36%

                    │    base     │                head                │
                    │    s/op     │    s/op      vs base               │
metrics/cpu_seconds   215.9m ± 3%   192.6m ± 4%  -10.80% (p=0.002 n=6)
logs/cpu_seconds      315.2m ± 1%   272.4m ± 5%  -13.57% (p=0.002 n=6)
geomean               260.9m        229.1m       -12.20%

                 │    base     │                head                │
                 │   KiB/op    │   KiB/op     vs base               │
metrics/peak_kib   17.03k ± 1%   24.64k ± 1%  +44.69% (p=0.002 n=6)
logs/peak_kib      19.28k ± 3%   28.21k ± 0%  +46.34% (p=0.002 n=6)
geomean            18.12k        26.37k       +45.51%

                     │     base     │                 head                 │
                     │     B/op     │     B/op      vs base                │
metrics/stored_bytes   1.103Mi ± 0%   1.103Mi ± 0%       ~ (p=1.000 n=6) ¹
logs/stored_bytes      5.941Mi ± 0%   5.941Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean                2.560Mi        2.560Mi       +0.00%
¹ all samples are equal
```

### Buffer reuse

```text
                   │    base     │               reuse               │
                   │   sec/op    │   sec/op     vs base              │
metrics/elapsed_ns   700.5m ± 4%   673.6m ± 1%  -3.84% (p=0.002 n=6)
logs/elapsed_ns      798.0m ± 2%   765.9m ± 1%  -4.01% (p=0.002 n=6)
geomean              747.7m        718.3m       -3.93%

                │    base     │               reuse               │
                │   items/s   │   items/s    vs base              │
metrics/items_s   233.9k ± 4%   243.2k ± 1%  +4.00% (p=0.002 n=6)
logs/items_s      205.3k ± 2%   213.9k ± 1%  +4.18% (p=0.002 n=6)
geomean           219.1k        228.1k       +4.09%

                    │    base     │               reuse                │
                    │    s/op     │    s/op      vs base               │
metrics/cpu_seconds   213.9m ± 2%   185.9m ± 3%  -13.09% (p=0.002 n=6)
logs/cpu_seconds      314.5m ± 3%   284.5m ± 4%   -9.54% (p=0.002 n=6)
geomean               259.4m        230.0m       -11.33%

                 │    base     │               reuse                │
                 │   KiB/op    │   KiB/op     vs base               │
metrics/peak_kib   17.28k ± 3%   19.06k ± 0%  +10.29% (p=0.002 n=6)
logs/peak_kib      19.25k ± 2%   20.01k ± 0%   +3.95% (p=0.002 n=6)
geomean            18.24k        19.53k        +7.07%

                     │     base     │                reuse                 │
                     │     B/op     │     B/op      vs base                │
metrics/stored_bytes   1.103Mi ± 0%   1.103Mi ± 0%       ~ (p=1.000 n=6) ¹
logs/stored_bytes      5.941Mi ± 0%   5.941Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean                2.560Mi        2.560Mi       +0.00%
¹ all samples are equal
```

### Baseline to parallel preparation with reuse

```text
                   │    base     │               paired                │
                   │   sec/op    │    sec/op     vs base               │
metrics/elapsed_ns   701.6m ± 1%   512.4m ± 11%  -26.97% (p=0.002 n=6)
logs/elapsed_ns      794.6m ± 4%   552.3m ±  2%  -30.49% (p=0.002 n=6)
geomean              746.7m        532.0m        -28.75%

                │    base     │               paired                │
                │   items/s   │   items/s     vs base               │
metrics/items_s   233.5k ± 1%   319.8k ± 10%  +36.94% (p=0.002 n=6)
logs/items_s      206.2k ± 4%   296.6k ±  2%  +43.86% (p=0.002 n=6)
geomean           219.4k        308.0k        +40.36%

                    │    base     │               paired               │
                    │    s/op     │    s/op      vs base               │
metrics/cpu_seconds   216.9m ± 3%   193.1m ± 3%  -10.95% (p=0.002 n=6)
logs/cpu_seconds      312.6m ± 7%   278.6m ± 2%  -10.86% (p=0.002 n=6)
geomean               260.4m        232.0m       -10.90%

                 │    base     │               paired               │
                 │   KiB/op    │   KiB/op     vs base               │
metrics/peak_kib   17.19k ± 2%   24.61k ± 0%  +43.14% (p=0.002 n=6)
logs/peak_kib      19.48k ± 4%   28.22k ± 0%  +44.83% (p=0.002 n=6)
geomean            18.30k        26.35k       +43.98%

                     │     base     │                paired                │
                     │     B/op     │     B/op      vs base                │
metrics/stored_bytes   1.103Mi ± 0%   1.103Mi ± 0%       ~ (p=1.000 n=6) ¹
logs/stored_bytes      5.941Mi ± 0%   5.941Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean                2.560Mi        2.560Mi       +0.00%
¹ all samples are equal
```

### Shared directory sync

```text
                   │   paired    │              grouped               │
                   │   sec/op    │   sec/op     vs base               │
metrics/elapsed_ns   509.5m ± 7%   443.0m ± 3%  -13.04% (p=0.002 n=6)
logs/elapsed_ns      546.6m ± 2%   497.1m ± 4%   -9.05% (p=0.002 n=6)
geomean              527.7m        469.3m       -11.07%

                │   paired    │              grouped               │
                │   items/s   │   items/s    vs base               │
metrics/items_s   321.6k ± 6%   369.8k ± 3%  +15.00% (p=0.002 n=6)
logs/items_s      299.8k ± 2%   329.6k ± 5%   +9.95% (p=0.002 n=6)
geomean           310.5k        349.1k       +12.44%

                    │   paired    │              grouped              │
                    │    s/op     │    s/op      vs base              │
metrics/cpu_seconds   189.8m ± 5%   182.5m ± 2%  -3.85% (p=0.004 n=6)
logs/cpu_seconds      272.3m ± 2%   274.4m ± 3%       ~ (p=0.394 n=6)
geomean               227.3m        223.7m       -1.58%

                 │   paired    │              grouped              │
                 │   KiB/op    │   KiB/op     vs base              │
metrics/peak_kib   24.57k ± 0%   24.57k ± 1%       ~ (p=0.775 n=6)
logs/peak_kib      28.18k ± 0%   28.17k ± 0%       ~ (p=0.818 n=6)
geomean            26.31k        26.30k       -0.02%

                     │    paired    │               grouped                │
                     │     B/op     │     B/op      vs base                │
metrics/stored_bytes   1.103Mi ± 0%   1.103Mi ± 0%       ~ (p=1.000 n=6) ¹
logs/stored_bytes      5.941Mi ± 0%   5.941Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean                2.560Mi        2.560Mi       +0.00%
¹ all samples are equal
```

## Mixed traffic

One run of the grouped build with `just bench-mixed --batches 4096 --seal-ms 100` acknowledged
8,388,608 items at 440,811 items/s while completing 401 scans. No sender
retried. Acknowledgements reached 7.6 ms at p95 for metrics and 8.3 ms
for logs. Peak server RSS through sealing was 41.7 MiB. All eight checks
passed before and after restart. This is a burst observation through the
last acknowledgement. A busy store can still reject work at the pending
WAL or disk limit.

### Live comparison

Six alternating pairs of `just bench-mixed --batches 512 --seal-ms 100`
sent 1,048,576 items per run with continuous queries. The timer for
`drained_items_s` includes completion of the last live scan and both
sealers. CPU time through sealing fell 6.63%. Neither throughput measure,
p95 acknowledgement latency nor peak RSS showed a resolved change. No
sender retried. This smaller workload generally kept up even on the
baseline. See the [workload details](mixed.md).

```text
                │    base     │               head                │
                │   items/s   │   items/s    vs base              │
items_s           437.7k ± 1%   434.2k ± 3%       ~ (p=0.065 n=6)
drained_items_s   419.8k ± 1%   416.3k ± 3%       ~ (p=0.093 n=6)
geomean           428.7k        425.1k       -0.82%

               │     base     │                head                │
               │    sec/op    │    sec/op     vs base              │
logs_p95_ns      7.909m ± 10%   8.271m ±  8%       ~ (p=0.589 n=6)
metrics_p95_ns   7.608m ± 14%   8.054m ± 12%       ~ (p=0.699 n=6)
geomean          7.757m         8.162m        +5.21%

         │    base     │             head             │
         │   KiB/op    │   KiB/op     vs base         │
peak_kib   41.78k ± 5%   43.24k ± 4%  ~ (p=0.065 n=6)

            │    base    │               head               │
            │    s/op    │    s/op     vs base              │
cpu_seconds   3.932 ± 2%   3.671 ± 1%  -6.63% (p=0.002 n=6)

                 │     base     │              head               │
                 │  replays/op  │ replays/op  vs base             │
metrics_replayed   0.000 ± 0%     0.000 ± 0%  ~ (p=1.000 n=6) ¹
logs_replayed      1.000 ±  ?     0.000 ± 0%  ~ (p=0.061 n=6)
geomean                       ²               ?               ² ³
¹ all samples are equal
² summaries must be >0 to compute geomean
³ ratios must be >0 to compute geomean

                │     base     │                head                │
                │  retries/op  │ retries/op  vs base                │
metrics_retries   0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
logs_retries      0.000 ± 0%     0.000 ± 0%       ~ (p=1.000 n=6) ¹
geomean                      ²               +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

           │    base    │            head             │
           │  scans/op  │  scans/op   vs base         │
live_scans   169.0 ± 2%   173.0 ± 3%  ~ (p=0.143 n=6)
```
