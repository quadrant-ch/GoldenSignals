# Metrics retention and compaction

Use an existing directory on the target volume. Each run creates a fresh
temporary store, checks the sealed sample count and average, and compares
the server's byte counter with the files on disk.

```sh
just bench-retention --directory "$PWD"
just bench-retention --directory "$PWD" --sparse
```

## Workloads

- Dense gauges use eight segments, each with 128 samples for each of 32
  buckets. A five-minute summary replaces each series within a segment.
  All 32,768 input samples still contribute to the average.
- Sparse gauges use eight segments of 32 points, one value per bucket in
  each export. The lossless case merges them into one segment and retains
  all 256 points. No downsampling is enabled.

The native build ran on Linux with a Ryzen 9 7950X3D and encrypted Btrfs
on the second NVMe volume. Six pairs alternate policy order. Each uses a
new server, loopback HTTP Protobuf, a fixed random seed, and immediate WAL
rotation to fix segment boundaries. Stored bytes include active manifests
and bodies. They exclude filesystem allocation and temporary rewrite space.
The average query uses the median of 20 HTTP calls after one warmup.
Readiness measures the whole replay through sealing and any requested
rewrite. CPU and peak RSS come from the server at readiness. These timers
include background work after durable acknowledgement.

See the [individual runs](retention-m3.jsonl). Inputs with fewer repeated
series may save less space. The worker skips replacements that would not
shrink the stored data. These tests exercise local storage. Remote expiry,
recovery and independent resolutions have integration coverage using Moto.

## Benchstat

Time rows use seconds with SI prefixes. Byte rows use bytes. A tilde
indicates an unresolved difference. Ignore geomeans across unlike metrics.

### Dense gauges

~~~
             │      raw       │                 roll                 │
             │      B/op      │     B/op       vs base               │
stored_bytes   148.55Ki ±  0%   11.76Ki ±  0%  -92.08% (p=0.002 n=6)
peak_kib        29.77Mi ± 13%   29.86Mi ± 12%        ~ (p=0.394 n=6)
geomean         2.078Mi         599.6Ki        -71.83%

            │     raw      │                roll                │
            │    sec/op    │   sec/op     vs base               │
query_us      1253.7µ ± 2%   433.2µ ± 9%  -65.45% (p=0.002 n=6)
ready_ms       128.4m ± 6%   148.3m ± 3%  +15.47% (p=0.002 n=6)
cpu_seconds    38.61m ± 4%   47.91m ± 5%  +24.08% (p=0.002 n=6)
geomean        18.39m        14.55m       -20.89%
~~~

### Sparse gauges

~~~
             │   separate   │               merged                │
             │     B/op     │     B/op      vs base               │
stored_bytes   5.394Ki ± 0%   1.626Ki ± 0%  -69.85% (p=0.002 n=6)
peak_kib       13.16Mi ± 1%   13.31Mi ± 2%   +1.19% (p=0.002 n=6)
geomean        269.6Ki        148.9Ki       -44.77%

            │   separate   │               merged                │
            │    sec/op    │    sec/op     vs base               │
query_us      294.9µ ± 10%   227.1µ ± 15%  -23.01% (p=0.002 n=6)
ready_ms      125.0m ±  9%   137.6m ±  3%  +10.07% (p=0.015 n=6)
cpu_seconds   17.95m ±  6%   19.87m ±  6%  +10.73% (p=0.004 n=6)
geomean       8.713m         8.531m         -2.10%
~~~

### Default high-turnover queries

The default comparison uses ten alternating pairs of the M2 and M3 native
release builds with all optional policies disabled. Each run uses the
`bench-queries` turnover workload of 32,768 points with five timed calls
per case after warmup. The extra manifest fields increase disk use slightly.
There was no commit baseline. Binary SHA-256 identifiers follow.

- `4ddd4e622e2b277519ae531b2219034b4e480e5ffb6d61c293d2eb45a919c168`
- `7154c3e815f39ad619b7e17f523429dbef4231bb5a72cc43071a29d22100d1db`

~~~
               │   base.stat   │           gs-native.stat            │
               │    sec/op     │    sec/op     vs base               │
count             253.0µ ± 13%   253.5µ ±  7%       ~ (p=0.726 n=10)
filtered_count    972.0µ ±  5%   912.5µ ± 10%       ~ (p=0.143 n=10)
discovery        1035.0µ ±  5%   969.5µ ±  4%  -6.33% (p=0.014 n=10)
sum               5.401m ±  4%   5.361m ±  3%       ~ (p=0.542 n=10)
rate              11.29m ± 13%   11.38m ±  9%       ~ (p=0.631 n=10)
p99               3.721m ±  6%   3.727m ±  3%       ~ (p=0.912 n=10)
selective         6.954m ±  2%   6.895m ±  3%       ~ (p=0.481 n=10)
buckets           6.460m ±  7%   6.688m ±  8%       ~ (p=0.579 n=10)
geomean           2.672m         2.639m        -1.23%

     │  base.stat   │           gs-native.stat            │
     │     B/op     │     B/op      vs base               │
Disk   207.0Ki ± 0%   207.5Ki ± 0%  +0.24% (p=0.000 n=10)
~~~
