# Resident memory for remote history

The catalog keeps the decoded bytes of each trace-ID filter. It checks
the checksum on installation. Scan snapshots copy the probe result
instead of cloning the encoded string and decoding it for every lookup.
This requires no change to stored manifests or S3 objects.

## Catalog test

The focused test isolated catalog costs from ingestion and S3 traffic.
One native segment held 8,192 synthetic logs from
`benchmarks.logs.workload(1, 8192, unique=True)`. Its 10,240-byte filter
occupied 13,656 Base64 characters. Each fresh local store had 2,048 copies
of this published manifest with consecutive IDs and no local segments.
This simulates the index size for 16,777,216 records with repeated IDs.
It does not measure false-positive rates for independent filters.

Startup time ran from process launch to the listening URL. The harness
sampled Linux process RSS from smaps_rollup at that point, then again
after eleven HTTP log counts with limit zero and a trace ID of sixteen
0xab bytes. Each query had to return a complete zero. The per-run latency
is the median of those calls. Both builds skipped every segment body.

The packed catalog reduced whole-process RSS by 25.43% before queries
and 44.22% after scans. The missing-ID query fell from 4.22 ms to
0.297 ms. Local restart took 40.14 ms, down from 41.57 ms.
Memory still scales with retained history. The 32 KiB cap applies per
filter, and there is no global index budget.

## Method

Each case used six pairs, alternating which binary ran first, on the
same Linux x86-64 host with Blood 0.0.25, fresh Btrfs directories with
copy-on-write disabled, a host lock and a timeout. The workspace had no
commits. Native executable SHA-256 identifiers were
`03aec7ee80e2c1156513eaacb0009fd884995156d73d4e2cb11d726340bf36ae`
before and
`4e07936bf0a7c6617f3ede2577ec0fdd4a18b231ce3a79896e086502d0972ec9`
after. Both binaries include the same fix for a race found during the
eviction benchmark. When a local read fails after the initial snapshot,
the reader rechecks publication before reporting a missing segment.
Benchstat marks unresolved differences with a tilde.

### Catalog results

```text
           │  oldfix.txt   │            packedfix.txt            │
           │    sec/op     │    sec/op     vs base               │
restart_ns    41.57m ±  3%   40.14m ±  1%   -3.44% (p=0.002 n=6)
miss_ns      4219.3µ ± 11%   297.2µ ± 13%  -92.96% (p=0.002 n=6)
geomean       13.24m         3.454m        -73.92%

             │ oldfix.txt  │           packedfix.txt            │
             │   KiB/op    │   KiB/op     vs base               │
resident_kib   47.82k ± 0%   35.66k ± 0%  -25.43% (p=0.002 n=6)
scanned_kib    64.88k ± 0%   36.19k ± 0%  -44.22% (p=0.002 n=6)
geomean        55.70k        35.93k       -35.51%
```

## Mixed ingestion

```sh
just bench-history --batches 64 --repeats 8 --probe
```

The [mixed workload](history.md) sends 1,572,864 items while the reader
cycles through three counts and an absent log trace ID. Probe mode sets
the local log window to zero so published log segments can leave disk
during ingestion. The reader checks each response for completeness.
After publication a replacement instance recovers from the object fixture.
The driver samples its RSS before issuing the verification queries.
Peak RSS measures the writer, a separate process.

With this smaller catalog, replacement server RSS fell 2.71%. The samples
did not resolve a difference in ingestion throughput, batch p95, recovery
time or writer peak memory. The writer peak median rose from 63,460 to
68,290 KiB (p = 0.093). The focused catalog test above isolates the cost
that grows with retained history.

```text
            │ oldfix.txt  │           packedfix.txt           │
            │   items/s   │   items/s    vs base              │
items_s       684.0k ± 2%   685.9k ± 2%       ~ (p=0.699 n=6)
published_s   656.6k ± 2%   658.4k ± 2%       ~ (p=0.485 n=6)
geomean       670.2k        672.0k       +0.27%

               │  oldfix.txt  │           packedfix.txt            │
               │   count/op   │  count/op   vs base                │
scans            86.00 ± 2%     86.00 ± 1%       ~ (p=0.803 n=6)
objects          283.0 ± 0%     283.0 ± 0%       ~ (p=1.000 n=6) ¹
trace_gets       8.000 ± 0%     8.000 ± 0%       ~ (p=1.000 n=6) ¹
correlate_gets   8.000 ± 0%     8.000 ± 0%       ~ (p=1.000 n=6) ¹
miss_gets        0.000 ±  ?     0.000 ± 0%       ~ (p=1.000 n=6)
errors_gets      24.00 ± 0%     24.00 ± 0%       ~ (p=1.000 n=6) ¹
duration_gets    24.00 ± 0%     24.00 ± 0%       ~ (p=1.000 n=6) ¹
severity_gets    64.00 ± 0%     64.00 ± 0%       ~ (p=1.000 n=6) ¹
geomean                     ²               +0.00%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean

             │  oldfix.txt   │            packedfix.txt            │
             │    sec/op     │    sec/op     vs base               │
p95_ns         8.052m ±   4%   8.057m ±  2%        ~ (p=0.937 n=6)
restore_ns     455.2m ±   3%   454.8m ±  2%        ~ (p=0.699 n=6)
trace_ns       2.186m ±   8%   2.225m ±  4%        ~ (p=0.699 n=6)
correlate_ns   16.94m ±   4%   16.82m ±  2%        ~ (p=0.485 n=6)
miss_ns        264.9µ ± 103%   219.1µ ± 12%  -17.26% (p=0.004 n=6)
errors_ns      2.798m ±  32%   2.923m ±  9%        ~ (p=0.818 n=6)
duration_ns    7.688m ±   7%   7.599m ±  4%        ~ (p=0.485 n=6)
severity_ns    15.88m ±   6%   15.24m ± 13%        ~ (p=0.818 n=6)
geomean        7.694m          7.515m         -2.32%

             │ oldfix.txt  │           packedfix.txt           │
             │   KiB/op    │   KiB/op     vs base              │
peak_kib       63.46k ± 8%   68.29k ± 7%       ~ (p=0.093 n=6)
resident_kib   15.59k ± 1%   15.17k ± 1%  -2.71% (p=0.002 n=6)
geomean        31.46k        32.19k       +2.33%

                │   oldfix.txt   │            packedfix.txt             │
                │      B/op      │     B/op      vs base                │
storage_bytes     30.42Mi ± 0%     30.42Mi ± 0%       ~ (p=0.117 n=6)
trace_bytes       655.4Ki ± 2%     659.5Ki ± 1%       ~ (p=0.781 n=6)
correlate_bytes   2.378Mi ± 0%     2.378Mi ± 0%       ~ (p=1.000 n=6) ¹
miss_bytes          0.000 ±  ?       0.000 ± 0%       ~ (p=1.000 n=6)
errors_bytes        768.0 ± 0%       768.0 ± 0%       ~ (p=1.000 n=6) ¹
duration_bytes    729.0Ki ± 0%     728.6Ki ± 0%       ~ (p=0.286 n=6)
severity_bytes    1.947Mi ± 0%     1.947Mi ± 0%       ~ (p=1.000 n=6) ¹
geomean                        ²                 +0.08%               ²
¹ all samples are equal
² summaries must be >0 to compute geomean
```
