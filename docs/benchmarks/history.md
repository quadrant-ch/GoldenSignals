# Remote history and mixed ingestion

The first comparison replayed 1,572,864 items in each fresh store. The
optimized reader counted matches for one trace in 1.19 ms, down from
13.55 ms. Median object count dropped from 671 to 283. The cost was
38% more peak server memory and 2.67% more object bytes. The sample
did not resolve a change in acknowledgement throughput, publication
throughput or batch p95.

## Reproduce

```sh
just bench-history --batches 128 --repeats 4
just bench-history --batches 64 --delay-ms 3
```

The [driver](../../benchmarks/history.py) generates a synthetic corpus
before timing, then replays the same batches on each pass. Identifiers
and timestamps repeat across passes. Each of three HTTP senders keeps
one request outstanding and sends 1,024 items per binary OTLP export.
Metrics have high series turnover, logs contain unique request IDs per
pass and four spans share a trace ID. A background reader cycles through
the three full counts, waiting 20 ms between reads. It checks completeness
and monotonicity while data moves from the WAL to sealed files.

`items_s` ends at the last acknowledgement. `published_s` includes the
wait for all three publication markers. The pooled batch p95 includes
the round trip through the WAL sync. Peak server RSS covers ingestion
through publication. The driver then stops the writer and starts a new
instance on an empty directory. It checks the complete count for each
signal before measuring five calls per query and reporting their median.
Trace and correlation queries count matching spans and logs for one ID
each. With four passes the expected counts are 16 spans and four logs.
The other selective counts cover an absent ID, error status, duration
and log severity.

A loopback HTTP object fixture counts GETs and response payload bytes,
excluding headers. It implements closed byte ranges and stores objects in
memory outside the server. The second case inserts 3 ms before each GET
response, including recovery. Neither fixture case models cloud latency
distributions, persistent object storage or billing. A separate RustFS
exercise checks real S3 requests.

## Decisions and limits

- Consolidate new segments before publication, retaining the 100 ms
  seal window. S3 mode targets 2 MiB of WAL for traces and 1 MiB for
  metrics and logs. An intermediate 2 MiB target across the board used
  about 84,000 KiB peak versus 55,000 KiB with the smaller targets in
  six paired 196,608-item runs. The trade-off was 39 objects versus 25.
- Keep Bloom filters in the existing manifests. Misses can avoid all
  reads but false positives still require an exact check. High-cardinality
  logs cost more index space than spans that share IDs. Resident catalog
  memory grows with retained history.
- Read only the required compressed frames for eligible counts. A trace
  lookup and log correlation still return exact counts. Returning rows
  needs full candidate segments. The status test is particularly
  compressible because the synthetic error pattern is regular.
- Read historical data with its original manifests. No backfill or
  rewriting of previously published objects occurs. A full integrity
  check requires `gs verify`.

## Signed S3 exercise

A separate run used local RustFS 1.0.7 with a fresh bucket and the
optimized native server. Three senders replayed 128 batches per signal
32 times. A concurrent reader alternated full counts and trace-ID
counts with 50 ms between requests. All 12,582,912 items were acknowledged
in 19.52 seconds. The rate was 644,535 items/s through acknowledgement
and 623,395 items/s through publication. Batch p95 was 8.69 ms.
The reader completed 312 scans with p95 of 35.33 ms. Peak server RSS
was 87,476 KiB. The bucket held 2,223 objects totaling 254,912,582 bytes.
A replacement server restored the catalog in 3.83 seconds and verified
4,194,304 items per signal. It also returned the expected counts for
the trace, combined trace and status, errors, duration and severity.
This is a single observation.

A second run used 128 passes and acknowledged 50,331,648 items in
81.81 seconds. It sustained 615,221 items/s through acknowledgement
and 604,058 items/s through publication. Batch p95 was 8.99 ms.
The reader completed 975 scans with p95 of 113.14 ms. Peak server RSS
was 134,844 KiB. The bucket held 8,899 objects totaling 1,019,742,537
bytes. A replacement server restored the catalog in 15.02 seconds.
It verified 16,777,216 items per signal and all selective counts.
Both runs used repeated synthetic identifiers and timestamps on one
machine. They do not estimate long-term performance under continuous
series turnover.

## Paired results

Six alternating pairs ran per case with a host benchmark lock, a timeout
and separate Btrfs directories with copy-on-write disabled. The driver
ran the baseline then the optimized binary, reversing the order every
round. Both used Blood 0.0.25 on a Ryzen 9 7950X3D running Linux x86-64.
The workspace had no commits. Baseline and optimized executable SHA-256
identifiers were
`cc8c0a2b7bb46ec207ebca460dd8a8059a46001bac8ed18f2a38c4c779f9caa0`
and `1279c3bc2bb7a36bd815fa21e379f788f4665750c4b038d2a61d997cd45b852f`.
The paired runs used native segments and preceded a separate fix for
reading multiple pages in the optional Parquet build.
Benchstat marks unresolved differences with a tilde. Zero reads for a
miss prevent calculating the geometric mean in two sections.

### Mixed workload with four passes

```text
            │  base.txt   │              head.txt               │
            │   items/s   │   items/s     vs base               │
items_s       614.9k ± 2%   678.1k ± 31%        ~ (p=0.394 n=6)
published_s   591.4k ± 3%   651.1k ± 30%        ~ (p=0.394 n=6)
geomean       603.0k        664.4k        +10.18%

               │   base.txt   │                head.txt                 │
               │   count/op   │  count/op    vs base                    │
scans             105.00 ± 5%   98.00 ± 33%         ~ (p=0.387 n=6)
objects            671.0 ± 0%   283.0 ±  6%   -57.82% (p=0.002 n=6)
trace_gets       103.000 ± 0%   4.000 ± 25%   -96.12% (p=0.002 n=6)
correlate_gets   128.000 ± 0%   4.000 ±  0%   -96.88% (p=0.002 n=6)
miss_gets          103.0 ± 0%     0.0 ±  0%  -100.00% (p=0.002 n=6)
errors_gets       103.00 ± 0%   24.00 ± 29%   -76.70% (p=0.002 n=6)
duration_gets     103.00 ± 0%   24.00 ± 29%   -76.70% (p=0.002 n=6)
severity_gets     128.00 ± 0%   64.00 ±  3%   -50.00% (p=0.002 n=6)
geomean            137.8                     ?                      ¹ ²
¹ summaries must be >0 to compute geomean
² ratios must be >0 to compute geomean

             │    base.txt    │              head.txt               │
             │     sec/op     │    sec/op     vs base               │
p95_ns           8.919m ±  8%   8.198m ± 64%        ~ (p=0.394 n=6)
restore_ns      1021.4m ±  2%   469.4m ± 30%  -54.04% (p=0.002 n=6)
trace_ns        13.551m ± 14%   1.189m ± 19%  -91.22% (p=0.002 n=6)
correlate_ns    99.692m ±  2%   8.658m ± 10%  -91.32% (p=0.002 n=6)
miss_ns        13499.3µ ± 28%   239.6µ ± 13%  -98.23% (p=0.002 n=6)
errors_ns       10.944m ± 30%   2.874m ± 48%  -73.74% (p=0.002 n=6)
duration_ns     18.250m ±  5%   7.724m ± 10%  -57.68% (p=0.002 n=6)
severity_ns      26.38m ±  2%   15.78m ±  5%  -40.20% (p=0.002 n=6)
geomean          31.10m         6.535m        -78.99%

         │  base.txt   │              head.txt              │
         │   KiB/op    │   KiB/op     vs base               │
peak_kib   45.76k ± 3%   63.20k ± 8%  +38.13% (p=0.002 n=6)

                │    base.txt    │                 head.txt                  │
                │      B/op      │     B/op       vs base                    │
storage_bytes       29.61Mi ± 0%   30.40Mi ±  0%    +2.67% (p=0.002 n=6)
trace_bytes        7522.2Ki ± 0%   295.0Ki ± 42%   -96.08% (p=0.002 n=6)
correlate_bytes    19.010Mi ± 0%   1.189Mi ±  0%   -93.74% (p=0.002 n=6)
miss_bytes          7.346Mi ± 0%   0.000Mi ±  0%  -100.00% (p=0.002 n=6)
errors_bytes      7702682.0 ± 0%     768.0 ± 29%   -99.99% (p=0.002 n=6)
duration_bytes     7522.2Ki ± 0%   726.6Ki ±  2%   -90.34% (p=0.002 n=6)
severity_bytes     19.010Mi ± 0%   1.947Mi ±  0%   -89.76% (p=0.002 n=6)
geomean             11.76Mi                       ?                      ¹ ²
¹ summaries must be >0 to compute geomean
² ratios must be >0 to compute geomean
```

### One pass with 3 ms added per GET

```text
            │   base.txt   │              head.txt               │
            │   items/s    │   items/s     vs base               │
items_s       614.2k ± 18%   669.0k ± 16%   +8.93% (p=0.041 n=6)
published_s   463.8k ± 14%   510.3k ± 12%  +10.02% (p=0.026 n=6)
geomean       533.7k         584.3k         +9.48%

               │   base.txt   │                head.txt                 │
               │   count/op   │  count/op    vs base                    │
scans             13.50 ± 19%   12.00 ± 25%         ~ (p=0.074 n=6)
objects           87.00 ±  0%   39.00 ±  5%   -55.17% (p=0.002 n=6)
trace_gets       13.000 ±  0%   1.000 ±  0%   -92.31% (p=0.002 n=6)
correlate_gets   16.000 ±  0%   1.000 ±  0%   -93.75% (p=0.002 n=6)
miss_gets         13.00 ±  0%    0.00 ±  0%  -100.00% (p=0.002 n=6)
errors_gets      13.000 ±  0%   3.000 ± 33%   -76.92% (p=0.002 n=6)
duration_gets    13.000 ±  0%   3.000 ± 33%   -76.92% (p=0.002 n=6)
severity_gets    16.000 ±  0%   8.000 ±  0%   -50.00% (p=0.002 n=6)
geomean           17.45                      ?                      ¹ ²
¹ summaries must be >0 to compute geomean
² ratios must be >0 to compute geomean

             │    base.txt    │              head.txt               │
             │     sec/op     │    sec/op     vs base               │
p95_ns           9.579m ± 19%   7.811m ± 22%  -18.46% (p=0.009 n=6)
restore_ns       303.9m ± 26%   160.6m ± 21%  -47.16% (p=0.002 n=6)
trace_ns        43.237m ±  1%   3.640m ±  5%  -91.58% (p=0.002 n=6)
correlate_ns    63.758m ±  1%   5.498m ±  2%  -91.38% (p=0.002 n=6)
miss_ns        42687.4µ ±  1%   200.1µ ± 23%  -99.53% (p=0.002 n=6)
errors_ns       42.425m ±  1%   9.944m ± 33%  -76.56% (p=0.002 n=6)
duration_ns      43.55m ±  1%   10.63m ± 31%  -75.60% (p=0.002 n=6)
severity_ns      54.00m ±  1%   27.43m ±  1%  -49.21% (p=0.002 n=6)
geomean          49.17m         7.860m        -84.02%

         │  base.txt   │              head.txt              │
         │   KiB/op    │   KiB/op     vs base               │
peak_kib   40.31k ± 2%   55.34k ± 8%  +37.29% (p=0.002 n=6)

                │    base.txt    │                 head.txt                  │
                │      B/op      │     B/op       vs base                    │
storage_bytes       3.700Mi ± 0%   3.798Mi ±  0%    +2.63% (p=0.002 n=6)
trace_bytes        941.66Ki ± 0%   81.93Ki ± 95%   -91.30% (p=0.002 n=6)
correlate_bytes    2433.7Ki ± 0%   304.4Ki ±  0%   -87.49% (p=0.002 n=6)
miss_bytes          941.7Ki ± 0%     0.0Ki ±  0%  -100.00% (p=0.002 n=6)
errors_bytes      964255.00 ± 0%     96.00 ± 33%   -99.99% (p=0.002 n=6)
duration_bytes     941.66Ki ± 0%   91.24Ki ±  2%   -90.31% (p=0.002 n=6)
severity_bytes     2433.7Ki ± 0%   249.3Ki ±  0%   -89.76% (p=0.002 n=6)
geomean             1.472Mi                       ?                      ¹ ²
¹ summaries must be >0 to compute geomean
² ratios must be >0 to compute geomean
```
