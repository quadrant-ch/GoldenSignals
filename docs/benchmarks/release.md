# GoldenSignals 0.0.1 development measurements

Each pair compares the first working implementation of a milestone with
the same later native build. The optimized build includes changes across
milestones. Final review fixes came afterwards. These are development
snapshots and synthetic loopback workloads, so the numbers cannot predict
a particular deployment's throughput or cloud latency.

Six runs per side alternated order on one Linux x86-64 host with Blood
0.0.25. Each run used a fresh Btrfs directory with copy-on-write disabled.
The tables show benchstat medians. A tilde means the measured difference
was inconclusive. The standalone packaging comparison used the same tar
stream at both compression levels.

## Profiles

Send 16 binary HTTP exports of 512 profiles each, with 2,048 additional
function names per shared dictionary. Measure elapsed time through the
last acknowledgment and through the last seal. Verify 8,192 profiles.
Sharing the dictionary helped acknowledgments. Sealing time was inconclusive.

## Metric rollups

Send 12,288 points split equally across delta and cumulative counters,
explicit histograms with 32 bounds and exponential histograms. Time the
request through the first local rollup file with a one-second step. Then
measure the median of seven p75 queries on the delta exponential histogram,
checking for 2,048 samples and a result of 2. Compact exponential buckets
reduced query time. The difference in rollup time was inconclusive.

## Correlation

Seal 32 exports of 1,024 records for each of logs and traces. Measure
the median of nine combined lookups by trace ID and by trace plus span ID.
Verify four spans and one log for the trace, one span and one log with the
span filter. The span filter benefited from the compact ID projection.

## History

Send 32 requests of 100 gauges sharing a 1 KiB resource string and wait
for publication. The loopback object store adds 2 ms per PUT. Check all
3,200 points. In a separate local run with a 100 ms seal window, measure
the median of nine named counts and verify 32 matches. Grouping publication
markers and skipping unused dictionary data reduced the respective times.

## Packaging

Measure gzip with timestamp suppression at levels 6 and 4. Decompress every
result and compare it byte for byte with the original tar stream. Level 4
reduced packaging time at the cost of a 2.51% larger archive. This setting
does not affect Zstandard compression of stored telemetry or image layers.

## Results

### M7

```text
        │  base.txt   │             final.txt              │
        │   sec/op    │   sec/op     vs base               │
ingest    90.23m ± 5%   80.05m ± 3%  -11.29% (p=0.002 n=6)
sealed    132.6m ± 8%   138.3m ± 5%        ~ (p=0.132 n=6)
geomean   109.4m        105.2m        -3.83%
```

### M8

```text
        │   base.txt    │              final.txt              │
        │    sec/op     │    sec/op     vs base               │
roll       42.05m ± 19%   40.88m ±  5%        ~ (p=0.310 n=6)
rank      1647.3µ ±  6%   234.1µ ± 14%  -85.79% (p=0.002 n=6)
geomean    8.323m         3.094m        -62.83%
```

### M9

```text
        │   base.txt    │             final.txt              │
        │    sec/op     │   sec/op     vs base               │
both       5.762m ± 11%   5.740m ± 3%        ~ (p=1.000 n=6)
span      10.175m ± 13%   5.751m ± 3%  -43.48% (p=0.002 n=6)
geomean    7.657m         5.746m       -24.96%
```

### M10

```text
        │   base.txt    │              final.txt              │
        │    sec/op     │    sec/op     vs base               │
publish    391.7m ±  2%   296.2m ±  2%  -24.38% (p=0.002 n=6)
named     1149.8µ ± 20%   314.7µ ± 14%  -72.63% (p=0.002 n=6)
geomean    21.22m         9.655m        -54.51%
```

### M11

```text
     │    6.txt    │               4.txt                │
     │   sec/op    │   sec/op     vs base               │
gzip   772.4m ± 2%   333.7m ± 1%  -56.79% (p=0.002 n=6)

     │    6.txt     │                4.txt                │
     │     B/op     │     B/op       vs base              │
gzip   9.894Mi ± 0%   10.142Mi ± 0%  +2.51% (p=0.002 n=6)
```

## Build identifiers

SHA-256 of the measured executables, in order from M7 through M10 and
then the shared optimized build. The pre-release binaries are not distributed.

```text
0a35dcab461b8d4d9eaf906a91460c48b56b335eef50ce19406efd2dff2ca5eb
235e5d887c5e026ed51eed52ea5bf04e0ccde5464589db3b7edf88d4947ebfe9
7c77cd44fe08e1ae08656703fe8f24bd2f8142c043ba3144932be12ec9ec8124
6467e5c53baf7ec4af23b154a5d1abc8fa30ccb08c0c106c886ee04782e039aa
8cca88f3cf5fa52cd6ecfd40524c77af8f45fee0f8e42a6c7ddb7bae6bbe44f9
```

## Retention and recovery

A separate two-minute authenticated run with a 30-second local retention
window accepted all 3,932,160 points at the target of 32,768 points/s while
performing 119 scans. After expiry, 236 segments remained. Restart took
6.09 ms and the count returned 964,608 retained points. The drained process
used 31,828 KiB RSS. This is one fixed-rate sample. It does not establish
a throughput ceiling or long-term memory behavior.

Repeat the workload with `just bench-soak --auth --seconds 120 --retention 30`.
