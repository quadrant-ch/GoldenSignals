# High-cardinality queries

On 32,768 points from 16,384 series, the median grouped counter rate took
10.74 ms with the new dictionary and 45.94 ms with the original dictionary.
Peak server RSS for that workload went from 45.85 to 27.02 MiB. Both
changes had p = 0.002. The test could not resolve a difference in median
write acknowledgement time.

## Reproduce the workloads

Run `just bench-queries --batches 32 --repeats 5` on Linux with local
storage. Each workload sends 32 prebuilt synthetic requests of 1,024 points
over loopback HTTP. The server uses a 250 ms seal interval for this
comparison. Reads begin after the last WAL seals. This measures warm reads
without competing writes. S3 transfer time and recovery are outside the test.

- **Stable** reuses the same bucket and operation labels.
- **Turnover** creates a new series per point. A cumulative rate query
  creates state but returns null because each series has only one sample.
- **Repeat** revisits every series in the second half of the run. Each
  counter advances by one per second. The expected combined rate is 10,240.

Each binary ran six times per workload in fresh directories, alternating
base/head and head/base. Each run measured the median of five requests per
query after one warm-up. All query responses matched across binaries. The
comparison included a count filtered to `bucket-0` (selective). The buckets
case groups by bucket with a ten-row output limit. The sum, rate and p99
queries group by operation. The p99 timings measure how long it takes to
compute a percentile.

The working tree had no commits. SHA-256 identifies the native release
binaries used for the comparison.

- Base M1 `0801df13896f61e692ca613194a58159298498817930bc3b7fc7a0b722b3e592`
- Optimized M1 `b12facf733a258330a8b8d17b50a816274ff94bbb76a44eee8e0efdb28769141`

## Measurements

The benchstat output uses median request times. Ack measures durable
acknowledgement, total covers ingestion through the final seal, and CPU
covers server CPU time through sealing. Disk counts logical segment and
manifest bytes. Peak covers the server process through the last query.
A tilde means the samples did not resolve a difference. Stable
acknowledgements varied widely, so an isolated repeat used eight more
alternating runs per build.

```text
                   │               Base     │                    Optimized         │
                   │         sec/op         │    sec/op      vs base               │
TURNOVER/ack                   2.970m ±  6%   2.801m ±   7%        ~ (p=0.093 n=6)
TURNOVER/total                 352.3m ±  3%   347.7m ±   1%   -1.29% (p=0.015 n=6)
TURNOVER/cpu                   74.93m ±  4%   72.53m ±  12%        ~ (p=0.394 n=6)
TURNOVER/count                 228.9µ ±  9%   228.3µ ±  12%        ~ (p=0.699 n=6)
TURNOVER/named               22102.4µ ±  2%   833.4µ ±  13%  -96.23% (p=0.002 n=6)
TURNOVER/metrics             30800.4µ ±  1%   923.1µ ±  22%  -97.00% (p=0.002 n=6)
TURNOVER/sum                  29.177m ±  1%   5.306m ±   5%  -81.81% (p=0.002 n=6)
TURNOVER/rate                  48.34m ±  2%   11.94m ±   3%  -75.30% (p=0.002 n=6)
TURNOVER/p99                  24.464m ±  2%   3.616m ±   5%  -85.22% (p=0.002 n=6)
TURNOVER/selective            27.327m ±  1%   6.716m ±   4%  -75.42% (p=0.002 n=6)
TURNOVER/buckets              29.513m ±  3%   6.442m ±  10%  -78.17% (p=0.002 n=6)
REPEAT/ack                     2.913m ±  2%   2.811m ±  11%        ~ (p=0.394 n=6)
REPEAT/total                   349.0m ±  3%   345.9m ±   1%   -0.91% (p=0.004 n=6)
REPEAT/cpu                     73.62m ±  1%   71.09m ±   7%   -3.43% (p=0.009 n=6)
REPEAT/count                   230.2µ ± 40%   224.1µ ±   7%        ~ (p=0.589 n=6)
REPEAT/named                 21975.4µ ±  2%   824.8µ ±  16%  -96.25% (p=0.002 n=6)
REPEAT/metrics               30716.6µ ±  1%   911.0µ ±  14%  -97.03% (p=0.002 n=6)
REPEAT/sum                    29.005m ±  1%   5.323m ±   3%  -81.65% (p=0.002 n=6)
REPEAT/rate                    45.94m ±  1%   10.74m ±   2%  -76.61% (p=0.002 n=6)
REPEAT/p99                    24.440m ±  1%   3.582m ±   5%  -85.34% (p=0.002 n=6)
REPEAT/selective              27.244m ±  1%   6.721m ±   1%  -75.33% (p=0.002 n=6)
REPEAT/buckets                29.140m ±  1%   6.371m ±   5%  -78.14% (p=0.002 n=6)
STABLE/ack                     2.282m ± 59%   2.169m ± 889%        ~ (p=0.310 n=6)
STABLE/total                   328.6m ± 29%   327.7m ± 167%        ~ (p=0.818 n=6)
STABLE/cpu                     47.60m ±  6%   47.46m ±   8%        ~ (p=0.818 n=6)
STABLE/count                   199.7µ ±  5%   200.6µ ±  13%        ~ (p=0.485 n=6)
STABLE/named                  1605.6µ ± 13%   812.9µ ±   4%  -49.37% (p=0.002 n=6)
STABLE/metrics                1819.9µ ± 13%   878.2µ ±  13%  -51.74% (p=0.002 n=6)
STABLE/sum                     1.878m ±  7%   1.094m ±   9%  -41.75% (p=0.002 n=6)
STABLE/rate                    1.967m ± 12%   1.252m ±  15%  -36.37% (p=0.002 n=6)
STABLE/p99                     2.145m ±  8%   1.580m ±   9%  -26.31% (p=0.002 n=6)
STABLE/selective              1620.0µ ±  4%   982.3µ ±   7%  -39.36% (p=0.002 n=6)
STABLE/buckets                 1.743m ±  1%   1.042m ±   6%  -40.24% (p=0.002 n=6)
geomean                        11.24m         4.073m         -63.77%

              │               Base     │                    Optimized         │
              │          B/op          │     B/op       vs base               │
TURNOVER/disk            225.9Ki ±  0%   207.0Ki ±  0%   -8.39% (p=0.002 n=6)
TURNOVER/peak            54.39Mi ± 10%   38.35Mi ± 11%  -29.49% (p=0.002 n=6)
REPEAT/disk              230.2Ki ±  0%   211.6Ki ±  0%   -8.10% (p=0.002 n=6)
REPEAT/peak              45.85Mi ± 11%   27.02Mi ± 15%  -41.08% (p=0.002 n=6)
STABLE/disk              44.85Ki ±  0%   44.26Ki ±  0%   -1.32% (p=0.002 n=6)
STABLE/peak              19.90Mi ±  2%   19.80Mi ±  1%        ~ (p=0.197 n=6)
geomean                  2.182Mi         1.826Mi        -16.31%

          │               Base     │                Optimized     │
          │         sec/op         │   sec/op     vs base         │
StableAck              2.268m ± 6%   2.217m ± 5%  ~ (p=0.505 n=8)
```
