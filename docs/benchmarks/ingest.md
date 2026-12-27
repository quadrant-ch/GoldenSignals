# Durable OTLP metrics ingestion

Run `just bench-ingest` for one persistent client per case, or
`just bench-ingest --clients 8` for concurrent exports. Select a path with
`--transport protobuf`, `--transport json` or `--transport grpc`.
Each runs plain and gzip exports. Adjust `--batches` per client and
`--points` per batch to match your workload.

## What changed

The Blood JSON reader now uses generated field tags and a single pass to
write nested Protobuf messages into one buffer. HTTP hands off owned
buffers from decompression or conversion to the WAL queue. All paths
write typed attributes directly into a byte buffer and check the full
attributes and header on a series hash hit. The gRPC listener serves eight
connections, up from two. Each worker can hold up to 8 MiB of pending
messages, so the aggregate pending message limit rose from 16 to 64 MiB.
Storage format, sync policy and group size stayed the same.

## Single client

With six alternating pairs per case, JSON throughput rose 78% plain and
82% with gzip. Server CPU time per point fell by about half in both cases.
Plain HTTP Protobuf gained 10% throughput and gzip gRPC gained 9%.
Plain gRPC used less CPU, but the throughput change was inconclusive.
No path showed a significant change in peak server RSS.

HTTP Protobuf with gzip had severe stalls in the first comparison.
Median throughput fell from 278k to 49k points/s with wide uncertainty.
A separate ten-pair run measured 351k to 392k points/s for that case,
and 357k to 385k for plain HTTP Protobuf. Stalls also occurred on plain
gRPC in the repeat. Follow-up [storage measurements](latency.md) found long
WAL syncs on both NVMe volumes. Recheck long runs on
the deployment filesystem before using these values for capacity planning.

## Eight clients

Medians of six runs per case on the optimized build only. The earlier
gRPC listener could serve just two connections. Each run exported 131,072
points in 128 requests. More requests shared each WAL sync on gRPC.
HTTP connection distribution across workers can vary between runs.

| Path | Points/s | Median ms | p95 ms | CPU ns/point | Peak KiB | Commits |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| HTTP Protobuf | 619,118 | 9.54 | 19.91 | 1840 | 30130 | 96 |
| HTTP Protobuf gzip | 593,191 | 9.47 | 23.88 | 1826 | 29438 | 96 |
| HTTP JSON | 535,911 | 10.49 | 22.08 | 2135 | 31706 | 103.5 |
| HTTP JSON gzip | 509,637 | 10.10 | 24.47 | 2192 | 31894 | 96 |
| gRPC | 1,219,315 | 6.46 | 8.23 | 2156 | 35858 | 33 |
| gRPC gzip | 1,199,668 | 6.58 | 8.25 | 2004 | 36224 | 33 |

## Method

AMD Ryzen 9 7950X3D, Linux, Btrfs, local native storage, loopback,
fresh server and directory per run. Each client warms its connection with
an empty export, then sends 16 synchronous batches of 1,024 synthetic
points with changing series, counters, gauges and histograms. Clients
start together. Timing ends at the last durable acknowledgement.
HTTP payloads are pre-encoded and precompressed. The gRPC client compresses
during the call. Server CPU and peak RSS include draining the seal queue.
Each run checks the accepted batch count and queries all sealed points
for completeness and count. With only 16 calls the single-client p95
is the slowest call. These short trials exclude remote storage and queries
under load.

The working tree had no commit baseline. Native release binary SHA-256 values
identify the builds.

- M2 `6ee4d0f1b58a23b0e6dcf550f623a42f96236fd4865e375141c1db97bb55d223`
- Optimized `4ddd4e622e2b277519ae531b2219034b4e480e5ffb6d61c293d2eb45a919c168`

## Benchstat

Each sample represents one run. The order of builds alternated between
pairs. Time fields are displayed in seconds with SI prefixes and RSS in
bytes. A tilde marks an unresolved difference. Ignore the aggregate
geomeans across different measurements.

~~~
                               │           M2           │              Optimized             │
                               │          sec/op          │    sec/op      vs base               │
protobuf/cpu_ns_per_point                  2.118µ ±    8%    1.971µ ±  8%   -6.96% (p=0.002 n=6)
protobuf/median_ms                         2.749m ±  196%    2.476m ± 15%   -9.91% (p=0.041 n=6)
protobuf/p95_ms                            4.191m ± 1275%    3.903m ±  8%        ~ (p=0.065 n=6)
protobuf-gzip/cpu_ns_per_point             2.169µ ±    3%    1.957µ ± 12%   -9.75% (p=0.002 n=6)
protobuf-gzip/median_ms                    3.451m ±  451%   21.264m ± 88%        ~ (p=0.589 n=6)
protobuf-gzip/p95_ms                       6.249m ±  846%   48.981m ± 90%        ~ (p=0.394 n=6)
json/cpu_ns_per_point                      4.538µ ±    2%    2.271µ ± 17%  -49.95% (p=0.002 n=6)
json/median_ms                             4.962m ±    3%    2.772m ± 10%  -44.13% (p=0.002 n=6)
json/p95_ms                                6.680m ±   10%    4.360m ±  8%  -34.73% (p=0.002 n=6)
json-gzip/cpu_ns_per_point                 4.564µ ±    4%    2.204µ ±  7%  -51.71% (p=0.002 n=6)
json-gzip/median_ms                        4.983m ±    5%    2.821m ±  8%  -43.39% (p=0.002 n=6)
json-gzip/p95_ms                           6.874m ±    8%    4.180m ±  7%  -39.20% (p=0.002 n=6)
grpc/cpu_ns_per_point                      2.396µ ±    6%    2.170µ ± 19%   -9.41% (p=0.009 n=6)
grpc/median_ms                             2.838m ±    6%    2.732m ± 11%        ~ (p=0.180 n=6)
grpc/p95_ms                                4.258m ±   13%    4.139m ± 15%        ~ (p=0.818 n=6)
grpc-gzip/cpu_ns_per_point                 2.166µ ±    5%    1.883µ ±  6%  -13.07% (p=0.002 n=6)
grpc-gzip/median_ms                        3.259m ±    3%    2.936m ±  9%   -9.91% (p=0.004 n=6)
grpc-gzip/p95_ms                           4.447m ±    6%    4.482m ±  7%        ~ (p=0.699 n=6)
geomean                                    377.6µ            369.9µ         -2.03%

                                │           M2           │              Optimized             │
                                │         points/s         │   points/s     vs base               │
protobuf/points_per_second                    353.0k ± 83%   388.2k ±   6%   +9.97% (p=0.002 n=6)
protobuf-gzip/points_per_second              277.91k ± 83%   48.69k ± 588%        ~ (p=0.394 n=6)
json/points_per_second                        194.5k ±  2%   345.7k ±   7%  +77.78% (p=0.002 n=6)
json-gzip/points_per_second                   193.1k ±  2%   351.8k ±   3%  +82.19% (p=0.002 n=6)
grpc/points_per_second                        337.1k ±  3%   363.1k ±   8%        ~ (p=0.065 n=6)
grpc-gzip/points_per_second                   299.7k ±  3%   325.4k ±   3%   +8.58% (p=0.002 n=6)
geomean                                       268.2k         254.5k          -5.11%

                       │           M2           │             Optimized            │
                       │           B/op           │     B/op      vs base              │
protobuf/peak_kib                    17.47Mi ± 7%   18.00Mi ± 6%       ~ (p=0.394 n=6)
protobuf-gzip/peak_kib               17.76Mi ± 1%   17.55Mi ± 4%       ~ (p=0.093 n=6)
json/peak_kib                        18.25Mi ± 3%   18.03Mi ± 4%       ~ (p=0.554 n=6)
json-gzip/peak_kib                   18.09Mi ± 3%   18.33Mi ± 4%       ~ (p=0.818 n=6)
grpc/peak_kib                        17.69Mi ± 4%   17.76Mi ± 4%       ~ (p=1.000 n=6)
grpc-gzip/peak_kib                   17.99Mi ± 1%   17.86Mi ± 2%       ~ (p=0.485 n=6)
geomean                              17.87Mi        17.92Mi       +0.26%
~~~

~~~
                               │           M2           │               Optimized              │
                               │          sec/op          │     sec/op      vs base                │
protobuf-gzip/cpu_ns_per_point             2.197µ ±    6%   1.871µ ±    4%  -14.82% (p=0.000 n=10)
protobuf-gzip/median_ms                    2.816m ±    7%   2.354m ±   19%  -16.38% (p=0.002 n=10)
protobuf-gzip/p95_ms                       4.268m ±    8%   3.813m ±    9%  -10.66% (p=0.009 n=10)
protobuf/cpu_ns_per_point                  2.126µ ±    3%   1.977µ ±    6%   -7.03% (p=0.000 n=10)
protobuf/median_ms                         2.782m ±    4%   2.494m ±   12%  -10.35% (p=0.011 n=10)
protobuf/p95_ms                            4.114m ±    5%   3.808m ±   10%   -7.43% (p=0.035 n=10)
grpc/cpu_ns_per_point                      2.333µ ±    8%   2.148µ ±    5%   -7.93% (p=0.005 n=10)
grpc/median_ms                             2.957m ±  512%   2.831m ± 1226%        ~ (p=0.579 n=10)
grpc/p95_ms                                4.223m ± 1202%   4.419m ± 1667%        ~ (p=0.971 n=10)
geomean                                    298.3µ           273.2µ           -8.42%

                                │           M2           │              Optimized             │
                                │         points/s         │   points/s    vs base                │
protobuf-gzip/points_per_second               351.4k ±  6%   391.9k ±  6%  +11.51% (p=0.000 n=10)
protobuf/points_per_second                    356.5k ±  1%   384.6k ±  5%   +7.89% (p=0.000 n=10)
grpc/points_per_second                        325.5k ± 86%   355.2k ± 92%        ~ (p=0.481 n=10)
geomean                                       344.2k         376.9k         +9.50%

                       │           M2           │             Optimized             │
                       │           B/op           │     B/op      vs base               │
protobuf-gzip/peak_kib               17.88Mi ± 4%   17.83Mi ± 2%       ~ (p=0.912 n=10)
protobuf/peak_kib                    17.86Mi ± 3%   18.08Mi ± 1%       ~ (p=0.143 n=10)
grpc/peak_kib                        17.85Mi ± 3%   17.80Mi ± 3%       ~ (p=0.755 n=10)
geomean                              17.86Mi        17.91Mi       +0.25%
~~~
