# M2 binary HTTP performance check

The [query workloads](queries.md) tested the original M1 binary path
with the gRPC listener disabled. Each build ran six times per workload
in fresh directories, alternating M1/M2 and M2/M1. The benchmark sent
32 prebuilt binary Protobuf requests of 1,024 points each. After sealing,
each query ran once to warm up and five more times for its median.
Responses matched. This comparison covers ordinary samples without
annotations. It does not measure JSON or gRPC throughput.

The working tree had no commits. Native release binary SHA-256 values follow.

- M1 `b12facf733a258330a8b8d17b50a816274ff94bbb76a44eee8e0efdb28769141`
- M2 `6ee4d0f1b58a23b0e6dcf550f623a42f96236fd4865e375141c1db97bb55d223`

The runs did not resolve a change in median acknowledgement latency.
Logical disk bytes matched for both workloads. Stable-series peak server
RSS rose 4.17% from 19.75 to 20.57 MiB (p = 0.002). The initial stable
named count was 10.64% slower (p = 0.041). An isolated repeat with ten
alternating pairs and 30 timed requests per run did not resolve that
difference (p = 0.631). A tilde in the benchstat output indicates
an unresolved difference. See the [measurement definitions](queries.md#measurements).

```text
                   │                  M1    │                        M2           │
                   │         sec/op         │    sec/op     vs base               │
TURNOVER/ack                   2.831m ±  5%   2.883m ±  4%        ~ (p=0.394 n=6)
TURNOVER/total                 347.3m ±  3%   348.0m ±  1%        ~ (p=0.485 n=6)
TURNOVER/cpu                   71.80m ±  4%   72.45m ±  5%        ~ (p=0.937 n=6)
TURNOVER/count                 238.4µ ± 12%   242.6µ ± 13%        ~ (p=0.589 n=6)
TURNOVER/named                 858.6µ ±  9%   864.2µ ± 12%        ~ (p=0.394 n=6)
TURNOVER/metrics               946.1µ ± 12%   954.6µ ± 10%        ~ (p=0.937 n=6)
TURNOVER/sum                   5.292m ±  4%   5.373m ±  4%        ~ (p=0.699 n=6)
TURNOVER/rate                  12.13m ±  4%   12.29m ±  2%        ~ (p=0.310 n=6)
TURNOVER/p99                   3.629m ±  4%   3.655m ±  3%        ~ (p=0.589 n=6)
TURNOVER/selective             6.826m ±  3%   6.804m ±  1%        ~ (p=1.000 n=6)
TURNOVER/buckets               7.103m ±  4%   7.029m ± 11%        ~ (p=0.240 n=6)
STABLE/ack                     2.273m ±  8%   2.326m ±  7%        ~ (p=0.699 n=6)
STABLE/total                   327.5m ±  4%   329.2m ±  1%        ~ (p=0.818 n=6)
STABLE/cpu                     47.91m ±  4%   47.89m ±  3%        ~ (p=0.699 n=6)
STABLE/count                   201.8µ ± 18%   213.8µ ± 15%        ~ (p=0.180 n=6)
STABLE/named                   839.1µ ± 15%   928.3µ ± 12%  +10.64% (p=0.041 n=6)
STABLE/metrics                 832.6µ ±  6%   853.7µ ±  7%        ~ (p=0.485 n=6)
STABLE/sum                     1.050m ±  5%   1.105m ±  6%        ~ (p=0.132 n=6)
STABLE/rate                    1.293m ± 12%   1.289m ±  7%        ~ (p=0.937 n=6)
STABLE/p99                     1.520m ± 18%   1.541m ±  8%        ~ (p=0.937 n=6)
STABLE/selective               984.6µ ±  5%   990.1µ ±  4%        ~ (p=0.937 n=6)
STABLE/buckets                 1.071m ±  3%   1.110m ± 11%        ~ (p=0.180 n=6)
geomean                        3.596m         3.662m         +1.83%

              │                  M1    │                         M2            │
              │          B/op          │     B/op       vs base                │
TURNOVER/disk            207.0Ki ±  0%   207.0Ki ±  0%       ~ (p=1.000 n=6) ¹
TURNOVER/peak            36.90Mi ± 23%   38.32Mi ± 12%       ~ (p=0.485 n=6)
STABLE/disk              44.26Ki ±  0%   44.26Ki ±  0%       ~ (p=1.000 n=6) ¹
STABLE/peak              19.75Mi ±  1%   20.57Mi ±  1%  +4.17% (p=0.002 n=6)
geomean                  1.588Mi         1.620Mi        +1.99%
¹ all samples are equal

            │                  M1    │                     M2        │
            │         sec/op         │   sec/op     vs base          │
StableNamed              766.6µ ± 6%   775.7µ ± 8%  ~ (p=0.631 n=10)
```
