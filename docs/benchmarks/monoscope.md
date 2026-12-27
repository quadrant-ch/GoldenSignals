# Mixed OTLP comparison with self-hosted Monoscope

On one Linux workstation, GoldenSignals acknowledged about 28 times as
many items per second on this short, three-sender test. It used 77% fewer
S3 bytes in the first snapshot. TimeFusion was faster at counting spans
for one trace after restoring from S3. These results describe the tested
deployments and workload. They do not establish sustained capacity, a
general product ranking or equivalent features.

A second run with fresh telemetry stores measured 292,030 versus 10,590
items/s. Median batch p95 was 14.58 versus 307.73 ms. Both runs verified
all 295,680 items in each backend after recovery from object storage.

## What ran

The host had a Ryzen 9 7950X3D, 32 logical CPUs and 64 GiB RAM. GoldenSignals
ran as a native release executable built with Blood 0.0.25. The uncommitted
binary had SHA-256
`cc8c0a2b7bb46ec207ebca460dd8a8059a46001bac8ed18f2a38c4c779f9caa0`.
It used default 100 ms sealing and S3 publication. The
[Monoscope Compose setup](https://github.com/monoscope-tech/monoscope/blob/6675eb5d5e840647e15b84e46bbae6cb7cb5b90c/docker-compose.yml)
ran in rootless Podman with the development configuration, a basic-auth
project, normal background jobs and local persistent data for the test.
PostgreSQL statement and duration logging were left off. A local SDK
created the buckets. The two products used separate namespaces on one
local RustFS server.

| Container | Pulled image digest (SHA-256) |
| --- | --- |
| Monoscope | `12282de6230b58e74687acb8a4564a1eb29b9ab03e8080ff3f699a8df25298b2` |
| TimeFusion | `6555788940be089aaad8687197935571693e19a6deb81873fea1e2bfcf8f1438` |
| TimescaleDB HA pg18-all | `7841aadfcc3989dfaaed3c35ac4f50a1b3da91f79ed410976e8f9c4eed9f698f` |
| RustFS 1.0.7 | `d56a18b722567850f35bb11f9767d145809e5a98548d4fd3b20fd77318db8774` |

The Monoscope image labels identified [revision d339b5f](https://github.com/monoscope-tech/monoscope/tree/d339b5fa0e8b24711aa90925cbf71907916f0313).
The test includes Monoscope's API key handling, transformations, additional
indexes, container networking and application services. GoldenSignals ran
without authentication. The result cannot be attributed solely to either
storage engine, language or serialization format.

## Method

Start with 256 records per signal. Each of six paired rounds adds 16
batches of 1,024 records per signal, alternating which backend runs first.
The three concurrent senders each keep one request outstanding on an
established OTLP/gRPC channel. Each pair receives identical uncompressed
Protobuf bytes. Metrics include counters, gauges and histograms with series
turnover. Logs carry unique request IDs. Every synthetic S3 read has four
spans, and one read in 32 has an error event.

Each round times 49,152 records through the last gRPC acknowledgement.
The batch p95 covers 48 requests pooled across all three signals. Neither
timer includes waiting for S3 publication. Queries verify counts at every
step, ending at 98,560 records per signal. The driver waits for
GoldenSignals publication before querying. TimeFusion serves queries
over buffered and published data. The driver uses the GoldenSignals
HTTP API and a persistent PGWire connection directly to TimeFusion,
scoped to the test project. It times one warm-up and five measured calls
per query, taking the median of the five. Trace lookup counts the four
matching spans without returning the bodies. All query results matched.

The first run also sampled CPU counters and anonymous memory. Median
server CPU used during the acknowledgement window was 0.077 CPU seconds
for GoldenSignals and 11.24 for the Monoscope stack per round. The
application alone accounted for a median 10.40 CPU seconds, TimeFusion
0.79 and TimescaleDB 0.006. This excludes work after acknowledgement,
the sender and RustFS. The Monoscope figures use container cgroups.
GoldenSignals reports process CPU and Linux anonymous RSS. These are
approximate comparisons with different accounting boundaries.

| Anonymous memory | GoldenSignals | Monoscope app | TimeFusion | TimescaleDB |
| --- | ---: | ---: | ---: | ---: |
| After smoke test, MiB | 5.5 | 388 | 167 | 47 |
| After last export, MiB | 36.6 | 473 | 670 | 47 |

## Storage and recovery

The first run produced the following snapshot after publication and
graceful TimeFusion shutdown. Byte counts sum object lengths in fresh
namespaces. They exclude filesystem allocation and S3 service overhead.

| S3 storage | GoldenSignals | TimeFusion |
| --- | ---: | ---: |
| Segment or Parquet bytes | 5,768,499 | 17,803,571 |
| All object bytes | 5,782,905 | 25,649,843 |
| Objects | 153 | 31 |
| Bytes per item including metadata and auxiliary objects | 19.6 | 86.7 |

GoldenSignals wrote 75 segments, 75 manifests and three head objects.
TimeFusion wrote four Parquet objects, 26 JSON objects and one compressed
auxiliary object. Even counting only segments and Parquet, GoldenSignals
used 68% fewer bytes. Different flush timing and later maintenance can
change those totals. A higher object count may increase request costs.

In the repeat, GoldenSignals used 5,783,228 bytes in 153 objects and
TimeFusion used 34,004,255 bytes in 29 objects. Parquet alone accounted
for 18,675,687 bytes. The auxiliary bytes varied enough that a long-run
storage forecast would need more than these two snapshots.

Before shutdown, allocated local data was about 6 MiB for GoldenSignals
and 482 MiB for TimeFusion, including 462 MiB of WAL. Only 140,288 rows
had flushed in TimeFusion at that observation. The local numbers describe
a transient backlog and caches, not retained bytes per record.

Both engines then started with empty local directories against the same
published history. All counts matched again. In six alternating warm
query rounds on these restored readers, the median trace count took
5.80 ms in GoldenSignals and 4.18 ms in TimeFusion. The repeat measured
5.88 versus 5.19 ms. GoldenSignals read 25 entire trace segments per
full-history lookup in the first run. The [follow-up benchmark](history.md) measures
requests per query after adding trace filters and selective S3 reads.
The comparison below preserves the original measurements.

## Reproduce the workload

Use an empty, disposable Monoscope project and GoldenSignals instance.
Configure S3 on both, keep the listeners on loopback and give the two
gRPC endpoints different ports. Install the development requirements and
the optional `psycopg[binary]` package (tested with 3.3.11). Supply the
project ingestion key through `MONOSCOPE_INGEST_KEY` and the TimeFusion
connection settings through `PGUSER`, `PGPASSWORD` and `PGDATABASE`.

```sh
.venv/bin/python -m benchmarks.monoscope --project "$PROJECT_ID" \
  --gs-grpc 4317 --gs-http 4318 --mono-grpc 14317 --tf-port 12345
```

Use `--query-only` on the completed corpus to rerun the six query pairs.
The [driver](../../benchmarks/monoscope.py) prints JSON lines. Memory,
CPU and bucket snapshots require separate host measurements. Each run
used an exclusive benchmark lock and a timeout. The first run used a
local instrumented driver. The repeat used the published driver with
fresh telemetry storage and the same application project.

## Benchstat output

In the tables, the first column of measurements is Monoscope or TimeFusion
and the second is GoldenSignals. The six rounds share a growing corpus, so query rows span different
history sizes. Treat the statistical output as descriptive. The repeated
queries on restored readers also share caches. A tilde indicates an
unresolved difference. The CPU unit is microseconds per export round.

### First run

```text
     │ monoscope.txt │                 gs.txt                 │
     │    items/s    │    items/s     vs base                 │
rate     10.79k ± 2%   299.87k ± 10%  +2680.07% (p=0.002 n=6)

        │ monoscope.txt  │               gs.txt                │
        │     sec/op     │    sec/op     vs base               │
p95        301.52m ±  3%   14.52m ±  7%  -95.18% (p=0.002 n=6)
metrics   11519.5µ ± 82%   301.5µ ± 30%  -97.38% (p=0.002 n=6)
logs      11433.2µ ± 94%   426.8µ ± 46%  -96.27% (p=0.002 n=6)
spans     13162.2µ ± 71%   314.3µ ± 35%  -97.61% (p=0.002 n=6)
trace      1544.9µ ± 28%   761.4µ ± 57%  -50.71% (p=0.004 n=6)
errors     9414.4µ ± 85%   394.0µ ± 47%  -95.81% (p=0.002 n=6)
name        5.086m ± 79%   1.322m ± 63%  -74.01% (p=0.015 n=6)
geomean     12.13m         812.1µ        -93.31%

    │ monoscope.txt  │               gs.txt                │
    │     usCPU      │    usCPU      vs base               │
cpu   11239.66k ± 4%   76.64k ± 20%  -99.32% (p=0.002 n=6)

     │  monoscope.txt  │                gs.txt                │
     │      B/op       │     B/op       vs base               │
anon   1171.41Mi ± 31%   34.26Mi ± 43%  -97.08% (p=0.002 n=6)
```

### Repeat with fresh telemetry stores

```text
        │   repeat0   │                repeat1                │
        │   items/s   │   items/s     vs base                 │
items_s   10.59k ± 2%   292.03k ± 8%  +2658.62% (p=0.002 n=6)

             │    repeat0     │               repeat1               │
             │     sec/op     │    sec/op     vs base               │
batch_p95_ns    307.73m ±  2%   14.58m ± 18%  -95.26% (p=0.002 n=6)
metrics_ns     14507.9µ ± 77%   313.6µ ± 28%  -97.84% (p=0.002 n=6)
logs_ns        12657.2µ ± 77%   438.3µ ± 41%  -96.54% (p=0.002 n=6)
spans_ns       12627.2µ ± 97%   310.1µ ± 32%  -97.54% (p=0.002 n=6)
trace_ns        1478.0µ ± 30%   788.4µ ± 55%  -46.66% (p=0.004 n=6)
errors_ns       1937.2µ ± 36%   413.6µ ± 43%  -78.65% (p=0.002 n=6)
name_ns          3.138m ± 54%   1.380m ± 63%  -56.01% (p=0.015 n=6)
geomean          9.385m         833.6µ        -91.12%
```

### Restored readers

```text
        │    remote0    │               remote1               │
        │    sec/op     │    sec/op     vs base               │
metrics   11.542m ± 11%   4.586m ± 10%  -60.27% (p=0.002 n=6)
logs      16.916m ±  6%   7.748m ±  8%  -54.20% (p=0.002 n=6)
spans     16.309m ± 12%   4.703m ±  6%  -71.17% (p=0.002 n=6)
trace      4.177m ±  6%   5.799m ±  3%  +38.84% (p=0.002 n=6)
errors    17.043m ±  2%   4.970m ±  3%  -70.84% (p=0.002 n=6)
name       7.520m ±  5%   6.984m ±  4%   -7.12% (p=0.002 n=6)
geomean    10.93m         5.682m        -48.02%
```
