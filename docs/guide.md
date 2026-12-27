# GoldenSignals guide

## Build and try it

Use Linux, [Blood](https://github.com/anomalyco/blood) 0.0.25, Python 3.12 or
newer, just and Nix with a nixpkgs channel. The default build uses Blood, a C compiler
and libcurl. It runs without C++, Arrow or Parquet. The first build downloads
the pinned OpenTelemetry schema archive, verifies its checksum and generates
Blood message types with `proto.gen`. Python runs the examples and tests.

Run `just` to list the recipes. They enter the Nix build environment and
set up `.venv` as needed.

```sh
blood pkg fetch
(cd tools/schema && blood pkg fetch)
just build
just serve "$(mktemp -d)"
```

In another terminal, send 1,024 synthetic metric points and read them back.

```sh
just send
just query http://127.0.0.1:4318 --limit 0
build/gs-native metrics storage.requests --rate --group-by operation
build/gs-native metrics storage.duration --p99 --group-by bucket
curl -fsS http://127.0.0.1:4318/status
```

Use a dedicated directory for each run. On restart, pass the same directory and S3 settings.
Port 0 selects an available port. The server prints its URL at startup.

## Send OpenTelemetry metrics

The HTTP listener accepts binary Protobuf (`application/x-protobuf`) and
OTLP JSON (`application/json`) at `POST /v1/metrics`. Both support gzip.
To enable the optional plaintext gRPC listener alongside HTTP, start with

```sh
GS_GRPC_PORT=4317 just serve "$(mktemp -d)" 4318
```

Use the gRPC target `127.0.0.1:4317` with TLS disabled. The prototype
serves eight simultaneous gRPC connections. For more producers, use HTTP
or send through an OpenTelemetry Collector. Both listeners bind to loopback.
The server accepts gauges, sums, explicit and exponential histograms and
summaries. See [metric examples](../examples/README.md) for query support.

## Send OpenTelemetry logs

Use `POST /v1/logs` or the gRPC LogsService on the same listeners. Both
support gzip. See [log examples](../examples/logs.md) for record fields,
search filters and CLI streaming.

## Send OpenTelemetry profiles

See [profiles and correlation](../examples/profiles.md) for transport,
decoding and trace-ID examples. Check `GET /status/profiles` for progress.
Each status endpoint reports `index_bytes` and `cache_bytes`. These budgets
exclude fixed catalog entries, query buffers and worker memory.

## Send OpenTelemetry traces

Use `POST /v1/traces` or gRPC TraceService on the same listeners. See
[trace examples](../examples/traces.md) to send spans from two services,
follow parent IDs and find related logs. Query trace storage at
`GET /status/traces`.

## Settings

| Environment variable | Default | Meaning |
| --- | --- | --- |
| GS_CONFIG | unset | JSON settings file. Environment variables override file values |
| GS_INGEST_TOKEN_FILE | unset | Bearer token file for HTTP and gRPC exports |
| GS_QUERY_TOKEN_FILE | unset | Separate token file for queries, status and metrics |
| GS_GRPC_PORT | 0 | Optional loopback gRPC port, disabled at zero |
| GS_SEAL_MS | 100 | Target age in milliseconds before sealing a WAL (0 to 60,000) |
| GS_LOCAL_SECONDS | 86400 | Seconds to keep a sealed segment locally |
| GS_S3_SECONDS | 0 | Expire the published prefix after this many seconds from sealing. Zero keeps it indefinitely |
| GS_LOGS_LOCAL_SECONDS | GS_LOCAL_SECONDS | Local retention override for logs |
| GS_LOGS_S3_SECONDS | GS_S3_SECONDS | S3 retention override for logs. Zero keeps logs indefinitely |
| GS_TRACES_LOCAL_SECONDS | GS_LOCAL_SECONDS | Local retention override for spans |
| GS_TRACES_S3_SECONDS | GS_S3_SECONDS | S3 retention override for spans. Zero keeps them indefinitely |
| GS_LOCAL_STEP_SECONDS | 0 | Local metric summary interval. Zero disables downsampling |
| GS_LOCAL_RAW_SECONDS | 0 | Minimum age before local downsampling |
| GS_S3_STEP_SECONDS | 0 | Independent S3 metric summary interval. Zero disables downsampling |
| GS_S3_RAW_SECONDS | 0 | Minimum age before S3 downsampling |
| GS_COMPACT_SEGMENTS | 1 | Local-only metric merge group size from 1 to 16. One keeps segment boundaries |
| GS_PROFILES_LOCAL_SECONDS | GS_LOCAL_SECONDS | Local profile retention |
| GS_PROFILES_S3_SECONDS | GS_S3_SECONDS | S3 profile retention |
| GS_INDEX_BYTES | 33554432 | Packed filter budget per log or trace store. Zero reads filters from disk |
| GS_CACHE_BYTES | 8388608 | Parsed request budget per signal. Zero replays the WAL at seal time |
| GS_MAX_BYTES | 1073741824 | Shared admission budget for logical WAL, segment and manifest bytes |
| GS_S3_URL | unset | Bucket and dedicated prefix such as `https://s3.example.com/metrics/run1`, without a trailing slash |
| AWS_REGION | us-east-1 | Region for S3 request signing |
| AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY | unset | Supply through the environment for S3 mode |

Without an S3 URL, expired local segments are deleted. With S3, use an existing
bucket and give each deployment exclusive access to its prefix. Never run two
writers or restore an old copy of a data directory over a newer prefix. To
recover published history, stop the original process and use an empty directory
with the same S3 settings. The S3 path has passed tests against Moto and
a single-node Garage server on loopback. Remote cloud behavior remains
unverified.

The byte budget controls admission. File allocation, temporary output and
segment expansion can take additional disk space. Leave free space for sealing.
S3 expiry and S3 downsampling require permission to delete objects. Both are
disabled by default. Enabling a step without a raw window makes sealed data
eligible immediately. Replacing raw samples is irreversible.

For example, to keep seven days of raw gauges and then five-minute summaries
until local expiry at 30 days, run the following command.

```sh
GS_LOCAL_SECONDS=2592000 GS_LOCAL_RAW_SECONDS=604800 GS_LOCAL_STEP_SECONDS=300 \
  just serve "$(mktemp -d)"
```

For sparse exports in a local-only store, add `GS_COMPACT_SEGMENTS=8` to
combine small segments. With no step configured, this preserves every point.
Read the [retention and compaction rules](architecture.md#retention-and-compaction)
before enabling a policy on existing data.

A successful write has synced locally. Sealing and S3 publication are
asynchronous. At `/status`, `accepted` counts nonempty requests and `commits`
counts WAL sync groups since launch. `last` and `published` are segment IDs,
`pending` counts unsealed segments, `pending_bytes` measures their WAL
bytes, and `replayed` counts seal attempts that reread the WAL.

Timing counters are cumulative nanoseconds since launch for successful
writes. Only HTTP requests contribute to `validation_ns` and `queue_ns`.
For HTTP-only runs divide those counters by `accepted` for per-request means. Divide `catalog_wait_ns` and `wal_ns` by `commits` for per-group means.
The WAL timer includes writing, syncing and installing a new file when
needed. It excludes catalog admission and background sealing. See the
[architecture](architecture.md) for bounds and recovery behavior.

This version reads earlier WALs, manifests and segments. New writes use
a versioned series dictionary in both native and Parquet files. Older
binaries cannot read those segments. Keep a separate data directory and
S3 prefix when comparing releases.

## Verify

Use `just bench-logs` to compare log ingestion, disk use and selective scans.
Use `just bench-traces` for [span ingestion and trace search](benchmarks/traces.md).
See the [self-hosted Monoscope comparison](benchmarks/monoscope.md) for a mixed OTLP workload.
Use `just bench-history` to measure [S3 reads and recovery](benchmarks/history.md).
Add `--probe` to exercise [resident trace-ID filters](benchmarks/catalog.md) while logs are evicted.
Use `just bench-mixed` for concurrent high-cardinality metrics and logs.
Use `just bench-isolation` to measure the [impact of concurrent scans](benchmarks/isolation.md).
Use `just bench-sealing` for [WAL replay and sealing throughput](benchmarks/sealing.md).
Use `just bench-storage` for [sealed bytes per item](benchmarks/isolation.md#sealed-storage).
See the [log results](benchmarks/logs.md) and [mixed workload results](benchmarks/mixed.md).

```sh
just check
just bench
just bench-ingest --clients 8
just bench-queries
just bench-intervals
just bench-soak --seconds 210 --rate 32768 --retention 30
```

Run `just bench-operations` to isolate receiver CPU, warm restarts and S3
connection reuse. See the [M4 measurements](benchmarks/operations.md).

Run `just bench-ingest` to compare durable OTLP exports across HTTP Protobuf,
HTTP JSON and gRPC with and without gzip. See the [ingestion measurements](benchmarks/ingest.md)
for the workload, timing boundaries and results.

Use `just bench-latency --directory "$PWD" --seconds 30` to check how often
a slow acknowledgement coincides with a slow WAL commit. Both ingestion
benchmarks create a temporary subdirectory on the selected filesystem.
See [storage latency](benchmarks/latency.md) for the controls and limits.

Run `just bench-retention` to compare gauge summaries with raw samples.
Add `--sparse` to measure lossless merging. See the [measurements](benchmarks/retention-m3.md).

Run `just bench-queries` to measure warm local HTTP queries on 32,768
sealed points. Use `--mode stable` for recurring series, `--mode turnover`
for a fresh series per point or `--mode repeat` for two observations per
series. The default runs all three. Use `--batches` and `--repeats` to vary
the workload and sample count. See the [query benchmark](benchmarks/queries.md).
See the [query guide](../examples/README.md) for filters, windows and streaming.
See the [M2 binary HTTP comparison](benchmarks/metrics-compatibility.md) for ingestion, memory and query measurements.

The [sealing and retention report](benchmarks/retention.md) compares
20, 100 and 250 ms and measures write latency under expiry. Omit
`--retention` to keep all samples or use `--seal-ms` to override the server
default for a run.

Run `just bench-stress --directory "$PWD" --seconds 60 --rate 16` to exercise
concurrent queries, local and remote compaction, expiry and a simulated S3
outage. The [mixed workload report](benchmarks/stress.md) explains
the checks against both local and S3-only recovery.

The [sustained ingestion and S3 checks](benchmarks/soak.md) cover
memory sampling, restart verification and a disk-backed S3 endpoint.

## Compare with Parquet

Run `just comparison` to build `build/gs` with the Apache Arrow C++20 adapter.
It accepts both `native` and `parquet` as the writer argument. Use this executable
for any store containing Parquet segments. The native executable refuses to
open a catalog containing Parquet data.

```sh
just test-comparison
just bench-comparison
```

The replay recipes accept flags such as `--rounds 1 --batches 4`.
See the [release measurements](benchmarks/release.md), [batching results](benchmarks/batching.md) and the
[benchmark guide](benchmarks/paths.md) for `just bench-paths`,
`just bench-pressure`, `just bench-outage` and `just bench-stages`.

See the [architecture](architecture.md), [query examples](../examples/README.md),
[Blood migration results](benchmarks/blood.md) and [contribution guide](../CONTRIBUTING.md).
