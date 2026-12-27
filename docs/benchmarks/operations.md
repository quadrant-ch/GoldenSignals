# M4 performance and recovery

Run each command separately on an idle Linux host. Use a directory on the
volume you want to measure. All workloads use synthetic data.

```sh
just bench-operations --directory "$PWD" --segments 4096 --calls 3000
just bench-soak --auth --directory "$PWD" --seconds 75 --rate 65536 --retention 15
just bench-stress --directory "$PWD" --seconds 24 --rate 12
just bench-outage --rounds 2
```

## Restart and remote reads

The restart timer starts before process creation and stops when the server
reports its listening address. The fixture creates 4,096 distinct manifests
and hard links to a single immutable 64-point payload. Pages are warm.
After timing, a full count checks that all 262,144 points are visible.

A second store has 256 published manifests and no local payloads. A loopback
HTTP/1.1 server responds to signed GETs with the same segment. The count
includes HTTP query latency, 256 transfers, checksums and result parsing.
The benchmark checks the exact count and GET total. The fixture isolates
connection reuse. It does not simulate cloud RTT, TLS or S3 authorization.

The two native Linux x86-64 builds came from an uncommitted workspace.
Their SHA-256 identifiers are
`0ee1a057e7fc50a6b2fa2c70845aba49e7d322fc3822d91cfbb55bad21189678`
(original) and
`0e1f9f04871686dec390a4e562efa7fa33646d575bc4f9c42c765b3e747d263a`
(optimized). Six pairs alternated original then optimized, optimized then
original, with fresh directories each time. The following benchstat results
show medians. A tilde means the measurements did not resolve a difference.

```text
                     │     base     │                head                │
                     │    sec/op    │   sec/op     vs base               │
restart_ns             68.02m ±  5%   34.41m ± 4%  -49.41% (p=0.002 n=6)
remote_ns              69.92m ±  6%   21.83m ± 5%  -68.78% (p=0.002 n=6)
protobuf_open_cpu_ns   8.647µ ± 13%   8.498µ ± 4%        ~ (p=0.240 n=6)
protobuf_auth_cpu_ns   8.875µ ± 11%   8.635µ ± 7%        ~ (p=0.132 n=6)
grpc_open_cpu_ns       12.48µ ±  6%   12.82µ ± 4%        ~ (p=0.485 n=6)
grpc_auth_cpu_ns       13.04µ ±  3%   13.68µ ± 7%        ~ (p=0.132 n=6)

            │     base     │               head                │
            │   conns/op   │  conns/op   vs base               │
connections   256.000 ± 0%   1.000 ± 0%  -99.61% (p=0.002 n=6)
```

A separate system call trace of a 1,024-segment restart recorded 6,228
`newfstatat` calls before the change and 1,108 after. The server now uses
a single directory inventory. Connection reuse kept all 256 GETs on one
connection. The number of S3 operations stayed the same.

## Authentication

The receiver cases send empty OTLP exports over one persistent connection.
They measure process CPU per export after 20 warmups and exclude WAL sync.
A separate comparison on the optimized binary alternated authentication
off and on for eight pairs per transport with 6,000 calls per sample.

```text
         │    open     │               auth                │
         │   sec/op    │   sec/op     vs base              │
protobuf   8.335µ ± 4%   8.709µ ± 4%  +4.49% (p=0.002 n=8)
grpc       12.00µ ± 4%   12.34µ ± 6%       ~ (p=0.234 n=8)
```

The HTTP Protobuf median increased by 0.374 microseconds per empty export.
The gRPC measurements were inconclusive. Use `just bench-ingest --auth`
for nonempty exports with durable acknowledgements.

## Sustained writes

One 75-second run with bearer tokens, changing series, a concurrent reader
and 15-second local retention accepted 4,915,200 points at 65,536 points/s.
The reader completed 74 scans. From 20 seconds onward, sampled resident
memory ranged from 25,676 to 26,740 KiB. Peak resident memory was 30,076 KiB.
The restart recovered the expected retained suffix of 957,440 points.
This short test cannot establish long-term memory stability.

## Storage failures

In one 24-second mixed run, the emulator returned 503 for two seconds while
writes, queries, expiry and downsampling continued. The writer acknowledged
294,912 points. Twenty scans reported gaps, and 164 successful scans passed
the count and sum checks. Publication caught up within 0.923 seconds of
restoration at the benchmark's sampling resolution. A restart with the local
disk and a fresh restore from the bucket both recovered segments 205–288.

Four separate disk-pressure trials covered stable labels and rapid series
turnover. All four returned a retryable 503 when the next batch would exceed
the budget, kept acknowledged points readable, resumed after publication and
identified the deliberately removed object. The integration suite also stalls
a GET past the query deadline and checks the next scan can reconnect.
