# M5 log storage and search

```sh
just bench-logs --directory "$PWD" --rounds 6 --batches 32 --size 1024
```

The synthetic workload has one resource, 64 buckets, distinct trace and
span IDs, a changing string body and one timeout per 128 requests. Each
run sends 32,768 records to a fresh local store over HTTP Protobuf with
one serial client and immediate sealing. Throughput covers durable replies.
The timer excludes fixture setup and waiting for the final seal. Logical
bytes include sealed data and manifests. Peak memory covers the comparison
process through sealing. Query times are medians of five warm HTTP count
queries per case. Every query checks completeness and the expected count.

## Results

On this Linux x86-64 host, the native format used about 34.8 bytes per
record. Parquet used 39.7. Native served selective queries faster in this
workload. The data did not resolve an ingestion throughput difference.
The production build still uses native storage. These measurements do
not cover large structured bodies, mixed signals or remote S3 latency.

Each round ran the original native layout, the optimized native layout
and Parquet in that order, reversing the order on alternate rounds.
The two uncommitted comparison binaries had SHA-256 identifiers
`ae020548832f46854933ce77126a314b993d77ddb179a4eca0dfcb43a6269c5d`
and `bc49a45ca8b9dcc64cf46673666650b42a464649f482b0e4b480be0a0176e0b7`.
Both formats in the second binary use separate compressed frames for
attributes and payloads. Attribute counts can skip decompression of
log bodies. Trace searches rule out segments that lack the requested ID
before materializing records.

Benchstat reports medians across six runs. A tilde indicates an inconclusive
difference. The first comparison uses the original native layout as baseline.

```text
          │  original   │            native            │
          │   logs/s    │   logs/s     vs base         │
records_s   174.2k ± 4%   174.7k ± 1%  ~ (p=0.699 n=6)

              │   original   │               native               │
              │     B/op     │     B/op      vs base              │
storage_bytes   1.088Mi ± 0%   1.087Mi ± 0%  -0.15% (p=0.002 n=6)

         │  original   │            native            │
         │   KiB/op    │   KiB/op     vs base         │
peak_kib   52.40k ± 1%   52.74k ± 1%  ~ (p=0.065 n=6)

             │   original   │               native                │
             │    sec/op    │    sec/op     vs base               │
count_ns       432.7µ ± 17%   439.8µ ±  7%        ~ (p=0.937 n=6)
severity_ns    1.442m ± 14%   1.405m ± 12%        ~ (p=0.937 n=6)
attribute_ns   5.528m ±  3%   2.172m ±  4%  -60.72% (p=0.002 n=6)
text_ns        5.563m ±  3%   5.650m ±  3%        ~ (p=0.699 n=6)
trace_ns       6.281m ±  3%   3.546m ±  2%  -43.55% (p=0.002 n=6)
```

The second comparison uses the optimized native layout as baseline.

```text
          │   native    │           parquet            │
          │   logs/s    │   logs/s     vs base         │
records_s   174.7k ± 1%   171.0k ± 3%  ~ (p=0.065 n=6)

              │    native    │               parquet               │
              │     B/op     │     B/op      vs base               │
storage_bytes   1.087Mi ± 0%   1.242Mi ± 0%  +14.26% (p=0.002 n=6)

         │   native    │              parquet              │
         │   KiB/op    │   KiB/op     vs base              │
peak_kib   52.74k ± 1%   56.18k ± 1%  +6.52% (p=0.002 n=6)

             │    native    │               parquet               │
             │    sec/op    │    sec/op     vs base               │
count_ns       439.8µ ±  7%   471.9µ ± 21%        ~ (p=0.180 n=6)
severity_ns    1.405m ± 12%   2.144m ±  8%  +52.56% (p=0.002 n=6)
attribute_ns   2.172m ±  4%   2.932m ±  5%  +35.02% (p=0.002 n=6)
text_ns        5.650m ±  3%   6.411m ±  2%  +13.48% (p=0.002 n=6)
trace_ns       3.546m ±  2%   4.394m ±  2%  +23.94% (p=0.002 n=6)
```
