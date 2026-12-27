# Ingestion under retention, compaction and S3 outages

Run on Linux with a directory on the volume you want to measure.

```sh
just bench-stress --directory "$PWD" --seconds 60 --rate 16
```

The rate is exports per second. The benchmark starts an isolated loopback
Moto endpoint, creates fresh local directories and ignores configured S3
credentials and endpoints. No cloud account is required. The simulation
returns HTTP 503 for two seconds halfway through the replay. It does not
model a server that accepts connections and then hangs.

## What runs together

- One paced HTTP Protobuf writer sends 1,024 gauge points per export.
  Every export occupies a distinct synthetic minute and uses a new WAL.
  Each point has a known integer value and one of four bucket labels.
- The server keeps local data for three seconds and published data for
  seven seconds, measured from sealing. Gauge summaries use 60-second
  intervals locally and 30-second intervals in S3.
- A second client scans the entire retained history, waiting 100 ms after
  each scan. It verifies the count, contiguous minutes and exact per-minute
  sums. Incomplete scans must overlap the outage and identify missing data.
  Query latency covers successful calls.
- After publication catches up, the benchmark terminates the server. It
  restarts with expiry disabled, then repeats recovery in an empty directory.
  Each recovery must return every expected minute above its own expiry
  marker, with the original sample count and exact sums.

The [run data](stress.jsonl) contain one record per trial. Each sample
array holds the published ID, expired ID, completed rewrites, unpublished
segment count, logical local bytes and server RSS in KiB. Sampling is once
per target second. Catch-up reports the first observation that all exports
sent during the outage were published. It is an upper bound. The request
counts include the initial bucket setup and exclude recovery.

## Implementation

Expiry used to advance one ID at a time. An active scan could also cause
the cleanup loop to sleep for a full second. That left more historical
objects for subsequent scans to fetch. The worker now checks up to 32
consecutive published IDs and advances one durable marker. It waits for
the old reader before removing catalog entries. New scans can run during
remote deletion. Local manifest removal happens outside the catalog lock.
Evicted local bodies share one directory sync per sweep.

An interrupted expiry journal records the range and successful prior raw
deletions. If S3 committed a marker but the local marker is behind, recovery
checks S3 before completing the local transition. Only a confirmed DELETE
can suppress a redundant raw-object deletion after compaction.

## Measurements

Six alternating pairs ran on an AMD Ryzen 9 7950X3D with encrypted Btrfs
on the second NVMe volume. Each trial sent 12 exports per second for
14 seconds, or 172,032 points. Each run began with empty storage. All
twelve passed both restart checks. The two binary builds came from an
uncommitted working tree. SHA-256 identifies the exact executables.

- M3 baseline `7154c3e815f39ad619b7e17f523429dbef4231bb5a72cc43071a29d22100d1db`
- Batched expiry `e72fdc9f2c757ccc26cc25813d7f75f6c81ff05f0577a4e7a837be8d9f8b7401`

Median write p95 fell from 39.28 to 12.21 ms. The optimized trials ranged
from 7.49 to 22.92 ms, so the median is unsuitable as a latency guarantee.
Query p95 fell from 82.46 to 50.50 ms. Server CPU and peak RSS differences
were inconclusive. The worker advanced expiry through a median of 89 IDs
versus 49. Seal timestamps have one-second granularity.

GETs fell 15%, while PUTs rose 25% and DELETEs rose 83%. More maintenance
finished within the timed interval. The baseline retained a larger backlog,
so the request counts represent different amounts of completed work.
Full-history queries also cover less data when expiry keeps up. These
numbers measure the combined system under load. They do not isolate the
cost of scanning a fixed number of rows or predict cloud billing.

Benchstat converts time fields to seconds with SI prefixes and memory to
bytes. `wait_ms` is cumulative writer wait for the catalog. A tilde means
the difference is unresolved. Ignore geomeans across unlike fields.

~~~
             │ baseline.stats │           optimized.stats           │
             │     sec/op     │    sec/op     vs base               │
ack_p95_ms       39.28m ±  6%   12.21m ± 88%  -68.92% (p=0.002 n=6)
ack_max_ms       65.91m ± 52%   42.73m ± 39%  -35.16% (p=0.015 n=6)
query_p95_ms     82.46m ± 26%   50.50m ±  9%  -38.76% (p=0.002 n=6)
wait_ms        2312.00µ ± 98%   38.50µ ± 25%  -98.33% (p=0.013 n=6)
cpu_s             1.342 ±  9%    1.376 ±  4%        ~ (p=0.485 n=6)
geomean          58.10m         16.94m        -70.84%

         │ baseline.stats │        optimized.stats        │
         │      B/op      │     B/op      vs base         │
peak_kib     18.47Mi ± 5%   18.41Mi ± 1%  ~ (p=0.732 n=6)

          │ baseline.stats │          optimized.stats           │
          │    items/op    │  items/op    vs base               │
floor          49.00 ± 65%    89.00 ± 6%  +81.63% (p=0.002 n=6)
scans          88.50 ±  4%    94.00 ± 1%   +6.21% (p=0.002 n=6)
compacted      169.5 ± 55%    330.0 ± 1%  +94.69% (p=0.002 n=6)
GET           3.107k ± 11%   2.630k ± 4%  -15.38% (p=0.002 n=6)
PUT            675.0 ± 17%    844.0 ± 0%  +25.04% (p=0.002 n=6)
DELETE         187.5 ± 83%    343.0 ± 3%  +82.93% (p=0.015 n=6)
geomean        257.1          357.9       +39.18%
~~~

## Longer recovery check

After the paired runs, the worker gained the interrupted-marker check and
a conservative rule for deleting raw objects after S3-only recovery.
The final native release binary had SHA-256
`6dec3107cff54d1535c30fa9fcd283e6846012e6598e6a6ad0c36e35f4da06aa`.
One 60-second run used the command above. It is a separate stress check,
with a higher request rate than the paired comparison.

- All 960 exports succeeded, totaling 983,040 points. Write p95 was
  32.41 ms and the slowest acknowledgement took 65.78 ms.
- There were 375 successful concurrent scans with a p95 of 74.33 ms.
  Another 19 scans reported missing data during the outage.
- The unpublished queue reached 32 segments. By the first sample after
  restoration, 953 ms later, all 32 were published.
- Both recovery paths reported expiry through ID 858. The remaining
  102 segments accounted for exactly 104,448 points with matching sums.
- Peak server RSS was 20.19 MiB. Sampled RSS stayed between 18,476 and
  19,004 KiB. One minute cannot establish longer-term memory stability.
