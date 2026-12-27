# Batching and WAL results

Keep the native writer as the default. The largest measured storage savings
came from combining small requests. The sender used exactly the same request
sizes before and after this change. Both the native and optional Parquet
writers now use the same WAL, sealing policy and query checks.

## Small requests

The [paired replay](batching.jsonl) uses 64 requests of 192 points each.
Stable series reuse 64 bucket labels. Turnover creates a new bucket for
every point. A single sender waits for each response. Local and S3 trials
start with separate empty directories. All size figures include manifests.

| Series | Build | Local segments | Allocated KiB | S3 bytes | Publication ms | Full S3 count ms | Local 64-point count ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stable | Before | 64 | 516 | 100,440 | 613 | 98.4 | 0.32 |
| Stable | Revised | 6 | 60 | 26,053 | 162 | 10.5 | 0.27 |
| Turnover | Before | 64 | 516 | 138,962 | 610 | 102.4 | 0.36 |
| Turnover | Revised | 6 | 142 | 103,222 | 164 | 10.3 | 0.30 |

The revised binary used 88% fewer allocated bytes on stable traffic and
72% fewer on turnover. S3 bytes fell by 74% and 26%. The time to publish
fell by 74% and 73%. These metrics and full S3 counts favored the revised
build in all six pairs per workload (p = 0.03125 each). Full counts still
read and checksum every selected object. The results do not describe
queries returning every row.

With four senders, 64 requests took a median of 47 WAL commits for both
workloads. The elapsed time to the last acknowledgement fell from 203 to
85 ms for stable series and from 210 to 78 ms for turnover (p = 0.03125
each). A lone sender still used one commit per request. Disk stalls made
the single-sender acknowledgement difference inconclusive (p = 0.219).

An intermediate build regressed on narrow turnover scans because it rebuilt
the whole series dictionary. The revised path reads timestamps without
reconstructing that dictionary. Local counts for a 64-point window finished
sooner in all six turnover pairs (p = 0.03125). Stable local windows and
both remote windows were unresolved. Filtering by name still requires
decoding series. Turnover name-filtered counts remained around 8 ms.

The small-request trial ran after the time-window fix and before the final
change to process filtered live WAL frames one at a time. All query timings
in this trial start after sealing, so they bypass that live WAL path.

## Larger requests with an active reader

The [publication trials](batching-loaded.jsonl) sent 16 requests of 1,024
points each at maximum sender speed. One worker issued a filtered count
alongside each submission after the first. These runs used the final binary,
which filters live WAL frames individually.

| Series | Build | Published points/s | S3 bytes | Peak server MiB | Scan p95 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Stable | Before | 101,872 | 49,296 | 18.4 | 11.7 |
| Stable | Revised | 206,213 | 23,984 | 20.3 | 6.1 |
| Turnover | Before | 102,176 | 131,633 | 23.8 | 15.1 |
| Turnover | Revised | 172,621 | 118,143 | 34.4 | 12.8 |

Peak resident memory rose 10% for stable and 44% for turnover. S3 bytes
fell 51% and 10% respectively (p = 0.03125 for each memory and storage
comparison). The server retains some parsed requests while a segment is
open and processes a larger dictionary when sealing. Treat the 8 MiB
cache setting as an estimate for waiting entries, not a process limit.

All six turnover pairs favored the new publication rate and scan latency
(p = 0.03125 each). The stable timing results varied (five of six pairs,
p = 0.219 each). With only 15 scans per run, p95 is the slowest sample.
Some scans finish after the last write acknowledgement.

## Durability checks

The [outage trials](batching-outage.jsonl) used a 128 KiB logical budget
and waited for sealing after each request. All 12 checked that unpublished
points remained readable through a bucket outage. Each received a retryable
503 when the next WAL write would exceed the budget, then verified eviction,
remote reads, resubmission and incomplete results after an object was removed.
The integration suite also covers interrupted seals, torn WAL tails,
corrupt complete frames, replaced segments, concurrent writers, histogram
references and reading data from the previous version.

## Local bursts

The [local pressure runs](batching-pressure.jsonl) replayed 96 requests of
1,024 points with one sender. The continuous reader counted all points
until sealing finished. The throughput timer ends after the last WAL is
sealed, so temporary buffering alone cannot improve the rate.

| Series | Reader | Before points/s | Revised points/s | Before ack p95 ms | Revised ack p95 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Stable | Off | 135,590 | 382,998 | 5.27 | 3.21 |
| Stable | On | 133,330 | 356,442 | 15.76 | 3.46 |
| Turnover | Off | 120,630 | 298,951 | 5.37 | 3.76 |
| Turnover | On | 97,251 | 295,630 | 35.56 | 3.79 |

Both metrics favored the revised binary in every pair for the first three
cases (p = 0.03125 each). The turnover run with a reader favored it in
five of six pairs (p = 0.219), leaving the size of that gain uncertain.
An earlier run also showed large disk stalls. Peak server RSS rose in
every pair, by 10% to 33% across these four cases. For sizing, repeat
the tests with long-running writers and a realistic mix of time filters,
metric names and returned rows.

## Reproduce the workloads

Use the release builds and one benchmark at a time. The native executable
runs without Arrow. The format comparison exercises both writers in the
comparison executable.

```sh
just check
just test-comparison
timeout -k 30s 6m just bench-paths > build/paths.jsonl
timeout -k 30s 4m just bench-pressure > build/pressure.jsonl
timeout -k 30s 4m just bench --rate 0 --rounds 6 --batches 16 --points 1024 > build/loaded.jsonl
timeout -k 30s 3m just bench-outage > build/outage.jsonl
```

The experiment used the same Linux x86-64 machine, Btrfs, Blood 0.0.25,
Python 3.14.11 and Moto 5.2.7 as the [baseline](paths.md). The workspace
had no commit. The original and revised native binaries were built once
per comparison and run in alternating order under an exclusive benchmark
lock. Each pair used identical serialized requests, fresh local directories
and separate emulator prefixes. The harness used the native executable
for both sides, including the 192-point cases from `bench-paths`. That
recipe normally loads Arrow for both formats. Its replay fixture measures
compatibility with the old single-request WAL layout.

Each table reports six-run medians per workload and binary. Timings include
HTTP and client processing, and end-of-work checks include polling. The
reported p-values use a two-sided paired sign test without multiple-testing
correction. Small samples on a shared machine are sensitive to disk stalls.
These short bursts cannot establish sustained throughput, device write
amplification, WAN performance or power-loss behavior. The startup tests
kill the process or construct interrupted local files. The S3 tests exercise
a local emulator without TLS.
