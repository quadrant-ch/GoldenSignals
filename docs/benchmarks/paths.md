# Where the metrics prototype spends time

This is the baseline before the [WAL and segment changes](batching.md).

**Prioritize batching before choosing a permanent format.** The server writes
one WAL file per accepted request, then one segment and one manifest. Each
published segment needs three PUTs including the remote head. A fresh server
fetches the head and then every manifest in order. This couples filesystem
and object operations to sender batch size.

## Fixed volume

Each row is the median of six [runs](paths.jsonl) on 12,288 points. Both
sizes preserve the same sequence of generated metric values, attributes and
timestamps before grouping by metric. The experiment changes client batching,
so it changes HTTP and WAL work as well as the segment count. It cannot predict
the exact gain from merging segments inside the server.

| Series | Format | Points/request | Allocated KiB | S3 bytes | Local sealed ms | Published ms | Mixed scan ms | Remote scan ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Stable | Native | 192 | 516 | 100,440 | 475 | 613 | 53.0 | 99.9 |
| Stable | Native | 1,536 | 68 | 31,425 | 69 | 85 | 7.9 | 13.5 |
| Stable | Parquet | 192 | 516 | 165,722 | 484 | 616 | 54.5 | 102.6 |
| Stable | Parquet | 1,536 | 100 | 35,119 | 67 | 84 | 8.8 | 14.4 |
| Turnover | Native | 192 | 516 | 138,962 | 478 | 611 | 55.6 | 101.6 |
| Turnover | Native | 1,536 | 132 | 93,884 | 78 | 97 | 14.7 | 22.0 |
| Turnover | Parquet | 192 | 516 | 207,927 | 488 | 607 | 57.9 | 105.6 |
| Turnover | Parquet | 1,536 | 164 | 126,377 | 78 | 94 | 15.9 | 22.0 |

Allocation sums file blocks after sealing, including metadata. S3 bytes sum
current object sizes. Local sealing and publication are timed from the first
send in separate runs and include polling for completion. The mixed scan
starts with the older half of published segments removed locally while the
server is stopped. A remote scan starts after recovery to an empty directory.
The program checks counts, row limits, completeness and object counts.

In all six pairs for each workload and format, larger batches used fewer
blocks and full remote scans finished sooner. Native remote scan medians
fell 86% for stable series and 78% for turnover (two-sided exact paired sign
test, p = 0.03125 for each). Disk times varied considerably. For example,
stable native publication ranged from 588 to 3,355 ms at 192 points and 82
to 1,325 ms at 1,536 points. Five of six pairs favored larger batches
(p = 0.219). These exploratory tests have no correction for multiple comparisons.

A separate native server trace with `strace -f -c` counted calls from startup
through a checked local scan after draining each stable workload. Trace
timings are excluded from the table.

| Requests | Local fsync | S3 mode fsync | S3 mode connect | Published objects |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 450 | 580 | 193 | 129 |
| 8 | 58 | 76 | 25 | 17 |

This is seven syncs per request locally plus two at startup, or nine plus
four in S3 mode. The counts include background work. An acknowledgement
waits for the WAL write only. Connection attempts match one initial head
lookup and three uploads per request. Each transfer creates a new curl handle.

## Query and recovery

For native segments, wall times in milliseconds include loopback HTTP and
client JSON decoding for queries. The name filter selects 768 histograms.
The window selects 64 points in one segment. A miss excludes every segment.

| Series | Points/request | Count | Name | 1,000 rows | Window | Miss | Restart | WAL drained | S3 startup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Stable | 192 | 4.48 | 5.00 | 8.37 | 0.32 | 0.19 | 28.0 | 380 | 257 |
| Stable | 1,536 | 1.05 | 1.14 | 4.67 | 0.33 | 0.19 | 27.1 | 80 | 59 |
| Turnover | 192 | 7.09 | 7.97 | 11.24 | 0.39 | 0.20 | 28.5 | 400 | 260 |
| Turnover | 1,536 | 6.52 | 7.66 | 10.29 | 1.04 | 0.19 | 27.4 | 92 | 58 |

Restart uses sealed local files. WAL replay starts with only the mode file
and unsealed payloads. The server printed its URL after about 26 ms even
with replay pending. WAL drained includes launch and resealing. The S3
startup timer stops when the URL appears, before any segment reads.

The turnover window illustrates a cost of larger segments. A narrow scan
loads the whole overlapping segment, including its series dictionary. Time
pruning works across segments. Name filtering happens after decoding.
Keep a narrow-window benchmark when testing larger segments.

## Format comparison under load

The [concurrent replay](loaded.jsonl) uses 16 batches of 1,024 points at
maximum sender speed. One worker runs a request-metric count alongside
ingestion after the first batch. The median of six runs follows.

| Series | Format | Published points/s | S3 bytes | Local allocated KiB | Peak RSS MiB | Scan under load p95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Stable | Native | 103,859 | 49,296 | 136 | 43.2 | 9.2 |
| Stable | Parquet | 104,372 | 59,537 | 136 | 47.6 | 9.7 |
| Turnover | Native | 103,752 | 131,633 | 220 | 48.0 | 15.5 |
| Turnover | Parquet | 98,708 | 173,466 | 264 | 52.6 | 17.2 |

Parquet used 21% and 32% more S3 bytes respectively. Publication throughput
differences of +0.5% and −4.9% were unresolved (p = 0.688 each). The p95
of 15 scans is the maximum. The worker can finish queued scans after the
last acknowledgement. RSS includes Arrow for both formats.

## Ingestion pressure on the native binary

Each [run](pressure.jsonl) sends 96 batches of 1,024 points to local storage
without pacing. The optional reader runs full count queries continuously
after the first acknowledgement until sealing finishes. The sender checks
status every eight requests. The resulting byte and backlog maxima are lower
bounds on peak logical use. They exclude temporary files and block rounding.

| Series | Reader | Ack points/s | Sealed points/s | Ack p95 ms | Max sampled pending batches | Max sampled MiB | Final MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Stable | Off | 244,195 | 133,773 | 5.29 | 55 | 3.71 | 0.28 |
| Stable | On | 165,009 | 133,656 | 16.17 | 26 | 1.88 | 0.28 |
| Turnover | Off | 212,742 | 119,706 | 5.42 | 50.5 | 5.14 | 0.76 |
| Turnover | On | 109,510 | 107,028 | 32.19 | 13.5 | 1.56 | 0.76 |

These are medians of 12 runs per case across two interleaved experiments.
With stable series, the reader reduced acknowledgement throughput by 32%
and raised the median run's p95 by 206% (10 of 12 pairs, p = 0.039 each).
The difference in sealed throughput was unresolved (p = 1). Turnover was
noisy. Its acknowledgement throughput and latency differences were unresolved
(p = 0.388 and 0.774). The smaller backlog with a reader also reflects the
slower arrival of new requests from a sender that waits for each response.

Four local senders in the fixed-volume experiment finished acknowledgements
for stable native 1,536-point requests in 24.7 ms versus 38.5 ms for one.
Sealing still took about 69 ms and the median single-request wait rose from
4.8 to 9.4 ms. More senders alone leave the sealing work in place.

## In-memory stages

The [Blood driver](../../benchmarks/stages.blood) runs a separate release
executable on a 1,536-point input. Each cell is the median of six round
medians with 32 calls each, in microseconds. The [CSV](stages.csv) stores
nanoseconds. Decode is an independent probe. Parse includes its own Protobuf
decode, attribute formatting, validation and dictionary construction. Do
not add the decode column to parse. Load includes manifest description and
dictionary reconstruction. Filter counts histograms without returning rows.
The timers exclude HTTP, disk, result printing and final teardown.

| Series | Format | Decode | Parse | Store | Load | Filter |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Stable | Native | 312 | 818 | 91 | 85 | 14 |
| Stable | Parquet | 313 | 828 | 175 | 109 | 15 |
| Turnover | Native | 435 | 1,233 | 956 | 865 | 161 |
| Turnover | Parquet | 436 | 1,241 | 1,110 | 907 | 162 |

A separate CPU sample of the same stage loop with `perf record -F 997 -e
cpu-clock:u` put 14.5% of samples in the generated KeyValue reader, 11.2%
in compact container validation and 7.9% in the AnyValue reader. That loop
explicitly probes decoding twice. The server also calls `parse_batch` twice,
once when accepting a request and again when sealing its WAL file. Measure
a bounded handoff of parsed batches before changing the Protobuf runtime.

## Backpressure and recovery

The [outage runs](outage.jsonl) use a 128 KiB logical admission budget,
immediate eviction after publication and a missing loopback bucket. Each
1,024-point batch seals before the next submission. The next raw WAL must
fit alongside all unpublished data. This explains why rejection occurs
before the sealed files occupy the full budget.

| Series | Accepted batches | Retained bytes | Retryable 503 ms | Restore through eviction ms | Remote scan ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stable | 21 | 64,786 | 0.78 | 978 | 33.2 |
| Turnover | 5 | 41,013 | 1.21 | 981 | 11.1 |

All 12 trials checked local counts while disconnected, publication and
eviction after restoration, remote counts, successful resubmission and
the exact missing segment and remaining count after deleting one object.
Recovery includes the remainder of the one-second retry sleep. A fast
missing-bucket response does not simulate a network timeout.

## Reproduce

These measurements used one uncommitted prototype snapshot on Linux x86-64,
a Ryzen 9 7950X3D, Btrfs, Blood 0.0.25 release, Arrow 24.0.0, libcurl 8.24.0,
Python 3.14.11 and Moto 5.2.7 over loopback. There is no baseline commit.
The two formats share the comparison binary. Pressure and outage use
the native-only binary. The workloads use synthetic gauges, cumulative
counters and delta histograms. Stable series reuse 64 buckets. Turnover
introduces a new bucket per point and changes worker every 32 points.

Run one benchmark at a time on a quiet host. Build each binary first.
The timed experiments ran under an exclusive local file lock with timeouts.
Size and format order reverse on alternate rounds. Pressure reverses reader
order each round. For the published pressure file, combine the two outputs
with a run number of 1 or 2. All other JSONL files contain one line per trial.

```sh
just build comparison setup
timeout -k 30s 4m just bench-comparison --rounds 6 --batches 16 --points 1024 --rate 0 > loaded.jsonl
timeout -k 30s 6m just bench-paths > paths.jsonl
timeout -k 30s 5m just bench-pressure > pressure-1.jsonl
timeout -k 30s 5m just bench-pressure > pressure-2.jsonl
timeout -k 30s 3m just bench-stages > stages.csv
timeout -k 30s 3m just bench-outage > outage.jsonl
```

## Next experiments

1. Hold client requests at 192 points. Combine sealed output across requests
   with a byte cap and maximum delay. Track which WAL records each segment
   covers. Test interruption between segment, manifest and WAL reclamation.
   Preserve local sync before acknowledgement and remote publication before
   eviction. Compare allocated bytes, object operations, narrow reads and
   acknowledgement p95 with the current one-request layout.
2. Separately test a framed append-only WAL with group sync. Keep durability
   constant. Measure both individual wait time and sealed throughput with
   one and four senders. Add an explicit bound on outstanding sealing work.
3. Test a bounded queue of parsed batches with WAL replay as fallback. Profile
   dictionary work for turnover and measure reserved ingestion capacity
   under long scans. Include peak memory, backlog and query completeness.
4. Keep native as the working default and Parquet as the control. Repeat on
   ext4 or XFS and a real S3 endpoint with network latency, connection reuse,
   longer histories and sustained load. Test catalog checkpoints and bounded
   parallel reads if recovery remains expensive. Decide on the format after
   comparing larger segments at equal input size and query detail.

These are short synthetic trials on a shared host. They do not establish
sustained capacity, production tail latency, allocation profiles, physical
device writes, peak compaction space, or performance for other signals.
