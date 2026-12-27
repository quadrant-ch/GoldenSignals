# First metrics comparison

This report covers the original C++ host. See the
[Blood migration results](blood.md) for the current implementation.

Both formats consumed the same allocated local space with 1,024 points per
segment. Native files had fewer logical bytes. Test larger segments before
choosing a format. These are short local measurements, unsuitable for sizing
a production deployment.

## Reproduce

The original comparison used these commands. Running them today measures the
current comparison executable.

```sh
.venv/bin/python -m benchmarks.compare --rounds 6 --batches 12 --rate 12000
.venv/bin/python -m benchmarks.compare --rounds 4 --batches 12 --rate 0
```

The [40 raw measurements](metrics.jsonl) came from Linux x86-64 with Blood
0.0.25 in release mode, C++20 at O2, Arrow and Parquet 24.0.0, Zstandard 1.6.0,
Protobuf 37.0 and Moto 5.2.7 on loopback. Each pair starts with native on
odd rounds and Parquet on even rounds. Each process gets a fresh local
directory and prefix. The sender replays identical serialized batches within
each workload. Stable traffic reuses 64 buckets. Turnover uses a fresh bucket
for each point and changes worker every 32 points.

Each run sends 12,288 points in 12 requests. The sender starts a count query
for the request metric alongside each batch after the first. It waits for
publication and checks the total count locally. A second process starts from
an empty directory, fetches manifests and checks the count from S3. The
harness checks the object count too.

## Storage after publication

Logical local bytes include segments, manifests and control files. Allocated
bytes sum file block counts times 512. The directory itself and transient
writes are excluded. Median values are from the six paced rounds.

| Workload | Format | Logical bytes/point | Local allocated KiB | S3 bytes | Peak server RSS KiB through publication |
| --- | --- | ---: | ---: | ---: | ---: |
| Stable | Native | 2.293 | 104 | 28,138 | 48,690 |
| Stable | Parquet | 3.637 | 104 | 44,653 | 52,674 |
| Turnover | Native | 8.340 | 200 | 102,436 | 70,588 |
| Turnover | Parquet | 10.838 | 200 | 133,138 | 74,724 |

Small files explain why the logical savings did not change allocated space.
The batch layout creates one manifest and one segment per request. The next
experiment should combine batches, preserve the WAL guarantee and measure
query latency while varying segment size.

## Timing

The paced runs target 12,000 points/s. The first batch starts immediately.
The table gives medians of per-run durations in milliseconds. The first two
columns of times use the per-run p95, which is the maximum with these small
sample counts. The scans read all points and return counts only.

| Workload | Format | Ack p95 | Concurrent scan p95 | Local scan | Fresh startup | Remote scan |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Stable | Native | 5.99 | 13.99 | 6.26 | 86.05 | 26.20 |
| Stable | Parquet | 9.38 | 14.33 | 6.53 | 86.06 | 28.15 |
| Turnover | Native | 14.10 | 51.74 | 48.44 | 86.44 | 94.33 |
| Turnover | Parquet | 35.16 | 61.47 | 49.67 | 87.98 | 91.26 |

The four unpaced rounds measure short bursts. Median rates through publication
were 87,790 and 89,480 points/s for stable native and Parquet runs. With
turnover they were 59,201 and 57,328 points/s. The timer includes polling for
publication. Concurrent scans can finish later. Scheduling and emulator
overhead vary. These runs establish neither sustained capacity nor a speed
winner.

The benchmark does not measure physical write amplification, peak compaction
space, exact network traffic, real S3 latency or recovery after power loss.
The Parquet comparison uses the same custom dictionary and full scans as
the native reader. It does not test projection or page skipping.
