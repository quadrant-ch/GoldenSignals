# Sealing and retention under steady load

Use **100 ms** as the default sealing interval. At 32,768 points/s the test
sender produces one 1,024-point request every 31.25 ms. A 20 ms timer normally
closes the current file before a second request arrives. At 100 ms, four
requests usually share a segment. A successful response still waits for
stable local storage. The sealing delay affects compression and publication,
not the durability requirement.

## Choosing the interval

Each [trial](intervals.jsonl) used the same 64 prebuilt OTLP payloads with a
new bucket per point. The original native release binary ran all six orders
of 20, 100 and 250 ms in fresh directories. The table gives six-run medians.
Allocated size includes metadata and uses filesystem block counts.

| Interval | Segments | Allocated KiB | Logical bytes | CPU seconds | Peak RSS MiB | Ack p95 ms | Final drain ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20 ms | 64 | 924 | 534,192 | 0.213 | 20.6 | 4.52 | 26.7 |
| 100 ms | 16 | 548 | 464,866 | 0.157 | 25.2 | 3.97 | 16.2 |
| 250 ms | 13 | 520 | 457,665 | 0.155 | 27.1 | 4.09 | 164.3 |

At 100 ms, allocation fell 41%, logical size fell 13% and server CPU fell
26% against 20 ms. Those measures and acknowledgement p95 favored 100 ms
in all six pairs (two-sided exact sign test, p = 0.03125 each). Peak RSS
rose in the median but varied (p = 0.219). These are exploratory comparisons
without correction for multiple tests.

The 512 KiB target generally fits five of these requests. The longer timer
therefore saved only another 28 KiB. Final drain measures the time between
the last acknowledgement and observing zero pending segments. It depends on
how full the last segment is. It does not measure the age of the oldest
point or time to S3 visibility.

## Seven retention windows

The [210-second run](retention.jsonl) used the new default of 100 ms
(`seal_ms: null` means no override), a 30-second local lifetime and the
same series turnover as the [earlier soak](soak.md). Four generator
processes fed one sender. One reader checked for complete counts as the
retained population changed. The engine accepted 6,881,280 points at
32,768 points/s and the reader completed 208 scans. The run created 1,722
segments from 6,720 requests. Thirteen seals needed WAL replay.

After draining, 244 segments occupied 6,880,995 logical bytes. The harness
used the first retained timestamp and known input cadence to calculate
the expected suffix of the stream. It restarted with the normal long
retention window to keep that suffix fixed. The count matched all 961,536
retained points, including 60,096 histograms. Startup took 6.3 ms and the
first count took 2.7 ms. This checks counts after normal expiry, not the
identity of every value.

Resident memory was 35.2 MiB at 30 seconds and 42.2 MiB after draining.
Peak resident memory reached 42.3 MiB. Samples rose in steps around slow
writes. Retained logical bytes generally stayed near 7 MiB after the first
window. This run does not establish a flat memory ceiling or exclude a
slow leak. The 8 MiB parsed buffer budget excludes active compression,
HTTP requests, runtime allocation overhead and the catalog.

## Where write time went

The timer totals for the sending interval give the following means. The
single sender waited for every response, so each request had its own
commit. With concurrent senders, validation and queue timers count each
request while catalog and WAL timers count the group once.

| Stage | Mean ms | Timed work |
| --- | ---: | --- |
| Validation | 0.983 | Decode and normalize OTLP |
| Writer queue | 0.010 | Enqueue through removal by the writer |
| Catalog wait | 0.027 | Acquire the catalog before admission |
| WAL persistence | 4.430 | Write and sync, including installation of new files |

These counters exclude HTTP processing, framing and eviction. They cannot
be added to obtain end-to-end percentiles. Five of 21 ten-second intervals
had acknowledgement p95 above 50 ms. WAL time grew by about 4.34 seconds
in the last interval while queue time grew by about 3 ms. The spikes
remain a limitation on this host. No durability guarantees were relaxed.

The [direct sync trace](sync.json) is a separate diagnostic run. It
repeated 64 prebuilt high-turnover payloads 32 times at the same target
rate, with 100 ms sealing and four-second expiry. The client sampled status
after every response and used differences between consecutive counters.
Linux `strace -f -T -yy -e trace=fsync,fdatasync` measured individual file
and directory calls. Tracing adds overhead, so use this to locate stalls
rather than to estimate normal throughput.

Of 2,048 acknowledgements, 29 exceeded 50 ms. In 27 of those requests
WAL persistence alone exceeded 50 ms. The longest writer queue wait was
0.59 ms. WAL file syncs had a 1.33 ms median, 2.58 ms p95 and 75.54 ms
maximum. A fresh WAL also needs a directory sync. Writer directory syncs
include expiry work and reached 39.49 ms. The timer for persistence covers
more than one call and cannot isolate device, filesystem and scheduling
costs.

## Isolating the engine changes

In a [separate comparison](sealing-pairs.jsonl), both native binaries used
100 ms and the same 32 batches per trial. The original ran first in odd
rounds and second in even rounds. The revised engine avoids a second copy
of each series key during merging and writes the dictionary into one sized
buffer. It also moves WAL removal outside the catalog lock and groups
local expiry directory syncs by sweep.

Median server CPU through sealing fell from 82.6 to 77.0 ms, a 6.7%
reduction (six of six pairs, p = 0.03125). Both produced eight segments
and 237,098 logical bytes. Differences in peak RSS (24,890 versus 24,618
KiB, p = 0.688) and acknowledgement p95 (4.09 versus 4.14 ms, p = 1)
were unresolved. This comparison tests the combined changes and cannot
assign the difference to one function. The short replay did not reach
local expiry.

## Reproduction

Use the native build on Linux. Run on an idle host one command at a time.

```sh
just build setup
timeout -k 30s 3m just bench-intervals > build/intervals.jsonl
timeout -k 30s 6m just bench-soak --seconds 210 --retention 30 --seal-ms 100 > build/retention.jsonl
```

These measurements used Blood 0.0.25 release builds, Python 3.14.11 and
Btrfs on a shared Ryzen 9 7950X3D Linux host. No ext4 or XFS volume was
available for a comparison. The workspace had no commit. The original
executable was saved before editing and the native binaries were reused
under an exclusive benchmark lock. Repeating the commands now measures
the current executable. No external S3 endpoint was used in these local
storage experiments.
