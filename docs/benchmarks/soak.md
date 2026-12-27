# Sustained ingestion and S3 recovery

## Local workload

Run on Linux with the native release build. Use a timeout long enough
to include startup, sealing, a process restart and two recovery queries.

```sh
timeout -k 30s 4m just bench-soak --seconds 120 --rate 32768 > build/soak.jsonl
```

The sender generates a fresh bucket label for every point. Each request
holds 1,024 points, including 64 explicit histograms. Four Python processes
prepare at most 16 future requests in parallel. One HTTP sender waits for
each acknowledgement. It follows a fixed schedule and catches up after
stalls. A separate reader issues a full count once per second plus the
duration of the previous scan. It rejects incomplete or decreasing counts.

Each sample reports the server's current and peak resident memory, pending
WAL bytes and the p95 acknowledgement time over the preceding interval.
Resident memory excludes the sender and filesystem page cache. Pending
bytes are a snapshot and can miss transient backlog. The final record
requires a successful count after draining, a process restart, another
full count and an exact count of the histogram metric. The rate covers the
sending interval. Recovery time measures launch to the listening URL.

The [first trial](soak-serial.jsonl) generated requests on the sending
thread. It sent and recovered 2,447,360 points in a 120-second workload,
around 20,400 points/s. The sender used most of one core. The separate
generators in the repeat prevent serial preparation from delaying every
submission. These trials used Blood 0.0.25, Python 3.14.11 and Btrfs on
the same Linux x86-64 host as the [batching measurements](batching.md).

## Results and next experiment

The [paced repeat](soak.jsonl) met the 32,768 points/s target over 120
seconds. It recovered all 3,932,160 points, including 245,760 histogram
points, after restart. The reader completed 117 scans. Startup took
35.7 ms and the first full count took 18.1 ms. Sealed data and manifests
occupied 31,535,399 logical bytes across 3,358 segments.

Eight of twelve intervals had acknowledgement p95 above 70 ms. The others
ranged from 4.4 to 5.7 ms. The largest sampled backlog was 3.52 MiB and
it drained completely. Server RSS rose from 24.4 MiB after ten seconds
to 46.2 MiB after draining, with a 46.6 MiB high-water mark. Two minutes
of growing retained history cannot distinguish catalog growth, allocator
retention and a leak.

At this rate the nominal gap between requests is 31.25 ms, longer than
the original 20 ms sealing interval. The 3,840 requests produced nearly
one segment per request. Compare 20 ms with 100 ms and 250 ms at fixed
input rate. Track sync latency separately from validation and queue time,
and measure time to publication. A longer run with bounded retention
should check whether RSS stabilizes once old segments expire.

See the [follow-up experiment](retention.md) for the revised default.

## Disk-backed S3 recovery

A separate [compatibility check](garage.jsonl) used a disposable single-node
Garage 2.6.0 server with local disk, replication factor one, path-style
bucket URLs and signed HTTP on loopback. It exercised two independent
prefixes in a fresh bucket, with `GS_LOCAL_SECONDS=0` on the native server.

Each workload sent 32 batches of 1,024 points, waited for the published head
to reach the last segment and checked that no local segment files remained.
It verified the remote count, checked the object count against the published
segment count and started a replacement process with an empty directory.
Both replacements returned 32,768 points and 2,048 histograms. After removal
of the first segment from each disposable prefix, both count queries reported
an incomplete result with exactly segment 1 missing.

These are functional checks. One trial per workload cannot establish S3
throughput or reliability over a network. The test did not cover TLS,
provider throttling, WAN round trips or replication.
