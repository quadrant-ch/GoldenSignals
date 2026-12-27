# Native metrics before and after the Blood migration

The Blood executable used less peak resident memory on both synthetic
workloads. Its stable series occupied more logical bytes. High turnover used
fewer logical bytes and fewer allocated filesystem blocks. Keep the native
format and Parquet comparison open.

## Measurements

These are medians of six runs per case from the [raw results](blood.jsonl).
Each run accepted 12 batches of 1,024 points at a target of 12,000 points/s.
The first row in each pair used the previous executable with its C++ host
and Arrow libraries loaded. The second used the native Blood executable.
Both wrote the native segment format. The harness alternated the order of
the executables each round. The original executable came from the previous
uncommitted prototype. There is no baseline commit to check out.

| Workload | Executable | Peak RSS KiB | CPU seconds | Logical bytes/point | Allocated KiB | Local scan ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Stable | Previous | 48,746 | 0.147 | 2.294 | 104 | 6.24 |
| Stable | Blood native | 18,778 | 0.058 | 3.031 | 104 | 1.29 |
| Turnover | Previous | 70,466 | 0.536 | 8.340 | 200 | 49.49 |
| Turnover | Blood native | 23,424 | 0.112 | 8.033 | 168 | 6.57 |

RSS and CPU cover server startup through publication. Local bytes include
manifests and control files. The scan counts all 12,288 points. A fresh
directory then has to recover the same count from the loopback Moto S3
emulator. See the [workload definitions](metrics.md) for the traffic mix.

The migration changed several things together, including the HTTP server,
Protobuf implementation, dictionary layout, Zstandard encoder and loaded
libraries. The results cannot isolate the effect of the language. Short
tests on a shared Linux machine do not establish sustained throughput.
Timing varied, particularly for sync operations. The comparison was repeated
after a concurrent build finished. The table uses the repeat.

## Run the current implementation

Use the [native build](../../README.md) with Blood 0.0.25. Run the following
command from the repository root. It generates new measurements for the
current binary. The S3 prefix length can change the size of the mode file by
a few bytes.

```sh
GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.compare --rounds 6 --batches 12 --rate 12000
```

To compare storage formats, build the Parquet variant and omit
`GS_TEST_NATIVE`. The resulting executable loads Arrow for both formats.
