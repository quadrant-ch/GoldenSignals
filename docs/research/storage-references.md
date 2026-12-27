# How can a lightweight OpenTelemetry backend store data in S3?

[//]: # "Copyright 2026 Quadrant Systems. All rights reserved."

Record each batch on durable local storage before acknowledging it. Compare a native format with Parquet before choosing a segment format. Keep application settings separate from telemetry.

## What the projects store

The following links point to README versions checked on 2026-12-27.

[TimeFusion](https://github.com/monoscope-tech/timefusion/blob/d68bd14c5791f5fc796d722d007de8c11a6e592d/README.md?plain=1#L32-L81) records writes in a write-ahead log before it acknowledges them. One process owns each log directory. Queries read both the memory buffer and Delta Lake tables on S3. The tables use Parquet files. TimeFusion groups logs and spans by project and date.

[Monoscope](https://github.com/monoscope-tech/monoscope/blob/e0b81bef4ce7a14a4a44a47dc323ee3f1fa76826/README.md?plain=1#L68-L81) uses TimeFusion for logs, traces and metrics in its local setup. TimescaleDB stores projects, users and other application state.

[Apache HertzBeat](https://github.com/apache/hertzbeat/blob/670c00ab364759a91d78e0a6342e8d6ff0c5fdb5/README.md?plain=1#L132-L134) pairs PostgreSQL or MySQL with a time-series database in its Docker Compose setup. This example gives no details about S3 storage.

## Open questions

How can a query count each record once while a batch moves from memory to S3?

## Design recommendations

Start with one writer per log directory. The prototype accepts the risk of losing unpublished data if the disk fails.

Use the time range to skip unrelated files. Test queries during uploads and after a restart for missing or duplicate records.

Keep application state separate in the code. Add a separate database only if the application needs one.
