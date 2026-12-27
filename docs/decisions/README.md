# Design decisions

These decisions describe the intended release. See [architecture](../architecture.md)
for what the prototype implements.

- Serve general OpenTelemetry workloads. Use vendor-neutral S3 examples and
  synthetic fixtures. Keep the CLI generic. Publish the project under Elastic
  License 2.0 with Quadrant Systems as the initial copyright holder.
- Run a single process on one machine. Use one visibility boundary per instance.
  Prioritize ingestion over expensive queries. Reserve ingestion resources
  and bound concurrent scans.
- Accept OTLP over HTTP with binary Protobuf and JSON, and over gRPC. Other
  sources can use a Collector. Add logs, traces and profiles after the metrics
  benchmark review.
- Acknowledge local WAL sync. Reclaim the WAL after local segment and catalog
  durability. Use the same compressed format on local disk and S3. Keep
  manifests in Blood. Consider an embedded database only if measurements
  justify it.
- Support local-only expiry and optional background publication to S3.
  Recover published history from S3 alone. Keep unpublished data through
  outages and reject new writes when safe eviction cannot free enough space.
- Share a disk budget across signals. Allow per-signal overrides of local
  and remote retention. Let each tier downsample metrics independently.
  Warn when eviction or disk loss would permanently reduce resolution.
- Use the coarsest resolution that satisfies each query. Prefer local data
  when both qualify. Report missing data and unavailable detail. Use a
  structured JSON API with matching CLI flags. Leave scheduling and
  notifications to external tools. Defer graphics, SQL and PromQL.
- Compare native and Parquet formats for each signal. Include native library
  costs. Defer the choice of performance priorities until the measurements
  are reviewed. Prefer the simpler implementation when results are close.
