# Ingest and search logs

Start one server with `just serve data`. Point an OTLP HTTP log exporter at
`http://127.0.0.1:4318/v1/logs`. The endpoint accepts binary Protobuf and
OTLP JSON. For gRPC, set `GS_GRPC_PORT=4317` before starting the server and
send to `127.0.0.1:4317`. Both transports support gzip. These examples use
the default unauthenticated loopback listener.

```sh
curl -fsS http://127.0.0.1:4318/v1/logs -H 'Content-Type: application/json' -d '{
  "resourceLogs": [{
    "resource": {"attributes": [{"key":"service.name","value":{"stringValue":"storage"}}]},
    "scopeLogs": [{
      "scope": {"name":"requests"},
      "logRecords": [{
        "timeUnixNano": "1700000000000000000",
        "severityNumber": 17,
        "severityText": "ERROR",
        "body": {"stringValue":"GET timed out"},
        "attributes": [{"key":"bucket","value":{"stringValue":"photos"}}],
        "traceId": "0123456789abcdef0123456789abcdef"
      }]
    }]
  }]
}'
build/gs-native logs --where resource.service.name=storage --min-severity 17 --contains 'timed out'
build/gs-native logs --trace-id 0123456789abcdef0123456789abcdef --stream
```

The equivalent structured query for the first search is

```sh
curl -fsS http://127.0.0.1:4318/query -H 'Content-Type: application/json' \
  -d '{"signal":"logs","where":{"resource.service.name":"storage"},"min_severity":17,"contains":"timed out"}'
```

- Queries default to metrics. Log results follow ingestion order. Use
  `--limit 0` for a count or `--stream` for paginated JSON lines.
- `--start` is inclusive and `--end` is exclusive in Unix nanoseconds.
  `time` uses the event timestamp or falls back to the observed timestamp.
  Records without either timestamp use zero. Use `--since 1h` for live data.
- `--where bucket=photos` matches record attributes. Use `resource.` and
  `scope.` for their respective attributes. Filters combine with AND.
- `--min-severity` accepts an OTLP severity number from 0 through 24.
  `--trace-id` takes 32 hexadecimal digits. `--contains` is a case-sensitive
  substring search within string bodies. Structured bodies retain their
  OTLP values. Log queries return records and counts without metric aggregates.
- A missing segment produces an incomplete query result. The CLI exits
  with code 2 on incomplete results.

See [operations](../docs/operations.md) for tokens, TLS and verification.
