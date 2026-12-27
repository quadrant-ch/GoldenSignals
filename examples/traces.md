# Ingest and search distributed traces

Send OTLP to `POST /v1/traces` over HTTP with binary Protobuf or JSON.
The optional gRPC listener accepts `opentelemetry.proto.collector.trace.v1.TraceService/Export`.
Both accept gzip. The commands below use the default local listener with
authentication disabled.

## Send a parent and a child

This synthetic S3 read spans two services. The parent took 80 ms. The child
reported an error after 60 ms.

```sh
curl -fsS http://127.0.0.1:4318/v1/traces -H 'Content-Type: application/json' -d '{
  "resourceSpans": [
    {
      "resource": {"attributes": [{"key":"service.name","value":{"stringValue":"storage"}}]},
      "scopeSpans": [{"spans": [{
        "traceId":"0123456789abcdef0123456789abcdef",
        "spanId":"0011223344556677",
        "name":"GetObject","kind":2,
        "startTimeUnixNano":"1700000000000000000",
        "endTimeUnixNano":"1700000000080000000",
        "attributes":[{"key":"bucket","value":{"stringValue":"photos"}}]
      }]}]
    },
    {
      "resource": {"attributes": [{"key":"service.name","value":{"stringValue":"archive"}}]},
      "scopeSpans": [{"spans": [{
        "traceId":"0123456789abcdef0123456789abcdef",
        "spanId":"8899aabbccddeeff","parentSpanId":"0011223344556677",
        "name":"ReadBlock","kind":2,
        "startTimeUnixNano":"1700000000010000000",
        "endTimeUnixNano":"1700000000070000000",
        "status":{"code":2,"message":"read timeout"}
      }]}]
    }
  ]
}'
```

## Follow a request

```sh
build/gs-native traces --trace-id 0123456789abcdef0123456789abcdef --stream
build/gs-native traces ReadBlock --where resource.service.name=archive --min-duration-ns 50000000 --status-code 2
build/gs-native logs --trace-id 0123456789abcdef0123456789abcdef
curl -fsS http://127.0.0.1:4318/query -H 'Content-Type: application/json' \
  -d '{"signal":"traces","trace_id":"0123456789abcdef0123456789abcdef","limit":0}'
```

The first command returns the two spans in ingestion order. Match a child's
`parentSpanId` to its parent's `spanId` within the same trace. To follow a
link, query its trace ID separately. Log correlation requires the log sender
to include the same trace ID. The example sends spans only.

| CLI | JSON | Meaning |
| --- | --- | --- |
| `traces NAME` | `name` | Exact span name |
| `--trace-id HEX` | `trace_id` | Exact 32-digit hexadecimal trace ID |
| `--where KEY=VALUE` | `where` | Match span attributes or use `resource.` and `scope.` prefixes |
| `--min-duration-ns N` | `min_duration_ns` | Inclusive minimum in nanoseconds |
| `--status-code N` | `status_code` | 0 unset, 1 OK, 2 error |
| `--start N`, `--end N` | `start`, `end` | Start time of each span in Unix nanoseconds, inclusive start and exclusive end |
| `--limit 0` | `limit: 0` | Count matching spans without returning rows |

A result counts spans. A trace can cross services, exports and segments.
`complete` describes the scan of available storage. It cannot establish that
all participants exported their spans. Use `--stream` for results larger
than the default 100 rows. Span results include `time` and `duration_ns`
as numbers, the original timestamps as decimal strings, status, events,
links and attributes. A missing status is returned as code 0.

Trace IDs must be 16 bytes and span IDs 8 bytes. All-zero IDs are invalid. Omit the
parent ID on a root span. IDs in JSON use hex, including parent and link IDs.
Use a positive start timestamp and an end at or after the start. An invalid
span rejects the entire export.
