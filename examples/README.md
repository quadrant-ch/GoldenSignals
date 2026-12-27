# Query synthetic S3 metrics

Follow the [quick start](../README.md) and run `just send` once. The fixture
uses fixed timestamps for repeatable tests. Omit `--since` for this data.

```sh
gs=build/gs-native
"$gs" metrics
"$gs" attributes storage.requests
"$gs" metrics storage.requests --rate --group-by operation
"$gs" metrics storage.duration --p99 --group-by bucket --step 1m
"$gs" metrics storage.bytes --max --where operation=GET --group-by bucket
"$gs" metrics storage.bytes --stream --limit 50
```

The CLI defaults to `http://127.0.0.1:4318`. Use `--url URL` for another
server. The original `query URL` command accepts the same filters and operations.

```sh
url=http://127.0.0.1:4318
build/gs-native query "$url" --name storage.requests --limit 2
curl -fsS "$url/query" -H 'Content-Type: application/json' \
  -d '{"name":"storage.duration","op":"p99","where":{"resource.service.name":"storage"},"group_by":"bucket","step":60000000000}'
```

## Select points

Send a JSON object to `POST /query`. By default, `op` is `raw`. An empty
object matches every point. `name` matches an exact metric name. `start`
is inclusive and `end` exclusive, both in Unix nanoseconds. For live data,
`--since 1h` sets the start relative to the CLI clock. Durations for
`--since` and `--step` accept integer seconds, minutes, hours or days
(`s`, `m`, `h`, `d`) or bare nanoseconds.

Every key in `where` must match. Supply strings, including for numeric and
boolean values. Repeat `--where KEY=VALUE` for up to 16 distinct keys.
Use the point attribute name directly, or prefix a resource or scope
attribute with `resource.` or `scope.`. Discovery operations `metrics` and
`attributes` list distinct name/type/unit combinations and attribute keys
seen in the selection.

## Aggregate a named metric

Use `group_by` for one attribute. Missing values make a separate `null`
group. A positive `step` in nanoseconds divides time into fixed windows
aligned to the Unix epoch. The output `time` is the window start. Empty
windows are omitted. Results follow first encounter order.

- `sum`, `avg`, `min` and `max` operate on numeric samples using double
  precision. Summing a gauge over time adds every observation. For a current
  storage total, select a single collection interval.
- `rate` sums per-series rates per second for monotonic sums. Cumulative
  counters use consecutive selected samples. A decrease or changed start
  time counts as a reset and contributes the new value. The interval belongs
  to the window of its ending sample. Delta counters use the reported
  intervals and require nonzero start times. Samples must arrive in strictly
  increasing time order per series. A group with no measurable interval
  returns `null`. Series identity uses the stored descriptor, so keep
  attribute order stable across exports.
- `p1` through `p100` estimate percentiles from explicit histograms with
  matching bounds. Delta points contribute their bucket counts. Cumulative
  points contribute the latest snapshot per series in the window, including
  observations before the window. The estimate interpolates within a bucket,
  using zero below a positive first bound and clamping unbounded tails to
  the nearest finite bound. An empty histogram returns `null`.
  Exponential histograms use logarithmic interpolation, return zero
  for the zero bucket and merge at the coarsest input scale. Inputs must
  share their zero threshold. Explicit and exponential layouts cannot mix.

## Read results safely

`count` counts matching input points. `limit` caps output rows (default 100,
maximum 10,000). Use `limit: 0` for a raw count. Check `truncated` before
using a result that needs all groups.

`--stream` prints raw points as newline-delimited JSON followed by a status
record with `complete` and the total count. HTTP clients can set `page` to
`true` (default page size 1,000) and pass each `next` array back unchanged
as `cursor` with the same query until `next` is absent. Counts are per page.
A final page can be empty. The cursor excludes later appends. It does not
pin files against expiry between requests.

The CLI exits with 0 for success, 2 for incomplete data and 1 for a request
or transport error. Check `complete` on every response. Raw queries list
unreadable segment IDs in `missing`. Aggregations discard the result if an
input is missing, the metric is incompatible or a resource limit is hit.
In that case, inspect `error` and narrow the query. Never treat a failed
query as zero traffic.

## Inspect richer OTLP data

To send a summary to the HTTP receiver, use

```sh
curl -fsS http://127.0.0.1:4318/v1/metrics -H 'Content-Type: application/json' \
  -d '{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"storage.size","summary":{"dataPoints":[{"timeUnixNano":"1700000000000000000","count":"2","sum":10,"quantileValues":[{"quantile":0.5,"value":5}]}]}}]}]}]}'
build/gs-native metrics storage.size
```

Raw rows expose metric descriptions and metadata when supplied. Scalar
flags and exemplars appear on the row. Histogram flags and exemplars appear
inside `value`. New exemplars use hexadecimal trace and span IDs. Earlier
histogram payloads keep the Base64 IDs already stored. No-recorded-value
markers remain visible in raw results and do not contribute to aggregation.
Non-finite samples return the strings `NaN`, `Infinity` or `-Infinity`.

For `summary`, inspect the reported quantiles directly. For
`exponentialHistogram`, inspect the scale, zero count and positive and
negative buckets. Both support exact filters and discovery. Asking for a
percentile on a summary returns an incomplete result with an error.
