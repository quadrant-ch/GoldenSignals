# GoldenSignals architecture

One process owns a local directory and, optionally, a dedicated S3 prefix.
All readers of an instance see the same data. The prototype ingests, stores and queries metrics, logs, traces and profiles. The [design decisions](decisions/README.md) describe
the wider release.

## Signals and shared limits

Metrics keep the original paths. Logs use `logs/`, traces use `traces/` and profiles use `profiles/` under the same local
directory and S3 prefix. Each store has its own WAL, manifest sequence,
publication markers, retention and bounded workers. A mode marker identifies
each store so recovery chooses the correct Protobuf decoder. A single
scan slot bounds query concurrency across all signals. Admission reserves
bytes against one atomic disk counter before WAL sync or compaction, then
reconciles the actual size on catalog return. If the writer needs space,
it tries the other catalogs without waiting for their locks. A busy peer can
cause a retryable rejection. Each tier can expire each signal independently.
Only metrics use downsampling and segment merging.

## How an export reaches a query

1. HTTP accepts OTLP JSON or binary Protobuf at `POST /v1/metrics`,
   `POST /v1/logs`, `POST /v1/traces` and `POST /v1development/profiles` (alias `/v1/profiles`).
   Optional gRPC accepts unary MetricsService, LogsService, TraceService and ProfilesService Export calls over plaintext
   HTTP/2. Both transports accept identity and gzip. HTTP caps input and
   decompressed bodies at 4 MiB. All paths validate the binary Protobuf
   request before logging it and enforce a 4 MiB message limit.
2. Each signal’s writer drains up to four waiting requests per commit. Each
   request has its own length and checksum. The first write installs a new
   WAL file atomically and syncs its directory. Subsequent writes append to
   the same file and sync it before replying to the group. A lone request
   incurs no intentional wait for peers. Retrying a lost response can
   duplicate a batch.
3. The WAL holds uncompressed Protobuf. One WAL becomes one compressed
   segment. Native storage separates numeric columns, XORs successive
   times and values, and uses Blood's Zstandard encoder. The dictionary
   and log or span payloads use separate Zstandard frames so a label count can
   skip the bodies. S3 receives the same sealed bytes as local storage.
   Local-only mode rotates at 16 requests or a 512 KiB WAL target.
   S3 mode groups up to 64 requests before publication, targeting 1 MiB
   for metrics and logs and 2 MiB for traces, including frame headers.
   Both modes rotate when the oldest group reaches `GS_SEAL_MS` (default
   100 ms) or another group would exceed 64 MiB of decoded weight.
   Grouping happens before upload and never rewrites published history.
   An individual larger request gets its own segment. The timer starts before the first
   sync. Scheduling and disk stalls can delay sealing. The sealer merges
   series dictionaries and remaps histogram references, writes the segment
   and manifest durably, then removes the WAL. Recent queries can read
   acknowledged data before sealing.
4. In S3 mode a separate worker uploads the segment, its manifest and finally
   the highest contiguous published ID for up to eight ready segments in an object named `HEAD`. The local
   publication marker advances after the last upload. A failed upload retries
   the same ID. Only published data can leave local storage in this mode.
5. Blood skips segments outside the requested interval. The query reads the
   remaining segments locally when present and otherwise uses S3.
   Blood filters the decoded rows by time and selected series. One
   scan can run at a time. Another receives HTTP 503. The CLI uses the same
   query API as other clients.

A restart with an intact disk can replay the WAL. Losing that disk can lose
unpublished samples. An empty replacement directory reads the remote head and
fetches each published manifest by number. It fetches segment bodies on demand.
Recovery reads the optional `FLOOR` marker and requires continuous history
above it through `HEAD`. External lifecycle deletion can break that assumption.

## Trace segments

New native trace segments use `GT01`. Within a scope, spans with the same
name share a header. Each payload has a 16-byte trace ID, a byte holding
the span kind and status code, and two 8-byte IDs for the span and parent.
A zero parent marks a root. The numeric columns store the start time and
duration. The reader reconstructs the end timestamp and default empty
fields when it returns a span.

Separate Zstandard frames hold the dictionary, status and kind, trace IDs,
span IDs with optional details, and numeric columns. After checking the
segment checksum, the reader can count status codes or match full trace
IDs without parsing events or links. Time bounds, attributes and names
can require more columns.

The reader also accepts the original `GS02` segments with `GL01` span
payloads. Older executables cannot read new trace segments. Back up the
store before upgrading if a rollback is required.

## S3 queries

For log and trace segments with trace IDs, the manifest contains a
checksummed Bloom filter over the original 16-byte IDs. Six probes use
about ten bits per run of identical IDs, capped at 32 KiB before Base64
encoding. A negative result rules out a remote segment. A positive result
still needs an exact ID comparison. The filter can produce false positives,
especially after reaching the size cap. The catalog decodes and verifies each
filter when installing its manifest. It retains packed bits up to the configured per-signal budget. Older
filters are loaded from local manifests on demand. A scan probes relevant remote filters while taking a
snapshot and copies only the result. A damaged filter marks an affected
ID lookup incomplete. A legacy manifest without a filter still uses
exact matching. Memory grows with the number and size of retained filters.

New native manifests include offsets, lengths and checksums of the
compressed numeric frame and, for spans, the status and trace ID frames.
Filtered counts can use signed byte ranges for time, severity, duration,
status and trace ID. A combined status and ID predicate reads the adjacent
frames together. A time or duration constraint can add one numeric read.
A server returning the full object instead of the requested range still
works after a full checksum check. Row queries, label filters, unfiltered
counts, older manifests, rollups and Parquet use full segment reads for
candidate objects.

A query verifies the frames it reads. A failed or corrupt required read
reports an incomplete result. Skipped objects and unrelated frames are
outside that check. Use `gs verify` to validate entire segments, recompute
the indexes and compare local and remote manifests.

## Retention and compaction

The [settings](guide.md#settings) use seconds since sealing, independent
of the timestamp in each OTLP point. A missing seal time in a legacy store
falls back to local file modification time or manifest discovery time.
Zero local retention allows immediate eviction after publication in S3
mode. Zero remote retention keeps published history indefinitely.

One optional background task checks eligible segments. New writes still
use the same WAL and sealing path. In S3 mode both tiers wait for initial
publication. Each tier can replace its raw object once. The worker writes
a checksummed replacement under a separate key, commits the manifest and
then reclaims the old body. Local rewrites reserve space for their output.
Unpublished segments remain protected. Remote expiry checks up to 32
consecutive published segments against their individual deadlines. It stops
at the first ineligible ID and commits the highest expired ID to `FLOOR`.
A small local journal records the range and which raw objects the worker
already deleted. If a crash or lost reply leaves the local marker behind,
the worker checks the remote marker before finishing the switch. It waits
for a running scan to finish before removing catalog entries. It can then
delete retired objects while newer scans run. The journal stays on disk
until cleanup succeeds. A retained local copy survives
remote expiry until its own deadline. A fresh recovery only sees published,
unexpired history. Buckets with versioning may retain older versions.

Within each segment the worker combines finite, unannotated gauge values
by series and epoch-aligned interval. It keeps count, sum, minimum, maximum
and the observed time span. Sums use floating-point arithmetic. Singletons,
flags and exemplars keep their original rows. Monotonic counters with
known start times keep endpoints and restart at resets or delta gaps.
Cumulative histograms retain the latest snapshot per interval. Compatible
explicit and exponential delta histograms merge contiguous counts. Different
bucket layouts retain their original rows.
An out-of-order series can contribute multiple summaries to one interval.
The query merges these and weights averages by the original sample count.
A rewrite skips inputs above 131,072 rows or outputs that fail to save space.

In local-only mode, optional group compaction joins up to 16 consecutive
raw segments in ID order. Groups are bounded to 65,536 rows, 1 MiB of
stored input and an estimated 64 MiB expanded. Incomplete groups wait for
more segments. A group inherits its newest seal time, so older points can
remain longer. The newest manifest records the IDs it replaces. Recovery
can finish cleanup without replaying duplicate rows. Already rewritten
segments are skipped on later policy changes. Active scans can delay
cleanup. Restart a paginated query if compaction invalidates its cursor.

Queries prefer local data when it meets the request. A finer step or raw
request can use S3 if local samples were reduced. If a query boundary or
step cuts through a summary and finer input is unavailable, the response
is incomplete. A raw query that encounters summaries returns their
statistics in `value`, sets `detail_lost` and reports `complete: false`.
Raw streaming requires original data. `resolution_ns` reports the coarsest
summary interval read. The CLI exits with code 2 on incomplete results.
The status endpoint counts rewrites in `compacted` and failed maintenance
attempts in `maintenance_errors`. The `expired_through` field is the
remote expiry watermark.

## Implementation boundary

The program starts in Blood. The HTTP package runs four loopback listeners
on one port. Each listener runs a reactor. It checks query credentials
before submitting work to a single shared Blood task. The scan permit is
acquired before handoff so a competing scan gets a retryable 503 immediately.
Each reactor has a bounded completion queue and a wake handle. An export on
another connection can proceed during a slow scan, including on the same
listener. HTTP/1.1 responses on one connection remain ordered. Blood tasks
also seal batches and publish objects in the background.

A channel with room for one catalog gives one worker at a time access to its
entries. A query captures the current tail and copies up to 1,024 entries
at a time, releasing the catalog before reading data. If a WAL file disappears during sealing, the query reads the committed
manifest and segment for that ID. It limits the result to the row count
visible when it took the snapshot. A read of an active WAL only covers
the acknowledged byte prefix. A filtered scan processes one live request
at a time without building a second merged dictionary.

During sealing, a hash table maps series fingerprints to candidate IDs.
The writer compares the full descriptor before sharing an ID, so collisions
cannot merge different series. Each descriptor lives in the dictionary
once in the common case. Each sealing task reuses its own Zstandard
workspace, dictionary, numeric buffer and compressed output across segments.
Frames remain independently decodable. The task discards its workspace if
the combined dictionary, numeric and output lengths exceed 4 MiB.

A signal can prepare two segments concurrently when two closed WALs are
available and each is at most 1 MiB. Larger WALs and lone requests seal
serially. The coordinator never waits for a second WAL to fill. A helper
can write the second segment early, but only the coordinator commits
manifests, in WAL order. A segment without a manifest is replaced from its
WAL after restart. After durable manifest writes, the coordinator removes
the corresponding WALs and syncs the directory once before updating the
catalog. If the helper fails, the first segment can still commit and the
failed WAL stays on disk. S3 publication follows the committed prefix.

In local-only mode a running scan defers expiry to protect its snapshot.
Each sweep removes all expired manifests and syncs the directory before
removing their segments and syncing the directory again. Evicting local
copies backed by S3 keeps their manifests and shares a directory sync
across the sweep.

Each new WAL frame has three little-endian 64-bit words before its OTLP
bytes. The first contains a zero byte, the ASCII bytes `GS1` and a 32-bit
length. The second repeats the length. The third holds XXH64 of the body
seeded by its length. The zero byte distinguishes frames from older raw
Protobuf WALs. Recovery ignores a short trailing append after a complete
frame. A bad complete frame stops sealing and preserves the file. A
committed manifest and segment take precedence over a leftover WAL.

New manifests include XXH64 of the compressed segment seeded by its point
count. A query verifies the bytes before trusting the count for a fully
covered interval without a name filter or more rows to return. A partial time window
can count point timestamps without reconstructing the dictionary.
Older manifests still use the full decoder. These checks detect accidental
corruption and assume a trusted storage location.

The Blood schema tool generates both the OTLP types and JSON field map
from the pinned schemas. The JSON reader handles lower camel case keys,
integer enums, decimal strings for 64-bit integers, hexadecimal exemplar
IDs and Base64 byte attributes. Unknown keys are ignored. The reader
transcodes in one pass into a Protobuf buffer before validation, keeping replay independent of
the transport. HTTP transfers ownership of converted or inflated buffers
to the write queue. Plain Protobuf needs one copy from the HTTP request.

The gRPC listener runs eight connection workers. Each buffers up to 8 MiB
of pending unary messages, checks request cardinality at half-close and
waits for the same writer acknowledgement as HTTP. A slow sync can delay
other calls on that connection. Capacity failures return Unavailable on
gRPC and HTTP 503 with Retry-After on HTTP.
Blood also implements request validation, signal mapping, the CLI, query
selection, WAL recovery, eviction and publication ordering. New files use atomic
replacement with file and directory syncs.

Recovery inventories the locked directory once. It groups WALs, manifests,
segments and summaries by ID in a temporary map. Published manifests missing
from the directory are fetched from S3 before replay. The map adds startup
memory proportional to the number of IDs and is released after recovery.

A C adapter calls libcurl for S3 signing, transfers and CLI requests. It keeps
one idle S3 reader and one idle writer. A transfer takes exclusive ownership
of a handle and resets request options before returning it. Concurrent requests
can open another connection. CLI calls always use a separate handle. The
adapter also reports process CPU time and transfers buffer ownership to Blood. Only the
comparison executable uses C++. Its adapter passes rows and compressed
metadata to and from the Arrow Parquet library. Blood 0.0.25 ships a Parquet
reader. The comparison also needs a writer.

## Reading high-cardinality data

Log segments use the same four columns for attribute ID, effective time,
record index and severity. The `GL01` dictionary puts resource and scope
headers and deduplicated record attributes in one Zstandard frame. A second
frame holds length-prefixed JSON record payloads. Severity counts read only
the numeric columns. Attribute counts skip the payload frame. Trace ID
searches check the decompressed bytes for the ID before allocating records,
then verify the exact field on candidate rows. All sealed reads still verify
the segment checksum.

New trace segments use `GT01`. Legacy trace segments use `GL01`. The four columns hold
attribute ID, span start time, record index and duration in nanoseconds.
The header includes the span name and scope. Together the columns and payload preserve IDs,
kind, flags, trace state, timestamps, status, events, links and drop counts.
Each span is independently searchable, including spans that arrive before
their parent. A trace lookup matches the span's own trace ID. It never
includes an unrelated span because one of its links mentions that ID.
Time filters and segment pruning use span start time. Trace results follow
ingestion order and may contain multiple exports of the same span.

A metric header holds the resource, scope, metric name, unit, type and
aggregation settings. Series with a common header store only their point
attributes and a header ID. The writer charges the expanded size against
the ingestion budget. Counter queries intern the headers across segments
and use the exact attribute bytes within each header to identify a series.
The input attribute order must remain stable. A counter keeps a compact
running state separate from the output groups and histogram buckets.

Profiles use `GP01` with the common header and series layout. After the
series strings, a little-endian 32-bit dictionary count precedes the
length-prefixed Base64 dictionaries. Each header has a 32-bit dictionary
ID. The profile payloads follow the IDs. This layout uses the development
profile schema from opentelemetry-proto v1.10.0.

The compressed `GD02` dictionary starts with three little-endian 32-bit
counts for headers, series and histogram payloads. The headers come first,
then a 32-bit header ID per series, one attribute array per series and the
histogram payloads. Each JSON string has a 32-bit byte length. If attributes
and histograms occupy at least 64 KiB, they go in a second Zstandard frame.
A named count or unfiltered metric listing skips that frame. A named
aggregation skips allocating attributes belonging to other metrics.

Structured payloads share an index space for explicit histograms,
exponential histograms and summaries. A segment with scalar flags or
exemplars uses `GD03`, which appends a sparse JSON annotation array
indexed by row. This keeps per-sample annotations outside series identity
and leaves the original encoding intact for ordinary samples.

Native `GS02` segments store the compressed dictionary length in four
little-endian bytes after the magic. The dictionary precedes the compressed
columns. Parquet stores the same dictionary in file metadata. Readers still
accept native `GS01` and legacy JSON dictionaries in both formats. Old
segments stay in place and remain readable through whole-object GETs.

Both writers use four columns for series ID, timestamp, value bits and start
time. A compressed dictionary stores series descriptors and explicit histogram
payloads. A histogram value indexes that payload array. The native writer
uses little-endian columns with XOR against the preceding point for both times
and the value. Parquet uses required INT64 columns and stores the dictionary
in file metadata. Blood's Zstandard implementation compresses the dictionary
for both formats and the columns for native segments. Arrow uses Zstandard
level 3 for Parquet columns. The reader needs the GoldenSignals dictionary
to interpret those columns.

## Current limits

- Summaries support storage, raw retrieval, filtering and discovery.
  Percentiles accept explicit or exponential histograms. Non-finite numeric samples are preserved for raw reads and
  make numeric aggregations incomplete. Requests succeed or fail as a unit.
- By default up to 8 MiB of estimated parsed data per signal can wait for the sealer. A cache
  miss or restart falls back to WAL replay. The estimate includes point
  data, series and histogram strings and allowances for their headers.
  Requests that expand beyond 64 MiB by this estimate are rejected as
  invalid. Segment rotation also respects that limit.
- Each writer can queue four requests. At 256 unsealed files or when the
  next group would exceed 32 MiB of pending WAL data, it returns a
  retryable 503 until sealing catches up.
- Local expiry uses time since sealing. The admission budget counts logical
  data and manifest bytes. It cannot impose a physical filesystem quota.
  At capacity, the server first tries to evict published data, then returns a
  retryable 503 if the WAL would exceed the budget.
- Each query accepts up to 16 KiB of JSON. A scan has a five-second
  cooperative deadline, an estimated 16 MiB of aggregation state, up to
  65,536 state entries and 8 MiB of serialized row data. S3 reads use
  the remaining scan time as their transfer timeout. Local file reads and
  decoding can still outlast the deadline. The limits exclude the
  live catalog, segment decoding, temporary allocations and HTTP buffers.
  One active scan leaves worker slots available without reserving CPU or
  setting a process-wide memory ceiling.
- An instance must own its prefix exclusively. Recovery fetches one manifest per
  segment. Do not use this prototype as a production archive.
