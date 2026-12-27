# Running GoldenSignals

GoldenSignals serves metrics, logs, traces and profiles on IPv4 loopback. The default configuration trusts
every local client. Use a dedicated data directory and a single writer per S3
prefix. Storage formats are experimental.

## Configure the server

From the source tree, run the following once in a directory without existing
secrets. Keep the two files outside the data directory.

```sh
just build
umask 077
mkdir secrets
openssl rand -hex 32 > secrets/ingest
openssl rand -hex 32 > secrets/query
export GS_CONFIG=examples/config.json
build/gs-native check-config
build/gs-native serve data native 4318
```

The example enables gRPC on 4317 and sets a 1 GiB local budget. The file
accepts the [server settings](guide.md#settings) as a JSON object up to 64 KiB.
Use unsigned integers for numeric settings and strings for paths and the S3 URL.
Set AWS credentials and region in the environment. Paths resolve from the
working directory. Environment variables override JSON. Unknown or duplicate
file keys fail startup. The check reads token files and validates settings
without opening the store, binding ports or testing S3 connectivity.

Configure both token files together. Each must contain a different token of
32 to 1,024 printable ASCII characters without spaces. The server trims
surrounding whitespace and loads the files once. Restart to rotate tokens.
All readers share one view of the data.

- Send the ingestion credential as `Authorization: Bearer TOKEN` on
  `POST /v1/metrics`, `POST /v1/logs`, `POST /v1/traces` and `POST /v1development/profiles` (alias `/v1/profiles`) or as lowercase `authorization` gRPC metadata.
- Use the query credential for `POST /query`, `GET /status`,
  `GET /status/logs`, `GET /status/traces`, `GET /status/profiles` and `GET /metrics`.
  The CLI reads only the query token. A separate shell can run
  `GS_QUERY_TOKEN_FILE=secrets/query build/gs-native query http://127.0.0.1:4318`.
  With a token the CLI requires HTTPS or a literal HTTP loopback endpoint
  of the form shown here.
- `GET /healthz` and `GET /readyz` are public. Both return an empty JSON object.
  Readiness returns 503 on a storage failure or when pending work or disk
  reservations exhaust the admission budget. A particular export can still
  exceed the remaining space. S3 downtime alone does not stop local writes.

The Prometheus text endpoint reports accepted batches, WAL commits and timing,
pending work, logical disk use, maintenance, CPU time and peak resident memory.
Process counters reset on restart. Check publication progress with `/status`
for metrics, `/status/logs` for logs, `/status/traces` for traces and `/status/profiles` for profiles. On
`/metrics`, `gs_local_bytes` includes all four stores and in-flight
reservations. The `gs_logs_`, `gs_traces_` and `gs_profiles_` series report accepted batches,
pending segments and local bytes. Other WAL and batch counters describe metrics.

Reserve the `logs/`, `traces/` and `profiles/` subdirectories and S3 subprefixes for
GoldenSignals. The server initializes any missing catalogs at startup.
In S3 mode this needs access to the bucket. Keep all subdirectories together
when moving a store. The verifier checks each catalog present on disk.

## TLS

The optional Caddyfile terminates HTTPS and gRPC over TLS in a separate
process on the same host. Keep direct traffic on trusted loopback. Enable both
tokens first. The example expects HTTP on 4318 and gRPC on 4317. Start Caddy
with a certificate chain and key for the chosen host.

```sh
GS_TLS_CERT=certs/server.pem GS_TLS_KEY=certs/server.key \
  GS_TLS_HOST=localhost caddy run --config deploy/Caddyfile
```

The default TLS listener is `127.0.0.1:8443`. Set `GS_TLS_BIND`, `GS_TLS_PORT`
and `GS_TLS_HOST` explicitly for a different interface, port or certificate
name. Set `GS_HTTP_PORT` and `GS_GRPC_PORT` in Caddy's environment if the
upstreams change. Caddy does not read the server JSON. For a private CA set
`SSL_CERT_FILE` to a PEM trust bundle for CLI and S3 requests.
Run `just test-tls` for an end-to-end test with a temporary certificate.
Run `just bench-ingest --auth --clients 8` to measure direct authenticated
exports without the proxy.

## Stop and verify

SIGINT and SIGTERM stop accepting new work. HTTP connections get a two-second
drain window. The server requests an immediate seal and waits up to five
seconds for pending segments. Active I/O can extend shutdown. Senders should
retry interrupted requests. Acknowledgements require local WAL sync. Shutdown
does not wait for all uploads. Keep the disk across restarts.

Stop the writer and run `build/gs-native verify data` with the same storage
settings. Verification takes the directory lock and reads WAL frames, manifests,
checksums, row references and time bounds. It downloads published manifests and
active segments from S3, which can incur read and transfer charges. It checks
one segment at a time and makes no repairs. A torn WAL tail, legacy segment
without a checksum, mismatched publication markers or unavailable object can
fail verification. Exit status 1 means verification could not complete.
Keep a copy before attempting recovery. A local-only store has no independent
inventory to detect the loss of both a segment and its manifest.

## Published images

GitHub Actions runs the native checks and builds a Linux amd64 image on
pull requests, pushes to `main` and version tag pushes. On a tag such as
`v1.2.3`, a separate job publishes the tested image to
`ghcr.io/quadrant-ch/goldensignals:v1.2.3`. The job also publishes `1.2.3`. Only the highest stable Git tag updates
`latest`. The job checks for existing version tags before pushing. Prereleases such as
`v1.2.3-rc.1` publish both version forms without updating `latest`. The release tag must match `v` followed by the output of `gs --version`. Pin a version or digest for deployments.

The publish job uses the repository's GitHub token with package write
permission. After the first push, check the package visibility in GitHub
Packages before announcing anonymous pulls. To use a published image,
replace `localhost/goldensignals:local` below with the registry reference.

## Local distribution builds

`just release` creates `build/goldensignals-linux-amd64.tar.gz` and a SHA-256
file. Unpack the archive and use `./gs` in place of `build/gs-native`. Keep the
launcher, executable, shared libraries and CA bundle together. The archive
includes the Caddyfile. Build inputs depend on the local Blood and nixpkgs
versions. The bundled runtime libraries retain their own licenses. Review
their redistribution requirements before publishing.

`just image` builds `localhost/goldensignals:local` with Podman. The image
runs as UID 65532 and stores data in `/data`. The first build pulls the
digest-pinned Linux amd64 image for `gcr.io/distroless/static-debian13:nonroot`.
Distroless supplies the CA bundle, user database and time zone data.
GoldenSignals is dynamically linked and uses the release's own loader,
glibc and libcurl dependencies. This avoids a second C runtime in the image.
The standalone archive still includes its own CA bundle and shell launcher.

To persist data with rootless Podman on Linux, run as the host user with
a dedicated writable directory.

```sh
mkdir -p data
podman run --rm --network=host --userns=keep-id --user "$(id -u):$(id -g)" \
  -v "$PWD/data:/data" localhost/goldensignals:local
```

Host networking makes the loopback service available to local users. For
authentication, mount both token files read-only and set their paths inside
the container. The image includes only the native format and no shell.
