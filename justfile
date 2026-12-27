set positional-arguments

default:
    @just --list

# Build the native server and CLI without Parquet.
build:
    just _run '_compile native' >&2

# Build the comparison executable with Arrow and Parquet.
comparison:
    just _run '_compile comparison' true >&2

# Install the Python tools used by examples, tests and benchmarks.
setup:
    #!/usr/bin/env bash
    set -eu
    if [[ ! -x .venv/bin/python ]]; then
        python3 -m venv .venv
    fi
    if [[ ! -f .venv/.ready || requirements-dev.txt -nt .venv/.ready ]]; then
        .venv/bin/python -m pip install -r requirements-dev.txt >&2
        touch .venv/.ready
    fi

# Run the Blood unit tests.
unit:
    just _run _unit

# Run Blood and integration tests on the native build.
test: build unit setup
    GS_TEST_NATIVE=1 just _run _integration

# Test both storage formats.
test-comparison: comparison unit setup
    just _run _integration

_integration:
    LD_LIBRARY_PATH="$(dirname "$(c++ -print-file-name=libstdc++.so)")" .venv/bin/python -m unittest discover -s tests

# Generate the OTLP types and lint the Blood code.
lint:
    just _run _schema
    blood lint

# Lint and test the native build.
check: lint test

# Start the native server with a dedicated data directory.
serve directory port="4318": build
    build/gs-native serve "$1" native "$2"

# Send synthetic S3 metrics to a running server.
send url="http://127.0.0.1:4318": setup
    .venv/bin/python -m examples.send "$1"

# Query a server with optional CLI filters.
query *args: build
    #!/usr/bin/env bash
    if (( $# == 0 )); then set -- http://127.0.0.1:4318; fi
    exec build/gs-native query "$@"

# Benchmark native storage with optional replay flags.
bench *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.compare "$@"

# Benchmark both formats with optional replay flags.
bench-comparison *flags: comparison setup
    .venv/bin/python -m benchmarks.compare "$@"

# Measure batch size, storage, recovery and query costs for both formats.
bench-paths *flags: comparison setup
    GS_TEST_NATIVE=0 .venv/bin/python -m benchmarks.paths "$@"

# Measure OTLP exports with persistent clients and durable acknowledgements.
bench-ingest *flags: build setup
    just _otlp ingest "$@"

# Correlate individual export latencies with WAL persistence time.
bench-latency *flags: build setup
    just _otlp latency "$@"

_otlp target *flags:
    #!/usr/bin/env bash
    set -eu
    lib=$(nix-shell --arg parquet false --run 'dirname "$(c++ -print-file-name=libstdc++.so)"')
    module=$1
    shift
    LD_LIBRARY_PATH="$lib" GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks."$module" "$@"

# Time local metrics queries with stable and changing series.
bench-queries *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.queries "$@"

# Compare stored bytes and aggregate queries before and after gauge compaction.
bench-retention *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.retention "$@"

# Measure native ingestion with and without a continuous reader.
bench-pressure *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.pressure "$@"

# Compare three sealing intervals at 32,768 points per second.
bench-intervals *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.intervals "$@"

# Sample resident memory and verify recovery during sustained series turnover.
bench-soak *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.soak "$@"

# Stress local and remote retention with concurrent scans and an S3 outage.
bench-stress *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.stress "$@"

# Measure native backpressure, publication retries and eviction.
bench-outage *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.outage "$@"

# Time in-memory Blood stages in a separate release executable.
bench-stages: comparison setup
    @just _run _stages true

_stages:
    #!/usr/bin/env bash
    set -euo pipefail
    dir=$(mktemp -d "$PWD/build/stages.XXXXXX")
    trap 'rm -rf "$dir"' EXIT
    mkdir "$dir"/{src,build}
    cp package.{blood,lock} "$dir/"
    cp src/*.blood "$dir/src/"
    cp benchmarks/stages.blood "$dir/src/main.blood"
    cp build/{gs.ld,gs.o,parquet.o} "$dir/build/"
    ln -s gs.ld "$dir/build/libgs.so"
    for i in 0 1; do
        .venv/bin/python -c "from benchmarks.compare import workload; import sys; sys.stdout.buffer.write(workload(0, 1536, $i))" > "$dir/$i.pb"
    done
    rpath=$(patchelf --print-rpath build/gs)
    cd "$dir"
    blood build --release --symbols -o build/stage >&2
    patchelf --set-rpath "$rpath" build/stage
    build/stage

# Serialize access to the shared libgs.so link across builds and tests.
_run task parquet="false":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p build
    if [[ ${GS_USE_NIX:-1} == 0 ]]; then
        read -ra recipe <<< "$1"
        exec flock build/.lock just "${recipe[@]}"
    fi
    exec flock build/.lock nix-shell --arg parquet "$2" --run "just $1"

_schema:
    #!/usr/bin/env bash
    set -euo pipefail
    for input in tools/schema/{main.blood,package.blood,package.lock} otel.sha256 justfile; do
        [[ "$input" -nt src/otel_generated.blood ]] || continue
        (
            cd build
            curl -fsSL --retry 3 https://codeload.github.com/open-telemetry/opentelemetry-proto/tar.gz/refs/tags/v1.10.0 -o otel.tar.gz
            sha256sum -c ../otel.sha256
            tar -xzf otel.tar.gz --strip-components=1 opentelemetry-proto-1.10.0/opentelemetry
        )
        cd tools/schema
        blood run -- opentelemetry/proto/{common/v1/common,resource/v1/resource,metrics/v1/metrics,collector/metrics/v1/metrics_service,logs/v1/logs,collector/logs/v1/logs_service,trace/v1/trace,collector/trace/v1/trace_service,profiles/v1development/profiles,collector/profiles/v1development/profiles_service}.proto
        break
    done

_bridge: _schema
    #!/usr/bin/env bash
    set -euo pipefail
    # Blood tests run in temporary directories with a clean library search path.
    for input in src/bridge.{c,h} justfile; do
        [[ "$input" -nt build/test-bridge.so ]] || continue
        "${CC:-cc}" -O2 -fPIC -shared src/bridge.c -o build/test-bridge.so \
            -Wl,-soname,"$PWD/build/test-bridge.so" $(pkg-config --cflags --libs libcurl)
        break
    done
    ln -sf test-bridge.so build/libgs.so

_unit: _bridge
    blood test

_compile variant: _bridge
    #!/usr/bin/env bash
    set -euo pipefail
    inputs=(package.blood package.lock src/*.blood build/test-bridge.so)
    target=build/gs-native
    if [[ "$1" == comparison ]]; then
        target=build/gs
        inputs+=(build/parquet.o)
        if [[ src/parquet.cpp -nt build/parquet.o || src/bridge.h -nt build/parquet.o || justfile -nt build/parquet.o ]]; then
            "${CXX:-c++}" -std=c++20 -O2 -Wall -Wextra $(pkg-config --cflags parquet arrow) -c src/parquet.cpp -o build/parquet.o
        fi
    fi
    rebuild=false
    for input in "${inputs[@]}"; do
        if [[ "$input" -nt "$target" ]]; then
            rebuild=true
            break
        fi
    done
    "$rebuild" || exit 0

    rpath=$(pkg-config --variable=libdir libcurl)
    libs=("$rpath/libcurl.so")
    flags=()
    if [[ "$1" == comparison ]]; then
        parquet=$(pkg-config --variable=libdir parquet)
        arrow=$(pkg-config --variable=libdir arrow)
        stdcpp=$("${CXX:-c++}" -print-file-name=libstdc++.so)
        libs=(build/parquet.o "$parquet/libparquet.so" "$arrow/libarrow.so" "$stdcpp" "${libs[@]}")
        flags=(-DWITH_PARQUET)
        rpath+=":$parquet:$arrow:$(dirname "$stdcpp")"
    fi
    "${CC:-cc}" -O2 -Wall "${flags[@]}" $(pkg-config --cflags libcurl) -c src/bridge.c -o "$target.o"

    # Link the adapters into the executable, then restore the test bridge.
    echo "INPUT ( $target.o ${libs[*]} )" > "$target.ld"
    trap 'ln -sf test-bridge.so build/libgs.so' EXIT
    ln -sf "${target##*/}.ld" build/libgs.so
    blood build --release -o "$target.tmp"
    patchelf --set-rpath "$rpath" "$target.tmp"
    mv "$target.tmp" "$target"

# Package the native Linux x86-64 executable with its runtime.
release: build
    just _run _release

_release:
    bash tools/release.sh

# Build the non-root image with a digest-pinned Distroless base.
image: release
    podman build --timestamp 0 --network=none --no-cache -f deploy/Containerfile -t localhost/goldensignals:local build/dist

# Test HTTPS and gRPC over TLS using an ephemeral certificate.
test-tls: build setup
    GS_TEST_NATIVE=1 nix-shell -p caddy openssl --run 'LD_LIBRARY_PATH="$(dirname "$(c++ -print-file-name=libstdc++.so)")" .venv/bin/python -m tests.tls'

# Isolate receiver CPU, warm catalog restart and S3 connection reuse.
bench-operations *flags: build setup
    just _otlp operations "$@"

# Compare native and Parquet log ingestion, storage and selective scans.
bench-logs *flags: comparison setup
    GS_TEST_NATIVE=0 .venv/bin/python -m benchmarks.logs "$@"

# Measure span ingestion, sealed bytes and trace queries.
bench-traces *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.traces "$@"

# Exercise mixed ingestion, recovery and S3 byte ranges against a local object fixture.
bench-history *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.history "$@"

# Stress concurrent metrics, logs and queries with high attribute cardinality.
bench-mixed *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.mixed "$@"

# Compare exports with no reader, a fixed time window and full history.
bench-isolation *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.isolation "$@"

# Compare sealed bytes per item against uncompressed OTLP payloads.
bench-storage *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.storage "$@"

# Time WAL recovery through the last durable metric and log segment.
bench-sealing *flags: build setup
    GS_TEST_NATIVE=1 .venv/bin/python -m benchmarks.sealing "$@"
