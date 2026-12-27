# GoldenSignals

[![Version](https://img.shields.io/github/v/tag/quadrant-ch/GoldenSignals?sort=semver&label=version)](https://github.com/quadrant-ch/GoldenSignals/tags)
[![CI](https://github.com/quadrant-ch/GoldenSignals/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/quadrant-ch/GoldenSignals/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Elastic_2.0-blue)](LICENSE)

GoldenSignals is a single-process OpenTelemetry backend for metrics, logs, traces and profiles written in
[Blood](https://github.com/anomalyco/blood). Ingest OTLP over HTTP or gRPC,
keep recent data on local disk and optionally store history in S3.
Query both tiers through the same CLI or HTTP API.

**Experimental.** Use disposable data. Storage formats may change.
The server listens on loopback with authentication disabled by default.

## Quick start

On Linux with Blood 0.0.25, just, Nix and Python 3.12 or newer, run

```sh
blood pkg fetch
(cd tools/schema && blood pkg fetch)
just serve "$(mktemp -d)"
```

In another terminal, send synthetic S3 metrics and query them.

```sh
just send
just query http://127.0.0.1:4318 --limit 0
```

## Documentation

- [Build, settings and benchmarks](docs/guide.md)
- [Metric queries](examples/README.md) · [Log search](examples/logs.md) · [Distributed traces](examples/traces.md)
- [Profiles and correlation](examples/profiles.md)
- [Containers, authentication and TLS](docs/operations.md)
- [Architecture](docs/architecture.md) · [Contributing](CONTRIBUTING.md)

## License

Copyright © 2026 Quadrant Systems. GoldenSignals is available under the
[Elastic License 2.0](LICENSE). The license restricts offering substantial
functionality to third parties as a hosted or managed service.
