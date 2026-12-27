# Contributing to GoldenSignals

Use synthetic fixtures that anyone can reproduce. Keep private paths, endpoints,
telemetry and customer data out of code, tests, issue reports and benchmark
results. See [AGENTS.md](AGENTS.md).

Describe the behavior you changed and include a test that fails before the fix.
Follow the [build instructions](docs/guide.md), run `just check` and use
`just test-comparison` to test both formats. For performance changes, report the
workload, compiler and library versions, run order and raw measurements.
Keep both formats on the same input.
Check the [license](LICENSE) before contributing.
