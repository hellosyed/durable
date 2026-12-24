# Changelog

Notable changes are listed here, in the style of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.1] - 2026-12-24

### Changed

- The module path is now `github.com/hellosyed/durable`. Version 0.1.0 can only be installed under the old one.

## [0.1.0] - 2026-12-23

### Added

- Workflows with journaled steps, retries, timeouts and input checks, a journaled clock, and replay after a crash.
- `NonDeterminismError` when a workflow no longer matches its journal.
- SQLite and Postgres stores with leases and epoch fencing, and a conformance suite for stores.
- Lease renewal, so many workers can share a store.
- `WithCodeVersion` and `WithCompatibleVersions`, which keep a run with workers whose code fits it.
- `durable.Go`, which runs steps at the same time and re-runs only the unfinished ones after a crash.
- `agentrun`, which runs the [harness](https://github.com/hellosyed/harness) agent loop durably.
- `Sleep`, `Await`, `Signal` and `Cancel`. A waiting run needs no worker.
- Approval of tool calls in `agentrun`.
- `durable signal`, `approve`, `reject` and `cancel`.
- `Snapshot` and `LatestSnapshot`, blobs for large outputs, and `IdempotencyKey`.
- `durable runs ls`, and `runs show`, which prints a run's journal and marks what was replayed.
- Examples and benchmarks.
- A torture test that puts agent runs through random crashes.
- Failpoints, and tests that crash a real process at each of them.

[Unreleased]: https://github.com/hellosyed/durable/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/hellosyed/durable/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/hellosyed/durable/releases/tag/v0.1.0
