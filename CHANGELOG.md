# Changelog

Notable changes are listed here, in the style of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Workflows with journaled steps, retries, timeouts and input checks, a journaled clock, and replay after a crash.
- `NonDeterminismError` when a workflow no longer matches its journal.
- SQLite store with leases and epoch fencing.
- Failpoints, and tests that crash a real process at each of them.
