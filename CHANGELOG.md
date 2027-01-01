# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.10.0, sdk/go 0.2.0] - 2027-01-01

Released as `v0.10.0` and `sdk/go/v0.2.0`.

### Added

- `POST /v1/jobs` takes an optional `user`, the caller's opaque ID of an end user. Fleet names it to the model gateway as `X-Weir-End-User` with every request of that job, and `X-Weir-Resource: sandbox`, so that Weir counts usage by user and a `resources:<application>` budget limits each of them. It is part of the idempotency fingerprint, is not stored or logged, and needs a configured gateway address. Jobs without it behave as before.
- sdk/go: `Jobs.CreateFor` submits a job for an end user.

## [0.9.0] - 2026-12-31

Released as `v0.9.0`.

### Security

- With keel v0.9.0, agents run a shell command without approval only if it is a plain line that keel knows to read alone, and their other tools hold tighter limits. See keel's changelog. Commands that ran by themselves before, such as loops or `LANG=C ls`, may now ask.

### Dependencies

- Requires `keel v0.9.0`, `atoll/tools v0.2.0` and `loom v0.8.0`.

## [0.8.0] - 2026-12-31

Released as `v0.8.0`.

### Dependencies

- Require `atoll/sdk v0.4.0`, `crew v0.6.3`, `keel v0.8.1`, `ward/sdk v0.15.0`.

### Added

- Restart agents that should run after a coordinator restart, a lost worker or an unexpected exit, with bounded concurrency and backoff. An agent that fails 8 times in a row waits for an operator. Interrupted runs are never repeated. Agents report `desired` and `recovery`. Agents that existed before the upgrade count as stopped.
- Continue unfinished batches after a restart, and list the agents that a canceled or interrupted batch did not reach as `skipped`.

### Changed

- Exit with status 1 after losing the PostgreSQL ownership lock, once local agents have stopped. Run Fleet under a supervisor that restarts it. Stop and abort stay available until then.
- `controlPlane.epoch` grows with each ownership. Task history writes are refused once another coordinator has taken over.
- An orderly shutdown leaves an unfinished batch to the next start instead of marking it `interrupted`.

### Fixed

- One failed exchange no longer ends a remote agent. Workers repeat a report within the lease, without losing or repeating events and input, and the coordinator answers 503 instead of 409 when it cannot read a command. Both sides need this version. With an older peer the previous behaviour applies.
- An agent is not started elsewhere while a worker that is out of reach may still run it.
- A slow database no longer blocks exchanges, reads and other operations while an agent is placed or saved.
- A panic in a shared run on Fleet's side fails that run only. Keel v0.8.1 does the same for the runs of its sessions.

## [sdk 0.1.0] - 2026-12-31

Released as `sdk/v0.1.0`.

### Added

- sdk: The first release of `github.com/luminyra/fleet/sdk`. `NewAdmin` manages agents, nodes, batches, tasks and the audit log. `NewJobs` creates, watches, awaits and cancels jobs for a backend with a jobs grant.

## [0.7.0] - 2026-12-30

Released as `v0.7.0`.

### Added

- Report coordinator availability and reject writes and Crew traffic when the coordinator loses its lock. Keep read-only status available.

## [0.6.0] - 2026-12-30

Released as `v0.6.0`.

### Changed

- Apply versioned migrations to local and PostgreSQL storage while retaining existing history.
- Enforce bounded, single-value JSON decoding for instructions and remote replies.

## [0.5.0] - 2026-12-29

Released as `v0.5.0`.

### Added

- Queue up to 10,000 selected agents with bounded dispatch concurrency, cancellation and retry of recorded failures.
- Persist worker admission policies and batch progress across Fleet restarts, with owner fencing and interrupted-batch recovery.
- Expose batch progress, failure details and audit references through the Fleet API.


## [0.4.0] - 2026-12-29

Released as `v0.4.0`.

### Added

- Pause and resume worker admission, cap capacity, inspect startup counters and filter agents by assigned node. See [worker controls](docs/worker-control.md).

### Changed

- Reduce lease scan and in-memory transaction costs through Crew and Tide.

## [0.3.0] - 2026-12-29

Released as `v0.3.0`.

### Added

- Opt into a shared Keel runtime for trusted, read-only agents with `-runtime shared`. Process mode remains the default. Atoll and Berth agents still run in subprocesses.
- Host up to 1,024 agents on a shared worker without templates or Berth bindings. Limit concurrent runs separately with `-max-runs` (default 32) and cancel queued prompts.
- Exercise single and multiple workers on Linux with a simulated streaming model, session history checks and worker resource measurements.

### Changed

- Reduce polling for idle shared agents and wake remote watchers when jobs end.
- Limit retained event text to 64 KiB per agent in addition to the existing 120-event limit.

### Capacity notes

- Tests with a simulated model passed at 1,000 agents on one worker and 100 agents each on ten workers. Starting 10,000 agents on a single hub showed startup failures in a four-core Linux test. Size deployments against the actual workload.

## [0.2.1] - 2026-12-29

Released as `v0.2.1`.

### Dependencies

- [`fleet`](https://github.com/luminyra/fleet/compare/v0.2.0...v0.2.1) updates its Go module dependencies, including `atoll/sdk v0.3.0`, `cask v0.8.1`, `codec v0.7.1`, `crew v0.6.0`.

## [0.2.0] - 2026-12-29

Released as `v0.2.0`.

- Record task history and management actions, and expose opt-in, scoped sandbox jobs with replay-safe request keys.

## [0.1.0] - 2026-12-28

### Added

- Manage local Keel agents through the Fleet API and inspect their events and resource usage in Deck.
- Schedule agents on remote workers through Crew and Tide, with explicit placement or capacity-based assignment.
- Run tasks in Atoll sandboxes and use Ward machine identities to call Berth tools and track approvals.
- Keep agent definitions in a local catalog or PostgreSQL. PostgreSQL also records management actions and supports recovery after a restart.
