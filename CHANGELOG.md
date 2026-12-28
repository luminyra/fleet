# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-29

Released as `v0.2.0`.

- Record task history and management actions, and expose opt-in, scoped sandbox jobs with replay-safe request keys.

## [0.1.0] - 2026-12-28

### Added

- Manage local Keel agents through the Fleet API and inspect their events and resource usage in Deck.
- Schedule agents on remote workers through Crew and Tide, with explicit placement or capacity-based assignment.
- Run tasks in Atoll sandboxes and use Ward machine identities to call Berth tools and track approvals.
- Keep agent definitions in a local catalog or PostgreSQL. PostgreSQL also records management actions and supports recovery after a restart.
