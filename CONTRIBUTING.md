# Contributing

## Prerequisites & checks

Install the [build prerequisites](docs/DEVELOPMENT.md). Run `sh scripts/check.sh` to verify formatting, Clippy, workspace tests, native plugins, and IPC examples.

## What to include

- **Fixes:** Include a minimal reproduction.
- **Contract changes:** Document any wire protocol, memory ownership, or C ABI changes.
- **Hardware reports:** Include the source revision, kernel version, link setup, and exact test command.

## Hygiene

Remove private hostnames, addresses, credentials, and socket paths before sharing. Use Conventional Commits (`type(scope): summary`).
