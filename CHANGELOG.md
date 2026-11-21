# Change Log

All notable changes to this project will be documented in this file. This project adheres to [Semantic Versioning](http://semver.org/).

## [1.0.2] - Unreleased

## Fixed
- A member paused or cut off after its peers heard it but before its first lease now pulls its slots back when it returns, instead of leaving the other members holding them until the 30 s handoff hold runs out (and dropping what they served meanwhile).
- Deployment guide: a systemd seccomp filter must allow `adjtimex` and `clock_adjtime`, which keep uses to read the kernel's clock correction; `SystemCallFilter=@system-service` alone kills it with SIGSYS at startup.

## [1.0.1] - 2026-11-09

## Changed
- Arena memory release in the upkeep step starts at the first size class it can return to the system (8 KiB), instead of scanning the smaller classes first, which shortens each upkeep step.

## [1.0.0] - 2026-11-09

Initial release.
