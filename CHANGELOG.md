# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.2] - 2026-12-06

### Added
- **Added `jj-mesh import` to import an existing clone of a mesh repo**. Both histories are merged,
  and the operation is refused when the merge would be destructive.
- Added `jj` 0.48 to the supported versions. `jj` 0.46 and 0.47 are still supported.
- `jj-mesh` can now be installed with [Homebrew](https://github.com/baptiste0928/homebrew-tap).

### Changed
- Peer connections now uses hybrid post-quantum key exchange (X25519MLKEM768) when possible.
- Dependencies have been updated for security fixes.

## [0.3.1] - 2026-11-28

### Added
- `jj-mesh` is now published on [crates.io](https://crates.io/crates/jj-mesh).
- `jj-mesh run-daemon --detach` runs the daemon in the background, for systems without a service
  manager.

### Fixed
- `jj-mesh repo clone` on a server now colocates the workspace like other clones.
- Various minor reliability improvements. Dependencies have been updated.

## [0.3.0] - 2026-11-14

**All machines of the mesh must be updated together**, as this version cannot sync with older ones.

### Added
- **Machines can be set in "server mode"** and keep a bare repo of every mesh repo, without having
  a workspace for each. Enable it with `jj-mesh setup --server` or `jj-mesh server enable`.
- **Added the `jj-mesh setup` command to set up a new machine** in a single step. It installs the
  service and pairs the machine with the mesh.
- **Pre-built binaries** for Linux (x86_64, aarch64) and macOS (Apple Silicon) are now attached to
  each release.
- Recent daemon logs can be viewed with the new `jj-mesh logs` command. Existing logs have been
  made less noisy.
- New `jj-mesh clone` and `jj-mesh add` top-level aliases for `jj-mesh repo clone` and
  `jj-mesh repo add`. Clone now asks which repo to clone when no name is given.
- Cloning a repo already on the current machine adds a new workspace to it, so a repo can be cloned
  several times.
- Repos can be renamed across the mesh with `jj-mesh repo rename`.
- `jj-mesh status <repo>` shows the details of a repo, and `jj-mesh status` now shows when offline
  peers were last seen.
- The flake now exposes a NixOS module, for systems without Home Manager.

### Changed
- **`jj` 0.46 or 0.47 is required.** Older versions are no longer supported.
- **Auto-snapshot and update-stale now run on secondary workspaces**, which are listed in
  `jj-mesh status <repo>`.
- **Settings moved to the `[jj-mesh]` table of your jj config**, and can now be set per user, repo
  or workspace.
- Syncing is now paused for a workspace if it is claimed by multiple machines in the mesh.
- `jj-mesh repo forget` and `jj-mesh repo remove` accept several repos and can delete the local
  files with `--delete-files`.
- `jj-mesh repo forget` now asks for confirmation, and refuses when no other machine
  holds the repo.
- The snapshot interval can be set with `--snapshot-interval` when adding or cloning a repo.
- TLS certificates are now verified against the system CA store instead of a built-in one.

### Fixed
- **Syncs use less data.** Missing objects are now computed much more accurately, we could
  previously sometimes re-send hundreds of objects for a single-line change.
- **Large repos can be cloned.** Clones send the existing object store instead of computing new
  packs, which largely improves performance of large clones. Long transfers no longer timeout after
  30 minutes.
- Peer changes were sometimes rejected after a restart when the local machine did not
  notice the old connection drop (e.g. while suspended).
- Shallow and partial git clones are now explicitly refused.
- SHA-256 repos are now supported.
- Watching large repos is faster on macOS.
- The daemon installed on macOS now logs to `~/Library/Logs/jj-mesh.log`.

## [0.2.0] - 2026-09-06

### Changed
- **Repos can now be colocated on every machine.** `jj-mesh repo clone` respects your global jj
  `git.colocate` setting (on by default).
- **`jj` 0.45 is required.** Older versions are no longer supported.
- Current machine can now be renamed with `jj-mesh peer rename`.

### Fixed
- Git refs are now synced even for non-colocated repositories. This allows you to run
  `jj git colocation enable` safely on any previously cloned repo.
- Improved memory usage when idle, including a case where memory could grow
  multiple GB when you have a large `/etc/hosts`.
- Improved reliability of git refs syncing on concurrent operations.
- The cli now errors immediately if the daemon is running a different version.

## [0.1.1] - 2026-08-10

### Changed
- **Added `jj` 0.44 to the supported versions.** `jj` 0.43 is still supported.
- `jj-mesh status` now displays a warning when a peer is running a different `jj` version than the
  local one.
- The Nix flake now uses `buildRustPackage` instead of [crane](https://crane.dev/). It no longer
  leaves large build artifacts in the user's Nix store after compiling from source.

### Fixed

- Synced op heads are now made visible *after* the index has been built. This prevents the user's
  `jj` commands from blocking while indexing is in progress.
- The leftover destination directory is now removed when cloning a repo from the mesh fails.
- `jj-mesh service start/stop/restart` now works when installed with Home Manager on macOS.

## [0.1.0] - 2026-08-04

Initial version of `jj-mesh`.

[unreleased]: https://github.com/baptiste0928/jj-mesh/compare/v0.3.2...HEAD
[0.3.2]: https://github.com/baptiste0928/jj-mesh/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/baptiste0928/jj-mesh/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/baptiste0928/jj-mesh/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/baptiste0928/jj-mesh/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/baptiste0928/jj-mesh/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/baptiste0928/jj-mesh/releases/tag/v0.1.0
