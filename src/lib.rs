//! jj-mesh is a peer-to-peer sync service for personal jj repositories.
//!
//! It does not expose any stable API yet. Install the CLI with
//! `cargo install jj-mesh`.

// This crate hosts both the management CLI and the sync daemon, both exposed
// as a single `jj-mesh` binary:
//
// ```text
// ┌─────┐ control  ┌────────┐    iroh (QUIC)    ┌──────────────┐
// │ CLI │──socket─►│ daemon │◄─────────────────►│ peer daemons │
// └─────┘          └───┬────┘                   └──────────────┘
//               watch  │  sync
//                      ▼
//               jj repositories
// ```
//
// - `cli`: the commands, which drive the daemon over its control socket.
// - `config`: the machine key and the mesh state (`mesh.json`).
// - `daemon`: peer connections, repo watches and the control socket.
// - `hint`: errors carrying a hint for the user.
// - `net`: the iroh endpoint, and the pairing and sync protocols.
// - `repo`: jj repo access and the op and git object transfer engine.
// - `watch`: filesystem watching of op heads and working copies.
// - `service`: the daemon as a systemd or launchd user service.
//
// # Trust model
//
// jj-mesh serves a single user across machines they operate. Every paired
// machine has full read/write access to every mesh repo and can pair other
// machines: there are no permissions. Connections are end-to-end encrypted
// and mutually authenticated with per-machine keys, and only known peers
// connect outside a pairing window. Paired machines are trusted: bounds
// only guard what unauthenticated endpoints can reach and stop runaway
// bugs, while synced data is still validated before it becomes visible
// (see below), and text reaching the terminal is sanitized.
//
// # Consistency
//
// Sync replicates full history, so it must never lose or corrupt data:
// - **Append-only**: sync never deletes an op or object, and jj reconciles
//   divergent op logs. Only git refs move, to follow the synced state.
//   Server mode deletes whole bare repos that no workspace uses (see
//   `daemon::bare`).
// - **Raw bytes**: ops, views and git objects travel as the bytes stored on
//   the sender and are never re-encoded (see the `repo::transfer` docs).
// - **Crash-safe**: writes land in an order where a crash at any point
//   leaves the repo consistent, and nothing becomes visible to jj before
//   it is validated.
// - **Pinned jj**: sync depends on jj internals, so `jj-lib` is pinned to
//   an exact version and only the default backends are accepted.
//
// # jj behavior
//
// jj-mesh keeps working copies fresh whatever made them stale. Beyond
// that, it only handles what plain jj on one machine would not do:
// - **Sync side effects**: jj must stay consistent with what sync writes
//   behind its back.
// - **Own jj runs**: the daemon must not do what a user would not.
//
// The rest is jj's behavior, left to jj or fixed upstream.

#![warn(clippy::pedantic)]
#![allow(clippy::doc_markdown)]
#![allow(clippy::must_use_candidate)]
#![allow(clippy::missing_errors_doc)]
#![allow(clippy::missing_panics_doc)]

// API is private, keep all modules hidden on docs.rs
#[cfg_attr(docsrs, doc(hidden))]
pub mod cli;
#[cfg_attr(docsrs, doc(hidden))]
pub mod config;
#[cfg_attr(docsrs, doc(hidden))]
pub mod daemon;
#[cfg_attr(docsrs, doc(hidden))]
pub mod hint;
#[cfg_attr(docsrs, doc(hidden))]
pub mod net;
#[cfg_attr(docsrs, doc(hidden))]
pub mod repo;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) mod service;
pub(crate) mod watch;

/// [`tokio::task::spawn_blocking`] in the caller's tracing span, so the
/// blocking work logs with its context (repo, workspace).
pub(crate) fn spawn_blocking<F, R>(f: F) -> tokio::task::JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let span = tracing::Span::current();
    #[allow(clippy::disallowed_methods)]
    tokio::task::spawn_blocking(move || span.in_scope(f))
}

#[cfg(any(test, feature = "test-util"))]
pub mod testing;
