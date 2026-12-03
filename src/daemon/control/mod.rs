//! Daemon control socket.
//!
//! The CLI talks to the running daemon over a unix socket with
//! length-prefixed postcard messages (`net::wire` framing), one request
//! per connection. Most get a single response; a clone or an import
//! streams progress, logs stream events, joining a pairing keeps its
//! connection open so the daemon notices a cancelling client, and a
//! workspace hold lasts as long as its connection. The daemon greets each
//! connection with its build, and the CLI refuses to talk to another
//! build: a daemon left running across an upgrade is a common state, and
//! its answers may not decode.
//!
//! Live peer state, pairing and every user-driven mesh mutation go through
//! here. [`protocol`] is the request/response vocabulary the CLI and daemon
//! share, [`server`] serves it (with the streaming pull handler of clones
//! and imports in [`pull`]), and [`client`] is what the CLI dials. The CLI
//! depends on `protocol` and `client`, never on `server`.

mod client;
mod protocol;
mod pull;
mod server;

pub use client::{
    ControlClient, WorkspaceHold, block_on, ensure_daemon_blocking, query_status_blocking,
    request_blocking, request_streaming_blocking, try_status_blocking,
};
pub use protocol::*;
pub(super) use server::{ControlContext, ControlServer};

// Wire types embedded in protocol messages. Their home modules are
// crate-private; this is their only public path, so protocol consumers
// (CLI, integration tests) depend on the control vocabulary alone.
pub use crate::{
    daemon::repos::WorkspaceState,
    net::sync::{RepoHealthState, StatusReport},
    repo::transfer::{TransferPhase, TransferProgress},
};
