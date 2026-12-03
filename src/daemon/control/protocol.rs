//! The control-socket vocabulary: the request/response types the CLI and
//! daemon exchange, and the timing budgets that bound the exchange.

use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, SystemTime},
};

use anyhow::{Error, Result};
use iroh::EndpointId;
use serde::{Deserialize, Serialize};

use crate::{
    config::{RepoId, sanitize},
    daemon::repos::WorkspaceState,
    hint::{self, hinted},
    net::{hello::Incompatible, sync::StatusReport},
    repo::transfer::TransferProgress,
};

/// Maximum accepted size of a control message.
pub(super) const MAX_MESSAGE_SIZE: u32 = crate::net::wire::MAX_FRAME_SIZE;

/// Time budget for the quick parts of an exchange (request, status answer).
pub const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

/// Time budget the CLI grants quick mutating requests (add, remove, rename).
pub const MUTATE_WAIT: Duration = Duration::from_secs(10);

/// How long an issued pairing ticket stays valid. Kept here because the
/// CLI tells the user; the daemon enforces it.
pub const PAIR_TICKET_TTL: Duration = Duration::from_mins(3);

/// Cadence at which the daemon re-sends the latest clone progress. Sent
/// unconditionally, changed or not: the frames double as the liveness
/// signal behind [`CLONE_IDLE_WAIT`].
pub(super) const CLONE_PROGRESS_INTERVAL: Duration = Duration::from_millis(100);

/// Time budget the CLI grants between clone frames, not the whole exchange:
/// the daemon heartbeats progress every [`CLONE_PROGRESS_INTERVAL`] while
/// the clone runs, so a silent daemon is a dead one. A stalled transfer
/// fails on the daemon's side (see [`crate::net::idle`]).
pub const CLONE_IDLE_WAIT: Duration = Duration::from_secs(30);

/// A request from the CLI to the daemon.
///
/// Repos are given by name or id, as the user typed it; the daemon resolves it to
/// the repo's id (see [`crate::config::MeshState::resolve_repo`]).
///
/// A failure is answered with [`Response::Error`], or with
/// [`Response::HintedError`] when the error carries a hint.
///
/// Postcard encodes variants by position: existing ones must keep their
/// position *and meaning* (renames are fine), and new ones are only
/// appended, so an exchange stays semantically sound across a CLI/daemon
/// version skew.
#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    /// Error the daemon state; answered with [`Response::Status`].
    Status,
    /// Host a pairing: issue a fresh one-time ticket, revoking any
    /// outstanding one. Answered with [`Response::PairTicket`] or
    /// [`Response::Error`]. The exchange itself runs in the daemon; the
    /// ticket is valid for [`PAIR_TICKET_TTL`] or until redeemed or
    /// replaced.
    PairHost,
    /// Join a pairing hosted by another machine. Answered with
    /// [`Response::Paired`] or [`Response::Error`].
    PairJoin { ticket: String },
    /// Pull the full state of the mesh repo named `name` into a freshly
    /// initialized local repo at `path` and register it (see `jj-mesh repo
    /// clone`). Answered with a stream of [`Response::CloneProgress`] frames
    /// ending in [`Response::Cloned`] or [`Response::Error`]; disconnecting
    /// cancels the pull.
    CloneRepo { name: String, path: PathBuf },
    /// Register the repo at `path` under `name`, with a fresh id. Answered
    /// with [`Response::RepoAdded`] or [`Response::Error`].
    AddRepo { name: String, path: PathBuf },
    /// Remove a repo from the mesh, unregistering it everywhere (its
    /// files are left alone). Answered with [`Response::RepoRemoved`] or
    /// [`Response::Error`].
    RemoveRepo { name: String },
    /// Remove a paired peer (by name, or endpoint id when names are
    /// ambiguous), disconnecting it. Answered with
    /// [`Response::PeerRemoved`] or [`Response::Error`].
    RemovePeer { peer: String },
    /// Unregister a repo on this machine only (its files are left alone);
    /// the mesh keeps the repo and it stays clonable here. Refused when no
    /// other machine holds it. Answered with [`Response::RepoForgotten`] or
    /// [`Response::Error`].
    ForgetRepo { name: String },
    /// Rename this machine; peers learn the new name through the gossip.
    /// Answered with [`Response::MachineRenamed`] or [`Response::Error`].
    RenameMachine { name: String },
    /// Stream the daemon's recent events: answered with
    /// [`Response::LogsStart`], then one [`Response::Log`] per buffered
    /// entry. With `follow`, new entries (or [`Response::LogsSkipped`])
    /// keep coming until the client disconnects.
    Logs { follow: bool },
    /// Switch server mode on this machine; peers learn the role through
    /// the gossip. Answered with [`Response::ServerSet`] or
    /// [`Response::Error`].
    SetServer { server: bool },
    /// Hold back the daemon from keeping the workspace named `workspace`
    /// of the registered repo `repo` fresh, so the CLI can create it and
    /// write its settings first. Answered with [`Response::WorkspaceHeld`]
    /// or [`Response::Error`]; the hold lasts until the client
    /// disconnects.
    HoldWorkspace { repo: String, workspace: String },
    /// Rename the mesh repo `name` to `new`; the other machines learn it
    /// through the gossip. Answered with [`Response::RepoRenamed`] or
    /// [`Response::Error`].
    RenameRepo { name: String, new: String },
    /// Move the storage of the registered repo `repo` to a bare repo, in
    /// server mode; its workspaces then use the bare repo. Answered with
    /// [`Response::RepoStored`] or [`Response::Error`].
    StoreRepo { repo: String },
    /// Pull a mesh repo into an existing jj repo, and register it.
    ///
    /// Pulls the mesh repo named `name` into the jj repo at `path`, merging
    /// both histories (see `jj-mesh import`). Refused before anything is
    /// published when the merge would be destructive. Answered like
    /// [`Request::CloneRepo`].
    ImportRepo { name: String, path: PathBuf },
}

/// A daemon answer to a [`Request`].
///
/// Postcard encodes variants by position: existing ones must keep their
/// position *and meaning* (renames are fine), and new ones are only
/// appended, so an exchange stays semantically sound across a CLI/daemon
/// version skew.
#[derive(Debug, Serialize, Deserialize)]
pub enum Response {
    Status(Status),
    /// The pairing ticket to transmit to the other machine.
    PairTicket(String),
    /// Pairing succeeded and the peer is saved in the mesh state.
    Paired {
        name: String,
        endpoint: EndpointId,
    },
    /// The pull of a clone or an import completed, and the repo is registered.
    Cloned {
        ops: u64,
        git_objects: u64,
    },
    /// The repo is added to the mesh.
    RepoAdded,
    /// The repo is retired from the mesh; `was_local` tells whether it was
    /// registered on this machine.
    RepoRemoved {
        was_local: bool,
    },
    /// The peer is removed from the mesh state.
    PeerRemoved(EndpointId),
    /// The request failed.
    Error(String),
    /// Progress of an in-flight pull, re-sent at least every
    /// [`CLONE_PROGRESS_INTERVAL`] until the terminal answer.
    CloneProgress(CloneProgress),
    /// The repo is unregistered on this machine, at this path; the mesh
    /// still has it.
    RepoForgotten {
        path: PathBuf,
    },
    /// This machine's name is changed in the mesh state.
    MachineRenamed,
    /// Opens a [`Request::Logs`] stream.
    LogsStart(LogsStart),
    /// One daemon event.
    Log(LogEntry),
    /// This many events were skipped in a followed [`Request::Logs`]
    /// stream: the client read too slowly.
    LogsSkipped(u64),
    /// Server mode is switched in the mesh state.
    ServerSet,
    /// The workspace is held until the client disconnects.
    WorkspaceHeld,
    /// The repo is renamed in the mesh state.
    RepoRenamed,
    /// The repo storage moved to the bare repo at `path`.
    RepoStored {
        path: PathBuf,
    },
    /// The request failed, and `hint` tells what to do about it.
    HintedError {
        error: String,
        hint: String,
    },
}

impl Response {
    /// The response of a failed request: [`Response::HintedError`] when the
    /// error carries a hint (see [`crate::hint`]).
    pub fn error(err: &Error) -> Self {
        let error = format!("{err:#}");
        match hint::of(err) {
            Some(hint) => Response::HintedError {
                error,
                hint: hint.to_owned(),
            },
            None => Response::Error(error),
        }
    }

    /// Turns the error responses into errors, so callers only match their
    /// success variants. Their text is sanitized for the terminal.
    pub fn into_result(self) -> Result<Self> {
        match self {
            Response::Error(error) => Err(Error::msg(sanitize(&error))),
            Response::HintedError { error, hint } => Err(hinted(sanitize(&error), sanitize(&hint))),
            response => Ok(response),
        }
    }
}

/// Header of a [`Request::Logs`] stream.
#[derive(Debug, Serialize, Deserialize)]
pub struct LogsStart {
    /// Seconds since the daemon started, when its history begins.
    pub uptime_secs: u64,
    /// Older entries evicted from the history.
    pub dropped: u64,
    /// Buffered entries sent next.
    pub backlog: u64,
}

/// One daemon event, from its `tracing` record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub time: SystemTime,
    pub level: LogLevel,
    /// The `repo` field, if any.
    pub repo: Option<String>,
    /// The `peer` field, if any.
    pub peer: Option<String>,
    pub message: String,
    /// The other fields, as `key=value` pairs.
    pub fields: String,
}

/// Severity of a [`LogEntry`], from its `tracing` level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

/// A snapshot of a running clone pull, for progress display.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloneProgress {
    /// Paired name of the peer being pulled from, empty while the daemon
    /// has not picked one yet. Counters restart when the daemon falls back
    /// to another source peer.
    pub peer: String,
    /// The transfer counters, straight from the pull.
    pub transfer: TransferProgress,
}

/// Live daemon state, answering [`Request::Status`].
///
/// Anything peer-related is keyed by the peer's paired name, resolved by
/// the daemon; repos are keyed by id, named by `repos` and `available`.
#[derive(Debug, Serialize, Deserialize)]
pub struct Status {
    /// This machine's name in the mesh.
    pub name: String,
    /// Whether this machine runs in server mode.
    pub server: bool,
    /// This machine's endpoint id.
    pub endpoint: EndpointId,
    /// Seconds since the daemon started.
    pub uptime_secs: u64,
    /// The jj version found on the daemon's PATH, `None` when jj is
    /// missing or unrecognizable. Compatibility is a warning, never an
    /// error: the daemon cannot know which jj binary writes the repos.
    pub jj_version: Option<String>,
    /// State of every configured peer.
    pub peers: Vec<PeerStatus>,
    /// Repos registered on this machine.
    pub repos: Vec<RepoStatus>,
    /// Mesh repos not registered here, clonable.
    pub available: Vec<ClonableRepo>,
    /// The other machines holding each mesh repo, by paired name, online or
    /// not: servers, and peers claiming one of its workspaces.
    pub holders: BTreeMap<RepoId, Vec<String>>,
    /// Names several mesh repos carry.
    pub conflicts: Vec<ConflictStatus>,
    /// The latest health each connected peer reported for itself.
    pub peer_reports: Vec<PeerReport>,
}

/// One connected peer's self-reported health.
#[derive(Debug, Serialize, Deserialize)]
pub struct PeerReport {
    /// The peer's paired name.
    pub peer: String,
    /// The report exactly as the peer sent it (sanitized on receipt).
    pub report: StatusReport,
}

/// A mesh repo not registered here.
#[derive(Debug, Serialize, Deserialize)]
pub struct ClonableRepo {
    pub id: RepoId,
    pub name: String,
}

/// A name several mesh repos carry, after machines added or renamed repos
/// concurrently. Each keeps syncing; only selecting them by name fails.
#[derive(Debug, Serialize, Deserialize)]
pub struct ConflictStatus {
    pub name: String,
    pub repos: Vec<RepoId>,
}

/// Live state of one configured peer.
#[derive(Debug, Serialize, Deserialize)]
pub struct PeerStatus {
    pub name: String,
    pub endpoint: EndpointId,
    /// Whether the peer runs in server mode.
    pub server: bool,
    /// Seconds since the last connection ended, if one did since the
    /// daemon started.
    pub last_seen_secs: Option<u64>,
    pub connection: ConnectionStatus,
}

/// State of the persistent connection to a peer.
#[derive(Debug, Serialize, Deserialize)]
pub enum ConnectionStatus {
    /// Dialing, or waiting for the peer to dial us.
    Connecting {
        /// Consecutive failed attempts before this one.
        failures: u32,
    },
    /// Connection established.
    Connected {
        /// The selected network path, when already known.
        path: Option<PathInfo>,
        /// Seconds since the connection was established.
        since_secs: u64,
    },
    /// Last attempt failed; waiting before redialing.
    Backoff {
        /// Why the last attempt failed.
        error: String,
    },
    /// The peer speaks another protocol version; redialed in case it
    /// updates.
    Incompatible {
        /// The peer's hello.
        peer: Incompatible,
    },
}

/// The selected network path of a peer connection.
#[derive(Debug, Serialize, Deserialize)]
pub struct PathInfo {
    pub route: Route,
    /// Round-trip time on this path, in milliseconds.
    pub rtt_ms: u64,
}

/// How traffic reaches the peer.
#[derive(Debug, Serialize, Deserialize)]
pub enum Route {
    /// Hole-punched direct path to this socket address.
    Direct { addr: String },
    /// Traffic goes through this relay.
    Relay { url: String },
}

/// A registered repo.
#[derive(Debug, Serialize, Deserialize)]
pub struct RepoStatus {
    pub id: RepoId,
    pub name: String,
    pub path: PathBuf,
    /// Whether it is a bare repo kept by server mode.
    pub bare: bool,
    pub watch: WatchStatus,
    /// Its workspaces across the mesh: those on this machine (known while
    /// watching), then those peers claim.
    pub workspaces: Vec<WorkspaceStatus>,
}

/// A workspace of a registered repo.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceStatus {
    pub name: String,
    pub place: WorkspacePlace,
}

/// Where a workspace lives.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WorkspacePlace {
    /// On this machine.
    Local {
        path: PathBuf,
        state: WorkspaceState,
    },
    /// Claimed by this machine, but its directory is not found.
    Missing,
    /// On the peer of this name, which claims it.
    Peer { machine: String },
}

/// State of the op-heads watch on a repo.
#[derive(Debug, Serialize, Deserialize)]
pub enum WatchStatus {
    /// The repo is being opened.
    Opening,
    /// Watching for op head changes.
    Watching {
        /// Current number of op heads (more than one means divergence).
        op_heads: u64,
        /// Seconds since the last observed change, if any since starting.
        last_change_secs: Option<u64>,
        /// Seconds since operations were last fetched from a peer.
        last_sync_secs: Option<u64>,
    },
    /// Opening or watching failed; waiting before retrying.
    Failed { error: String, retry_in_secs: u64 },
    /// The repo directory is gone (unmounted disk, or deleted without
    /// `jj-mesh repo forget`); retried in the background.
    Missing { retry_in_secs: u64 },
    /// The daemon is rebuilding the repo's commit index, so jj commands
    /// there do not pay for it.
    Indexing,
}

/// The build (commit) this binary was made from, sent by the daemon first
/// on every connection and compared by the CLI before any exchange: the
/// messages above only stay decodable across builds when the variants
/// were appended, and a mismatch is reported as such instead of as a
/// decode error. This greeting must never change shape.
pub(super) const BUILD: &str = env!("JJ_MESH_COMMIT");

/// Size bound of the [`BUILD`] greeting.
pub(super) const MAX_BUILD_SIZE: u32 = 256;
