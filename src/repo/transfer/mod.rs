//! The op and git object transfer engine: serving fetches and fetching.
//!
//! Both sides run over any `AsyncRead`/`AsyncWrite` pair (QUIC streams in
//! production, in-memory duplexes in tests) and exchange the frames of
//! [`crate::net::fetch`].
//!
//! Ops and views travel as raw stored bytes and keep their sender-side ids.
//! jj computes these ids by hashing its in-memory structures at write time,
//! and objects written by older jj versions do not survive a decode and
//! re-encode with identical ids: replicating decoded objects would silently
//! fork ids across the mesh.
//!
//! A buggy or mismatched peer must not corrupt a repo. The engine
//! guarantees, and changes here must preserve, that:
//! - nothing synced becomes visible before it is validated: op and view
//!   bytes structurally, git objects by hash (loose frames against their
//!   claimed id, packed objects while indexing the pack);
//! - replicated bytes never replace stored objects (loose writes skip
//!   existing ids; pack ids are content hashes);
//! - no op head is published before the ops and views it exposes are
//!   readable;
//! - a peer cannot unlist a local head without supplying a valid op history
//!   that supersedes it;
//! - an interrupted sync is safe to retry.
//!
//! The engine splits along its two sides and the apply step:
//! - [`serve`] answers a fetch (read-only): the op-log delta, then the git
//!   object closure the fetcher lacks, loose or as one packfile, or for a
//!   clone the whole object store (see
//!   [`crate::net::fetch::GitTransferFormat`]).
//! - [`fetch`] pulls and validates that delta, then writes it through
//!   [`apply`], in crash-safe order.
//! - [`mirror`] keeps the git repo's refs in line with the synced views.
//! - [`import`] refuses fetches that would merge a repo with a history
//!   of its own destructively.
//!
//! Bulk store and git work runs on blocking threads (see the `open` module
//! docs).

mod apply;
mod fetch;
mod import;
pub mod mirror;
mod pack;
mod serve;
#[cfg(test)]
mod tests;

use std::collections::HashMap;

use jj_lib::op_store::{OperationId, ViewId};

pub use fetch::fetch;
pub use import::{Refused, check_held};
pub use serve::{refuse, serve};

use super::{
    codec::{OpMeta, ViewMeta},
    open::to_gix_id,
};
use crate::net::fetch::GitTransferFormat;

/// What a fetch transfers and publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Publishes what arrives, with git objects asked in the format.
    Plain(GitTransferFormat),
    /// Publishes only a safe import of a repo with its own history.
    ///
    /// Asks only for the git objects the repo lacks (see [`import`]).
    Import,
}

impl Mode {
    /// Pulls a whole history into a fresh repo.
    ///
    /// Asks for the source's object store as it is, without walking it.
    pub const CLONE: Mode = Mode::Plain(GitTransferFormat::Store);

    /// The git format to ask the serving peer for.
    fn format(self) -> GitTransferFormat {
        match self {
            Mode::Plain(format) => format,
            Mode::Import => GitTransferFormat::Loose,
        }
    }
}

/// What a completed fetch did, for logging and status.
#[derive(Debug)]
pub struct FetchOutcome {
    pub ops: usize,
    pub git_objects: usize,
}

/// A snapshot of an in-flight fetch, for progress display. Serialized as
/// part of the control protocol (see `crate::daemon::control`); the unit
/// of `current`/`total` is phase-defined so a change of transfer
/// representation only renumbers, never reshapes, it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TransferProgress {
    pub phase: TransferPhase,
    /// Progress in the phase's unit: op and view frames in [`Ops`]; in
    /// [`Git`], objects indexed from the packs (pack and store formats) or
    /// objects received (loose format); objects resolved in [`Resolve`].
    /// Unused in [`Apply`] and [`Index`].
    ///
    /// [`Ops`]: TransferPhase::Ops
    /// [`Git`]: TransferPhase::Git
    /// [`Resolve`]: TransferPhase::Resolve
    /// [`Apply`]: TransferPhase::Apply
    /// [`Index`]: TransferPhase::Index
    pub current: u64,
    /// Exact end of the phase, `None` until the peer announced it.
    pub total: Option<u64>,
    /// Wire (compressed) payload bytes received so far in the phase.
    pub bytes: u64,
}

impl TransferProgress {
    /// Zeroed counters at the start of `phase`.
    pub fn start(phase: TransferPhase) -> Self {
        TransferProgress {
            phase,
            current: 0,
            total: None,
            bytes: 0,
        }
    }
}

/// The sequential stages of a fetch: `Ops`, `Git`, `Resolve` (pack and
/// store formats only), `Apply`, then `Index` (skipped when the incoming
/// heads are already indexed).
///
/// Postcard encodes variants by position (this enum travels in the
/// control protocol): existing ones must keep their position, new ones
/// are only appended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TransferPhase {
    /// Pulling the op-log delta.
    Ops,
    /// Pulling the git objects the new views reference.
    Git,
    /// Writing everything into the local repo.
    Apply,
    /// Building the commit index for the incoming heads, before they are
    /// published. Indeterminate; after a clone it can rival the transfer
    /// for large histories.
    Index,
    /// Resolving the deltas of the received packs, after their last byte
    /// arrived. Uses every core; for large repos it can rival the download.
    Resolve,
}

/// Sink for [`TransferProgress`] updates, called inline from the transfer
/// loops: implementations must be cheap and never block. The default sink
/// discards everything.
#[derive(Clone, Copy, Default)]
pub struct ProgressSink<'a>(Option<&'a (dyn Fn(TransferProgress) + Send + Sync)>);

impl<'a> ProgressSink<'a> {
    pub fn new(sink: &'a (dyn Fn(TransferProgress) + Send + Sync)) -> Self {
        ProgressSink(Some(sink))
    }

    /// Reports one snapshot.
    fn report(self, progress: TransferProgress) {
        if let Some(sink) = self.0 {
            sink(progress);
        }
    }
}

/// A replicated operation: raw bytes to store under `id`, plus the
/// structural metadata extracted from them.
struct StoredOp {
    id: OperationId,
    bytes: Vec<u8>,
    meta: OpMeta,
}

/// A replicated view (see [`StoredOp`]).
struct StoredView {
    id: ViewId,
    bytes: Vec<u8>,
    meta: ViewMeta,
}

/// The validated result of a fetch's op phase: [`fetch`] builds it, [`apply`]
/// consumes it.
struct OpBatch {
    /// Parents-first, as received.
    ops: Vec<StoredOp>,
    views: Vec<StoredView>,
}

impl OpBatch {
    /// Indexes the batch ops' metadata by op id.
    fn ops_by_id(&self) -> HashMap<&OperationId, &OpMeta> {
        self.ops.iter().map(|op| (&op.id, &op.meta)).collect()
    }
}
