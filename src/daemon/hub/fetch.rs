//! Fetches from peers.
//!
//! Repo tasks fetch the heads peers announce; `clone`, `import` and server
//! mode pull mesh repos from the sources [`SyncHub::clone_sources`]
//! resolves.

use std::{path::Path, sync::Arc, time::Duration};

use anyhow::{Context as _, Result, anyhow};
use iroh::{EndpointId, endpoint::Connection};
use jj_lib::op_store::OperationId;
use tracing::warn;

use super::SyncHub;
use crate::{
    config::RepoId,
    net::{fetch::IDLE_TIMEOUT, idle::Idle},
    repo::{
        JjRepo, OpenRepo,
        transfer::{
            self, FetchOutcome, Mode, ProgressSink, Refused, TransferPhase, TransferProgress,
        },
    },
};

/// Budget for opening a fetch stream on an established connection: a peer
/// that never grants stream credit must not stall the fetch.
const OPEN_STREAM_TIMEOUT: Duration = Duration::from_secs(30);

/// A peer that can serve a pull of an unregistered repo, with the op heads
/// it claims.
#[derive(Debug)]
pub struct CloneSource {
    pub peer: EndpointId,
    pub heads: Vec<OperationId>,
}

impl SyncHub {
    /// Fetches the op heads `wants` of the repo `id` from `peer` into
    /// `repo`, over a fresh stream (see [`transfer::fetch`]).
    pub async fn fetch(
        &self,
        peer: &EndpointId,
        repo: &Arc<OpenRepo>,
        id: &RepoId,
        wants: &[OperationId],
        mode: Mode,
        progress: ProgressSink<'_>,
    ) -> Result<FetchOutcome> {
        let conn = self
            .connection(peer)
            .ok_or_else(|| anyhow!("peer is no longer connected"))?;
        let (send, recv) = tokio::time::timeout(OPEN_STREAM_TIMEOUT, conn.open_bi())
            .await
            .map_err(|_| anyhow!("timed out opening the fetch stream"))??;
        let mut send = Idle::new(send, IDLE_TIMEOUT);
        let mut recv = Idle::new(recv, IDLE_TIMEOUT);
        transfer::fetch(repo, id, wants, mode, &mut send, &mut recv, progress).await
    }

    /// Pulls the mesh repo `id` into the repo at `path` from one of `sources`.
    ///
    /// Each attempt's progress is reported with the source peer's name. A
    /// clone pulls from the first source that serves it. An import asks only
    /// for the heads the repo lacks, from the first source that has any: it
    /// fetches nothing only when no connected source has any, and stops at
    /// the first refusal (see [`Refused`]).
    pub async fn pull(
        &self,
        id: &RepoId,
        sources: Vec<CloneSource>,
        path: &Path,
        mode: Mode,
        progress: &(dyn Fn(&str, TransferProgress) + Send + Sync),
    ) -> Result<FetchOutcome> {
        let repo_path = path.to_owned();
        let repo = crate::spawn_blocking(move || -> Result<_> {
            Ok(Arc::new(JjRepo::at(&repo_path)?.open()?))
        })
        .await
        .context("repo open task failed")??;

        let mut last_error = None;
        let mut in_sync = false;
        for CloneSource { peer, heads } in sources {
            if self.connection(&peer).is_none() {
                continue;
            }
            // Reset to zeroed counters before each attempt, so a fallback
            // to this source is visible.
            let peer_name = self.peer_name(&peer);
            let sink = |transfer| progress(&peer_name, transfer);
            sink(TransferProgress::start(TransferPhase::Ops));

            let wants = match mode {
                Mode::Plain(_) => heads,
                Mode::Import => {
                    let repo = repo.clone();
                    let wants = crate::spawn_blocking(move || {
                        let wants = repo.missing_heads_exact(&heads)?;
                        // The fetch checks only the wants.
                        let held: Vec<OperationId> = heads
                            .into_iter()
                            .filter(|head| !wants.contains(head))
                            .collect();
                        if !held.is_empty() {
                            transfer::check_held(&repo, &held)?;
                        }
                        anyhow::Ok(wants)
                    })
                    .await
                    .context("head check task failed")??;
                    if wants.is_empty() {
                        in_sync = true;
                        continue;
                    }
                    wants
                }
            };
            match self
                .fetch(&peer, &repo, id, &wants, mode, ProgressSink::new(&sink))
                .await
            {
                Ok(outcome) => return Ok(outcome),
                Err(err) if err.downcast_ref::<Refused>().is_some() => return Err(err),
                Err(err) => {
                    let err = err.context(format!("pull from {peer_name} failed"));
                    warn!("pull attempt failed: {err:#}");
                    last_error = Some(err);
                }
            }
        }
        match last_error {
            Some(err) => Err(err),
            None if in_sync => Ok(FetchOutcome {
                ops: 0,
                git_objects: 0,
            }),
            None => Err(anyhow!("no usable source peer")),
        }
    }

    /// The live connection to a peer, for opening fetch streams.
    fn connection(&self, peer: &EndpointId) -> Option<Connection> {
        let state = self.state.lock().unwrap();
        state.peers.get(peer).map(|sender| sender.conn.clone())
    }
}
