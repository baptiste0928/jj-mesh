//! The pull handler of clones and imports.
//!
//! It pulls a mesh repo from an announcing peer, registers it, and streams
//! progress frames to the client while the pull runs. A clone pulls into a
//! fresh repo, an import into an existing one, which is validated first and
//! refused when the merge would be destructive (see [`transfer::Refused`]).

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use pollster::FutureExt as _;
use tokio::net::UnixStream;
use tracing::info;

use super::{
    protocol::{CLONE_PROGRESS_INTERVAL, CloneProgress, Response},
    server::{ControlContext, client_gone, respond},
};
use crate::{
    config::Repo,
    daemon::bare::PullGuard,
    hint::hinted,
    repo::{
        JjRepo,
        transfer::{self, Mode},
    },
};

/// Pulls the mesh repo `name` into the repo at `path`, streaming progress.
///
/// The repo is freshly initialized for a clone, or existing for an import
/// (`mode`). Stops the pull when the client disconnects (or stops reading
/// progress): the pull only exists for the CLI that asked, and it must not
/// register a repo behind a gone user's back. Work already handed to a
/// blocking thread (a pack ingest, the apply with its index build, the
/// longest such work on a large pull) still finishes: the repo may gain
/// unpublished objects, and a cancelled import may even have merged the
/// mesh history, which a new import then registers. The repo is never
/// registered.
pub(super) async fn pull_repo(
    stream: &mut UnixStream,
    ctx: &ControlContext,
    name: &str,
    path: &Path,
    mode: Mode,
) -> Result<()> {
    let (mut read_half, mut write_half) = stream.split();
    // Seeded before the pull so the heartbeat covers the whole handler,
    // validation and dialing included: the CLI treats a silent gap over
    // its idle budget as a dead daemon.
    let progress = tokio::sync::watch::Sender::new(CloneProgress {
        peer: String::new(),
        transfer: transfer::TransferProgress::start(transfer::TransferPhase::Ops),
    });

    let pull = pull_and_register(ctx, name, path, mode, &progress);
    tokio::pin!(pull);
    let mut heartbeat = tokio::time::interval(CLONE_PROGRESS_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let response = loop {
        tokio::select! {
            result = &mut pull => {
                break result.unwrap_or_else(|err| Response::error(&err));
            }
            _ = heartbeat.tick() => {
                let latest = progress.borrow().clone();
                if respond(&mut write_half, &Response::CloneProgress(latest)).await.is_err() {
                    // A client too stalled to drain cosmetic frames is as
                    // gone as a disconnected one (and the failed write may
                    // have desynced the framing anyway).
                    info!("pull cancelled: the client stopped reading");
                    return Ok(());
                }
            }
            () = client_gone(&mut read_half) => {
                info!("pull cancelled by the client");
                return Ok(());
            }
        }
    };
    respond(&mut write_half, &response).await
}

/// The pull work itself: validate, pull, register (see [`pull_repo`]).
async fn pull_and_register(
    ctx: &ControlContext,
    name: &str,
    path: &Path,
    mode: Mode,
    progress: &tokio::sync::watch::Sender<CloneProgress>,
) -> Result<Response> {
    let state = ctx.store.snapshot();
    let id = state.resolve_repo(name)?;
    // A server holds every mesh repo in a bare repo, which no import
    // registers next to.
    ensure!(
        mode != Mode::Import || !state.machine.server,
        "cannot import on a server, which holds every mesh repo in a bare repo",
    );
    let _pull = ctx
        .bare
        .reserve(&id)
        .map(PullGuard::waking)
        .ok_or_else(|| {
            hinted(
                format!(
                    "{} is already being pulled on this machine",
                    state.repo_name(&id).unwrap_or(name)
                ),
                "Retry once the pull is done",
            )
        })?;
    let sources = ctx.hub.clone_sources(&id, name)?;
    let path = match mode {
        Mode::Plain(_) => path.to_owned(),
        Mode::Import => check_import(path).await?,
    };
    let repo = Repo {
        path: path.clone(),
        bare: false,
    };

    // Fail before the (long) pull when the registration cannot succeed.
    // Only the re-check inside the `store.update` below is authoritative:
    // the state may change during the pull.
    state.check_clone(&id, repo.clone())?;

    // The progress publishes latest-wins into the watch; the connection
    // task samples and forwards it on its heartbeat.
    let sink = |peer: &str, transfer| {
        progress.send_replace(CloneProgress {
            peer: peer.to_owned(),
            transfer,
        });
    };
    let outcome = ctx.hub.pull(&id, sources, &path, mode, &sink).await?;

    ctx.store.update(|state| state.add_clone(id, repo))?;
    Ok(Response::Cloned {
        ops: outcome.ops as u64,
        git_objects: outcome.git_objects as u64,
    })
}

/// Validates the existing repo at `path` for an import.
///
/// It must pass the checks a watch runs (see
/// [`crate::repo::OpenRepo::self_check`]); the transfer refuses another git
/// object hash. Returns its main workspace root, the path to register.
async fn check_import(path: &Path) -> Result<PathBuf> {
    let path = path.to_owned();
    crate::spawn_blocking(move || -> Result<_> {
        let repo = JjRepo::discover(&path)?;
        repo.open()?.self_check().block_on()?;
        Ok(repo.root().to_owned())
    })
    .await
    .context("repo validation task failed")?
}
