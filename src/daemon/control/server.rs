//! Server side of the control socket: the listener, the per-connection
//! request handlers, and the daemon context they act on.

use std::{
    fs::{self, File, TryLockError},
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use iroh::Endpoint;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _},
    net::{UnixListener, UnixStream},
    sync::{broadcast::error::RecvError, watch},
};
use tracing::{debug, info, warn};

use super::{
    protocol::{
        BUILD, CLIENT_TIMEOUT, ClonableRepo, ConflictStatus, LogsStart, MAX_BUILD_SIZE,
        MAX_MESSAGE_SIZE, PeerReport, Request, Response, Status,
    },
    pull,
};
use crate::{
    config::{ConfigDir, Repo, RepoId},
    daemon::{
        backoff::Backoff,
        bare::BareRepos,
        hub::SyncHub,
        logs::{LogBuffer, Subscription},
        pairing::Pairing,
        peers::PeerSet,
        repos::RepoSet,
        store::MeshStore,
    },
    net::{
        pair,
        wire::{read_message, write_message},
    },
    repo::{JjRepo, transfer::Mode},
};

/// Time budget for a whole pairing exchange, from dialing to completion.
const PAIRING_TIMEOUT: Duration = Duration::from_mins(1);

/// Initial retry delay after an accept error, escalating to the max.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);
const ACCEPT_ERROR_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Everything the control handlers need from the daemon.
#[derive(Debug)]
pub struct ControlContext {
    pub endpoint: Endpoint,
    pub started: SystemTime,
    pub peers: Arc<PeerSet>,
    pub repos: Arc<RepoSet>,
    pub hub: Arc<SyncHub>,
    pub store: Arc<MeshStore>,
    pub bare: Arc<BareRepos>,
    pub pairing: Arc<Pairing>,
    pub logs: LogBuffer,
    /// The jj version found on PATH at daemon start, for status warnings.
    pub jj_version: Option<String>,
}

impl ControlContext {
    /// Snapshots the daemon state.
    fn status(&self) -> Status {
        let state = self.store.snapshot();
        let peers = self.peers.statuses(&state);
        // Peer-related entries are resolved to (and filtered by) the
        // paired name: hub state recorded for a since-unpaired peer can no
        // longer be acted on, and the endpoint is not ours to show.
        let peer_name = |peer: &iroh::EndpointId| {
            peers
                .iter()
                .find(|status| &status.endpoint == peer)
                .map(|status| status.name.clone())
        };
        let conflicts = state
            .name_conflicts()
            .into_iter()
            .map(|(name, repos)| ConflictStatus {
                name: name.to_owned(),
                repos: repos.into_iter().cloned().collect(),
            })
            .collect();
        let peer_reports = self
            .hub
            .peer_reports()
            .into_iter()
            .filter_map(|(peer, report)| {
                Some(PeerReport {
                    peer: peer_name(&peer)?,
                    report,
                })
            })
            .collect();
        let holders = state
            .mesh_repo_names()
            .map(|(id, _)| {
                let names = state.holders(id).into_iter().map(str::to_owned);
                (id.clone(), names.collect())
            })
            .collect();
        let available = state
            .clonable_repos()
            .map(|(id, name)| ClonableRepo {
                id: id.clone(),
                name: name.to_owned(),
            })
            .collect();

        Status {
            name: state.machine.name,
            server: state.machine.server,
            endpoint: self.endpoint.secret_key().public(),
            uptime_secs: self.started.elapsed().unwrap_or_default().as_secs(),
            jj_version: self.jj_version.clone(),
            peers,
            repos: self.repos.statuses(),
            available,
            holders,
            conflicts,
            peer_reports,
        }
    }
}

/// Server side of the control socket.
///
/// Dropping the server removes the socket file, covering both graceful
/// shutdown and early setup errors.
#[derive(Debug)]
pub struct ControlServer {
    listener: UnixListener,
    path: PathBuf,
    /// Exclusive lock held for the daemon's lifetime; this is the
    /// single-daemon guard (the socket file alone cannot arbitrate
    /// concurrent starts).
    _lock: File,
}

impl ControlServer {
    /// Binds the control socket, also acting as the single-daemon guard.
    pub fn bind(dir: &ConfigDir) -> Result<Self> {
        let path = dir.socket_path().to_owned();

        let lock_path = path.with_extension("lock");
        let lock = File::create(&lock_path)
            .with_context(|| format!("cannot create {}", lock_path.display()))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                bail!("another jj-mesh daemon is already running");
            }
            Err(TryLockError::Error(err)) => {
                return Err(err).with_context(|| format!("cannot lock {}", lock_path.display()));
            }
        }

        // Bind on a temporary path and rename into place: the socket is
        // never observable with permissive modes, and a stale socket left
        // by a crash is replaced atomically.
        let tmp = path.with_extension("sock.tmp");
        let _ = fs::remove_file(&tmp);
        let listener = UnixListener::bind(&tmp)
            .with_context(|| format!("cannot bind control socket {}", tmp.display()))?;
        fs::set_permissions(&tmp, std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        fs::rename(&tmp, &path)
            .with_context(|| format!("cannot move control socket to {}", path.display()))?;

        Ok(ControlServer {
            listener,
            path,
            _lock: lock,
        })
    }

    /// Serves control requests forever. Clients are greeted right away,
    /// and their requests wait until the daemon publishes its `ctx`.
    pub async fn serve(self, ctx: watch::Receiver<Option<Arc<ControlContext>>>) -> ! {
        let mut backoff = Backoff::new(ACCEPT_ERROR_BACKOFF, ACCEPT_ERROR_BACKOFF_MAX);

        loop {
            match self.listener.accept().await {
                Ok((stream, _)) => {
                    backoff.reset();
                    tokio::spawn(handle_client(stream, ctx.clone()));
                }
                Err(err) => {
                    // Persistent errors (e.g. fd exhaustion) escalate the
                    // retry delay instead of hot-logging forever.
                    warn!("control socket accept failed: {err}");
                    tokio::time::sleep(backoff.next_delay()).await;
                }
            }
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Answers one client connection.
async fn handle_client(
    mut stream: UnixStream,
    mut ctx: watch::Receiver<Option<Arc<ControlContext>>>,
) {
    if let Err(err) = write_message(&mut stream, &BUILD, MAX_BUILD_SIZE).await {
        return debug!("control client error: {err}");
    }
    let request =
        match tokio::time::timeout(CLIENT_TIMEOUT, read_message(&mut stream, MAX_MESSAGE_SIZE))
            .await
        {
            Ok(Ok(request)) => request,
            Ok(Err(err)) => return debug!("control client error: {err}"),
            Err(_) => return debug!("control client timed out"),
        };
    let ctx = match ctx.wait_for(Option::is_some).await {
        Ok(ctx) => ctx.clone().expect("waited for the context"),
        // The daemon failed to start.
        Err(_) => return,
    };

    // PairJoin, CloneRepo, ImportRepo, Logs and HoldWorkspace own their
    // stream (client-cancel handling, streaming for pulls and logs, and the
    // hold lasting as long as the connection); the rest return a single
    // response and share one error conversion.
    let served = match request {
        Request::Status => reply(&mut stream, Ok(Response::Status(ctx.status()))).await,
        Request::PairHost => reply(&mut stream, pair_host(&ctx).await).await,
        Request::PairJoin { ticket } => pair_join(&mut stream, &ctx, &ticket).await,
        Request::CloneRepo { name, path } => {
            pull::pull_repo(&mut stream, &ctx, &name, &path, Mode::CLONE).await
        }
        Request::AddRepo { name, path } => {
            reply(&mut stream, add_repo(&ctx, name, path).await).await
        }
        Request::RemoveRepo { name } => reply(&mut stream, remove_repo(&ctx, &name)).await,
        Request::RemovePeer { peer } => reply(&mut stream, remove_peer(&ctx, &peer)).await,
        Request::ForgetRepo { name } => reply(&mut stream, forget_repo(&ctx, &name)).await,
        Request::RenameMachine { name } => reply(&mut stream, rename_machine(&ctx, &name)).await,
        Request::Logs { follow } => stream_logs(&mut stream, &ctx, follow).await,
        Request::SetServer { server } => reply(&mut stream, set_server(&ctx, server)).await,
        Request::HoldWorkspace { repo, workspace } => {
            hold_workspace(&mut stream, &ctx, &repo, &workspace).await
        }
        Request::RenameRepo { name, new } => {
            reply(&mut stream, rename_repo(&ctx, &name, &new)).await
        }
        Request::StoreRepo { repo } => reply(&mut stream, store_repo(&ctx, &repo).await).await,
        Request::ImportRepo { name, path } => {
            pull::pull_repo(&mut stream, &ctx, &name, &path, Mode::Import).await
        }
    };

    if let Err(err) = served {
        debug!("control client error: {err}");
    }
}

/// Sends a handler's outcome, turning any failure into an error response so
/// every handler does not repeat the conversion.
async fn reply(stream: &mut UnixStream, result: Result<Response>) -> Result<()> {
    let response = result.unwrap_or_else(|err| Response::error(&err));
    respond(stream, &response).await
}

/// Writes a response, bounded so a client that stopped reading cannot park
/// the daemon task.
pub(super) async fn respond(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    response: &Response,
) -> Result<()> {
    tokio::time::timeout(
        CLIENT_TIMEOUT,
        write_message(stream, response, MAX_MESSAGE_SIZE),
    )
    .await
    .map_err(|_| anyhow!("control client stopped reading"))?
}

/// Hosts a pairing: issues a fresh one-time ticket, revoking any
/// outstanding one. The exchange itself runs in the daemon once the other
/// machine redeems the ticket.
async fn pair_host(ctx: &ControlContext) -> Result<Response> {
    let ticket = ctx.pairing.host().await?;
    Ok(Response::PairTicket(ticket.to_string()))
}

/// Joins a pairing hosted by another machine. Aborts the exchange when the
/// client disconnects, so a cancelled join cannot pair behind the user's
/// back.
async fn pair_join(stream: &mut UnixStream, ctx: &ControlContext, ticket: &str) -> Result<()> {
    let (mut read_half, mut write_half) = stream.split();

    let exchange = async {
        let ticket: pair::PairTicket = ticket.parse()?;
        pair::join(&ctx.endpoint, &ticket, &ctx.store.snapshot()).await
    };
    let result = tokio::select! {
        result = tokio::time::timeout(PAIRING_TIMEOUT, exchange) => result.unwrap_or_else(|_| {
            Err(anyhow!("pairing timed out after {}s", PAIRING_TIMEOUT.as_secs()))
        }),
        () = client_gone(&mut read_half) => {
            info!("pairing cancelled by the client");
            return Ok(());
        }
    };

    let persisted = result.and_then(|peer| {
        ctx.store.add_paired_peer(&peer)?;
        Ok(peer)
    });
    let response = match persisted {
        Ok(peer) => {
            info!(peer = %peer.name, "paired");
            Response::Paired {
                name: peer.name,
                endpoint: peer.endpoint,
            }
        }
        Err(err) => Response::error(&err),
    };

    respond(&mut write_half, &response).await
}

/// Registers the repo at `path` under `name` with a fresh id. The path is
/// validated to be a mesh-compatible repo here, not just in the CLI: the
/// daemon is the authority, and registering an invalid path would only
/// surface later as a watch failure. Storing the discovered main workspace
/// root (canonicalized) also keeps two spellings of one repo, or two of its
/// workspaces, from registering twice. Its git object hash goes to the mesh
/// record, so clones and bare repos use the same.
async fn add_repo(ctx: &ControlContext, name: String, path: PathBuf) -> Result<Response> {
    let (root, object_hash) = crate::spawn_blocking(move || -> Result<_> {
        let repo = JjRepo::discover(&path)?;
        let object_hash = repo.open()?.object_hash()?;
        Ok((repo.root().to_owned(), object_hash))
    })
    .await
    .context("repo validation task failed")??;

    ctx.store.update(|state| {
        let repo = Repo {
            path: root,
            bare: false,
        };
        state.add_repo(RepoId::generate(), name, repo, object_hash)
    })?;
    Ok(Response::RepoAdded)
}

/// Removes a repo from the mesh; the repo set stops watching it here and
/// the gossip propagates the removal to the other machines.
fn remove_repo(ctx: &ControlContext, name: &str) -> Result<Response> {
    let was_local = ctx
        .store
        .update(|state| state.remove_repo(&state.resolve_repo(name)?))?;
    info!(repo = %name, "repo removed from the mesh");
    Ok(Response::RepoRemoved { was_local })
}

/// Renames a mesh repo; the gossip propagates the new name to the other
/// machines.
fn rename_repo(ctx: &ControlContext, name: &str, new: &str) -> Result<Response> {
    ctx.store
        .update(|state| state.rename_repo(&state.resolve_repo(name)?, new.to_owned()))?;
    info!(repo = %new, from = %name, "repo renamed");
    Ok(Response::RepoRenamed)
}

/// Unregisters a repo on this machine only: the repo set stops watching
/// it, announcements stop, and the mesh record stays untouched (no gossip
/// change), so the repo remains clonable here.
fn forget_repo(ctx: &ControlContext, name: &str) -> Result<Response> {
    let state = ctx.store.snapshot();
    let id = state.resolve_repo(name)?;
    let missing = state
        .repos
        .get(&id)
        .is_some_and(|repo| JjRepo::is_missing(&repo.path));
    let repo = ctx.store.update(|state| state.forget_repo(&id, missing))?;
    info!(repo = %name, "repo forgotten locally");
    Ok(Response::RepoForgotten { path: repo.path })
}

/// Moves the storage of a registered repo to a bare repo (see
/// `daemon::bare`).
async fn store_repo(ctx: &ControlContext, name: &str) -> Result<Response> {
    let id = ctx.store.snapshot().resolve_repo(name)?;
    let path = ctx.bare.store(&ctx.store, &id).await?;
    info!(repo = %name, "repo moved to a bare repo");
    Ok(Response::RepoStored { path })
}

/// Tombstones a paired peer; the peer set disconnects it immediately and
/// the gossip propagates the removal.
fn remove_peer(ctx: &ControlContext, peer: &str) -> Result<Response> {
    let endpoint = ctx.store.update(|state| state.remove_peer(peer))?;
    info!(peer = %peer, "peer removed");
    Ok(Response::PeerRemoved(endpoint))
}

/// Renames this machine; the store gossips the change.
fn rename_machine(ctx: &ControlContext, name: &str) -> Result<Response> {
    ctx.store
        .update(|state| state.rename_machine(name.to_owned()))?;
    info!(machine = %name, "machine renamed");
    Ok(Response::MachineRenamed)
}

/// Switches server mode; the store gossips the role.
fn set_server(ctx: &ControlContext, server: bool) -> Result<Response> {
    ctx.store.update(|state| state.set_server(server))?;
    info!(server, "server mode switched");
    Ok(Response::ServerSet)
}

/// Holds back the workspace task of `workspace` in `repo` until the client
/// disconnects, which also covers a creator that crashed.
async fn hold_workspace(
    stream: &mut UnixStream,
    ctx: &ControlContext,
    repo: &str,
    workspace: &str,
) -> Result<()> {
    let state = ctx.store.snapshot();
    let hold = state.resolve_repo(repo).and_then(|id| {
        ensure!(
            state.repos.contains_key(&id),
            "{repo} is not registered on this machine"
        );
        ctx.repos.hold(&id, workspace)
    });
    let _hold = match hold {
        Ok(hold) => hold,
        Err(err) => return reply(stream, Err(err)).await,
    };
    respond(stream, &Response::WorkspaceHeld).await?;
    client_gone(stream).await;
    Ok(())
}

/// Streams the buffered daemon events, then the new ones when following,
/// until the client disconnects. Writes are unbounded: a follower may sit
/// behind a paused pager, and a gone one fails the write.
async fn stream_logs(stream: &mut UnixStream, ctx: &ControlContext, follow: bool) -> Result<()> {
    let (mut read_half, mut write_half) = stream.split();
    let mut send =
        async |response| write_message(&mut write_half, &response, MAX_MESSAGE_SIZE).await;
    let Subscription {
        entries,
        dropped,
        mut live,
    } = ctx.logs.subscribe();

    send(Response::LogsStart(LogsStart {
        uptime_secs: ctx.started.elapsed().unwrap_or_default().as_secs(),
        dropped,
        backlog: entries.len() as u64,
    }))
    .await?;
    for entry in entries {
        send(Response::Log(entry)).await?;
    }
    if !follow {
        return Ok(());
    }

    loop {
        let response = tokio::select! {
            entry = live.recv() => match entry {
                Ok(entry) => Response::Log(entry),
                Err(RecvError::Lagged(missed)) => Response::LogsSkipped(missed),
                Err(RecvError::Closed) => return Ok(()),
            },
            () = client_gone(&mut read_half) => return Ok(()),
        };
        send(response).await?;
    }
}

/// Resolves when the client closes its end of the connection.
pub(super) async fn client_gone(read: &mut (impl AsyncRead + Unpin)) {
    let mut buf = [0u8; 64];
    loop {
        match read.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            // Ignore stray bytes: requests are one-per-connection.
            Ok(_) => {}
        }
    }
}
