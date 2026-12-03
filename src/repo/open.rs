//! jj_lib-backed access to a repo's stores, scoped to what sync needs.
//!
//! [`OpenRepo`] wraps a [`RepoLoader`] and exposes op-head enumeration, op
//! DAG walking, op/view transfer primitives and the git backend. It never
//! loads a full repo; the commit index is built only by the explicit
//! builds (see [`OpenRepo::build_commit_indexes`]).
//!
//! Invariants:
//! - Ops and views replicate as raw stored bytes under the sender's ids
//!   (see [`super::transfer`]), written through [`RawWriteBatch`].
//! - The root operation is never transferred; it is identical in every repo.
//!
//! jj's store traits are async in signature only: every call does blocking
//! file I/O underneath (writes even fsync). Fine for single ops; bulk work
//! (initial replication, catch-up) must run on a blocking thread, and the
//! raw byte reads/writes here are plain blocking I/O.

use std::{
    collections::{BTreeSet, HashSet},
    path::{Path, PathBuf},
    sync::LazyLock,
    time::{Duration, Instant},
};

use anyhow::{Context as _, Result, anyhow, ensure};
use futures::TryStreamExt as _;
use jj_lib::{
    backend::CommitId,
    config::StackedConfig,
    default_backend_factories::default_backend_factories,
    default_index::DefaultIndexStore,
    git_backend::GitBackend,
    index::MutableIndex,
    lock::FileLock,
    object_id::{HexPrefix, ObjectId, PrefixResolution},
    op_store::{Operation, OperationId, View, ViewId},
    op_walk,
    repo::RepoLoader,
    revset::{GENERATION_RANGE_FULL, PARENTS_RANGE_FULL, ResolvedExpression},
    settings::UserSettings,
    workspace_store::WorkspaceStore,
};
use pollster::FutureExt as _;
use tracing::warn;

use super::{JjRepo, write::RawWriteBatch};
use crate::config::ObjectHash;

/// A repo opened through jj_lib, ready for sync operations.
///
/// One long-lived instance per registered repo; all methods take `&self` and
/// are safe under concurrent jj commands (jj's stores are designed for
/// multiple writers, see its concurrency docs).
pub struct OpenRepo {
    repo: JjRepo,
    loader: RepoLoader,
}

impl std::fmt::Debug for OpenRepo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenRepo")
            .field("root", &self.repo.root())
            .finish_non_exhaustive()
    }
}

/// How long [`OpenRepo::lock_git_import_export`] waits for a jj command,
/// and how often it retries meanwhile.
const LOCK_TIMEOUT: Duration = Duration::from_mins(1);
const LOCK_RETRY: Duration = Duration::from_millis(50);

/// jj settings shared by every opened repo: jj's built-in defaults only.
/// The daemon must not depend on the user's jj configuration; settings
/// affect commit creation and merges, neither of which happens here.
static SETTINGS: LazyLock<Result<UserSettings, String>> = LazyLock::new(|| {
    UserSettings::from_config_and_home_dir(StackedConfig::with_defaults(), None)
        .map_err(|err| err.to_string())
});

/// The shared built-in-defaults jj settings (see [`SETTINGS`]).
pub(super) fn settings() -> Result<&'static UserSettings> {
    SETTINGS
        .as_ref()
        .map_err(|err| anyhow!("cannot build jj settings: {err}"))
}

impl OpenRepo {
    /// Opens the stores of a validated repo.
    pub(super) fn open(repo: JjRepo) -> Result<Self> {
        let settings = settings()?;
        let loader = RepoLoader::init_from_file_system(
            settings,
            &repo.repo_dir(),
            &default_backend_factories(),
        )
        .with_context(|| format!("cannot open jj repo at {}", repo.root().display()))?;

        ensure!(
            loader.store().backend_impl::<GitBackend>().is_some(),
            "{} does not use the git commit backend",
            repo.root().display(),
        );
        Ok(OpenRepo { repo, loader })
    }

    /// The validated repo on disk.
    pub(super) fn jj(&self) -> &JjRepo {
        &self.repo
    }

    /// The store recording this machine's workspace roots.
    pub(super) fn workspace_store(&self) -> &dyn WorkspaceStore {
        self.loader.workspace_store().as_ref()
    }

    /// The id of the root operation, common to all repos.
    pub fn root_operation_id(&self) -> &OperationId {
        self.loader.op_store().root_operation_id()
    }

    /// Current heads of the op log (multiple when divergent).
    pub async fn op_heads(&self) -> Result<Vec<OperationId>> {
        Ok(self.loader.op_heads_store().get_op_heads().await?)
    }

    /// Whether the op store contains the given operation. A single stat, no
    /// object read.
    pub async fn has_operation(&self, id: &OperationId) -> Result<bool> {
        // Stored ids all have the store's fixed hash length; anything else
        // is absent by construction. Checked here because a shorter id would
        // otherwise be treated as a prefix and could match a different op.
        if id.as_bytes().len() != self.root_operation_id().as_bytes().len() {
            return Ok(false);
        }
        let resolution = self
            .loader
            .op_store()
            .resolve_operation_id_prefix(&HexPrefix::from_id(id))
            .await?;
        Ok(matches!(resolution, PrefixResolution::SingleMatch(_)))
    }

    /// The announced heads that are not stored or not published. Blocking.
    pub fn missing_heads(&self, announced: &[OperationId]) -> Result<Vec<OperationId>> {
        self.missing_heads_within(announced, 1 << 16)
    }

    /// [`Self::missing_heads`] walking the whole op log. Blocking.
    ///
    /// An import's refused heads stay stored but unpublished: past the
    /// budget, they would count as published.
    pub fn missing_heads_exact(&self, announced: &[OperationId]) -> Result<Vec<OperationId>> {
        self.missing_heads_within(announced, usize::MAX)
    }

    /// [`Self::missing_heads`] walking at most `budget` ops. Blocking.
    fn missing_heads_within(
        &self,
        announced: &[OperationId],
        budget: usize,
    ) -> Result<Vec<OperationId>> {
        let mut missing: HashSet<&OperationId> = HashSet::new();
        let mut unreached: HashSet<&OperationId> = HashSet::new();
        for head in announced {
            if head == self.root_operation_id() {
                continue;
            }
            if self.has_operation(head).block_on()? {
                unreached.insert(head);
            } else {
                missing.insert(head);
            }
        }

        // A stored head is published if it is an op head or an ancestor of
        // one; an interrupted apply leaves stored, unpublished heads. Past
        // the budget the remaining heads count as published: publishing an
        // ancestor of a local head would create a divergence.
        let heads = self.op_heads().block_on()?;
        let mut visited: HashSet<OperationId> = heads.iter().cloned().collect();
        let mut stack = heads;
        let mut budget = budget;
        while let Some(current) = stack.pop() {
            unreached.remove(&current);
            if unreached.is_empty() {
                break;
            }
            if budget == 0 {
                unreached.clear();
                break;
            }
            budget -= 1;
            for parent in self.read_operation(&current).block_on()?.parents {
                if parent != *self.root_operation_id() && visited.insert(parent.clone()) {
                    stack.push(parent);
                }
            }
        }
        missing.extend(unreached);

        Ok(announced
            .iter()
            .filter(|head| missing.contains(head))
            .cloned()
            .collect())
    }

    pub async fn read_operation(&self, id: &OperationId) -> Result<Operation> {
        Ok(self.loader.op_store().read_operation(id).await?)
    }

    /// The working-copy commit of `workspace` in the view of operation
    /// `op`, `None` when the view has no such workspace.
    pub async fn wc_commit_id(
        &self,
        op: &OperationId,
        workspace: &str,
    ) -> Result<Option<CommitId>> {
        let view = self.load_operation(op).await?.view().await?;
        Ok(view.get_wc_commit_id(workspace.as_ref()).cloned())
    }

    /// The workspaces named in the views of `ops`.
    pub async fn workspace_names(&self, ops: &[OperationId]) -> Result<BTreeSet<String>> {
        let mut names = BTreeSet::new();
        for op in ops {
            let view = self.load_operation(op).await?.view().await?;
            names.extend(
                view.wc_commit_ids()
                    .keys()
                    .map(|name| name.as_str().to_owned()),
            );
        }
        Ok(names)
    }

    /// Loads an operation as jj_lib's handle, for its walks and views.
    pub async fn load_operation(&self, id: &OperationId) -> Result<jj_lib::operation::Operation> {
        Ok(self.loader.load_operation(id).await?)
    }

    /// The commit index covering every op in `ops`, merged as jj does to
    /// merge their views; each op's index is built first when missing.
    /// Blocking.
    pub fn merged_index(
        &self,
        ops: &[jj_lib::operation::Operation],
    ) -> Result<Box<dyn MutableIndex>> {
        let index_at = |op| {
            self.loader
                .index_store()
                .get_index_at_op(op, self.loader.store())
                .block_on()
        };
        let (first, rest) = ops
            .split_first()
            .ok_or_else(|| anyhow!("no operation to index"))?;
        let mut index = index_at(first)?.start_modification();
        for op in rest {
            index.merge_in(index_at(op)?.as_ref())?;
        }
        Ok(index)
    }

    /// The `roots..heads` revset (ancestors of `heads` that are not
    /// ancestors of `roots`), parents first, over the commit index of
    /// `ops`. Roots outside that index are ignored; heads outside it are
    /// an error. Blocking.
    pub fn commit_range(
        &self,
        ops: &[jj_lib::operation::Operation],
        roots: &[CommitId],
        heads: &[CommitId],
    ) -> Result<Vec<CommitId>> {
        let index = self.merged_index(ops)?;
        let index = index.as_index();
        let mut known = Vec::with_capacity(roots.len());
        for root in roots {
            if index.has_id(root).block_on()? {
                known.push(root.clone());
            }
        }
        for head in heads {
            ensure!(
                index.has_id(head).block_on()?,
                "commit {} is not in the operation log",
                head.hex(),
            );
        }
        let range = ResolvedExpression::Range {
            roots: Box::new(ResolvedExpression::Commits(known)),
            heads: Box::new(ResolvedExpression::Commits(heads.to_vec())),
            generation: GENERATION_RANGE_FULL,
            parents_range: PARENTS_RANGE_FULL,
        };
        let revset = index.evaluate_revset(&range, self.loader.store())?;
        // Index order is topological, children first.
        let mut commits: Vec<CommitId> = revset.stream().try_collect().block_on()?;
        commits.reverse();
        Ok(commits)
    }

    /// Builds the commit index at the given operation, incrementally from
    /// the nearest indexed ancestor operation (the same build `jj debug
    /// reindex` runs, minus the wipe). Without it, the next jj command
    /// loading the operation pays for the build itself; after a clone
    /// that covers the entire replicated history. Not free even when the
    /// op is already indexed (it loads the whole index into memory), so
    /// callers should check [`Self::has_commit_index`] first. Blocking.
    pub fn build_commit_index(&self, id: &OperationId) -> Result<()> {
        let Some(index_store) = self.default_index_store() else {
            return Ok(());
        };
        let data = self.loader.op_store().read_operation(id).block_on()?;
        let operation =
            jj_lib::operation::Operation::new(self.loader.op_store().clone(), id.clone(), data);
        index_store
            .build_index_at_operation(&operation, self.loader.store())
            .block_on()
            .with_context(|| format!("cannot build commit index at {}", id.hex()))?;
        Ok(())
    }

    /// Builds the commit index for each operation in turn (see
    /// [`Self::build_commit_index`]), serialized process-wide: a build
    /// with no indexed ancestor materializes the entire history in
    /// memory, and repos building concurrently would multiply that peak.
    /// Failures only warn: a missing index costs the next jj command
    /// time, not correctness. Blocking.
    pub fn build_commit_indexes(&self, ids: &[OperationId]) {
        static BUILD_SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
        let _slot = BUILD_SLOT
            .acquire()
            .block_on()
            .expect("the build slot is never closed");
        for id in ids {
            if let Err(err) = self.build_commit_index(id) {
                warn!("cannot index operation {}: {err:#}", id.hex());
            }
        }
    }

    /// Whether a commit index is already built for the operation, meaning
    /// jj loads it there instead of building it. A single stat of the
    /// default index store's op-link file; the layout is private to jj
    /// but stable, and the exact `jj-lib` pin protects it (same spirit as
    /// the raw op-store writes). Another index backend indexes on its own
    /// terms and counts as built.
    // Async to match the sibling store queries, though the stat needs no
    // await.
    #[expect(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn has_commit_index(&self, id: &OperationId) -> bool {
        if self.default_index_store().is_none() {
            return true;
        }
        self.repo
            .repo_dir()
            .join("index")
            .join("op_links")
            .join(id.hex())
            .is_file()
    }

    /// The operations among `ids` with no commit index built yet.
    pub async fn unindexed(&self, ids: &[OperationId]) -> Vec<OperationId> {
        let mut missing = Vec::new();
        for id in ids {
            if !self.has_commit_index(id).await {
                missing.push(id.clone());
            }
        }
        missing
    }

    /// The default index store, `None` when another backend indexes on
    /// its own terms.
    fn default_index_store(&self) -> Option<&DefaultIndexStore> {
        self.loader
            .index_store()
            .downcast_ref::<DefaultIndexStore>()
    }

    pub async fn read_view(&self, id: &ViewId) -> Result<View> {
        Ok(self.loader.op_store().read_view(id).await?)
    }

    pub async fn has_view(&self, id: &ViewId) -> Result<bool> {
        use jj_lib::op_store::OpStoreError;
        match self.loader.op_store().read_view(id).await {
            Ok(_) => Ok(true),
            Err(OpStoreError::ObjectNotFound { .. }) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    /// Reads an operation's raw stored bytes, for byte-verbatim
    /// replication to a peer.
    pub fn read_operation_bytes(&self, id: &OperationId) -> Result<Vec<u8>> {
        read_raw(&self.op_store_dir().join("operations"), id)
    }

    /// Reads a view's raw stored bytes (see
    /// [`Self::read_operation_bytes`]).
    pub fn read_view_bytes(&self, id: &ViewId) -> Result<Vec<u8>> {
        read_raw(&self.op_store_dir().join("views"), id)
    }

    /// Starts a batch of replicated raw object writes (see
    /// [`RawWriteBatch`]).
    pub fn raw_write_batch(&self) -> RawWriteBatch<'_> {
        RawWriteBatch::new(self)
    }

    /// Rejects replicated ids the store could never have produced: wrong
    /// length, or the all-zeros root id, which jj synthesizes instead of
    /// storing.
    pub(super) fn check_replicated_id(&self, kind: &str, id: &impl ObjectId) -> Result<()> {
        let root = self.root_operation_id().as_bytes();
        ensure!(
            id.as_bytes().len() == root.len(),
            "bad {kind} id length ({})",
            id.as_bytes().len(),
        );
        ensure!(id.as_bytes() != root, "refusing to store the root {kind}");
        Ok(())
    }

    /// The simple op store's storage directory.
    pub fn op_store_dir(&self) -> PathBuf {
        self.repo.repo_dir().join("op_store")
    }

    /// Publishes `new` as an op head, removing the `old` heads it
    /// supersedes. The op and its ancestry (ops, views, commits) must
    /// already be stored; a head pointing at a missing op would make every
    /// jj command in the repo fail to load, so this is checked here.
    ///
    /// Security contract: callers must establish from *local* data that
    /// each `old` head is an ancestor of `new`. Trusting a peer's claim
    /// would let it unlist arbitrary heads (op log rollback).
    pub async fn update_op_heads(&self, old: &[OperationId], new: &OperationId) -> Result<()> {
        ensure!(
            self.has_operation(new).await?,
            "refusing to publish op head {}: operation is not stored",
            new.hex(),
        );
        self.loader
            .op_heads_store()
            .update_op_heads(old, new)
            .await?;
        Ok(())
    }

    /// Collects the ancestor operations of `heads` that are not ancestors
    /// of the `known` ops (nor the root), in parents-first order: the safe
    /// order to replicate them in. `heads` must be stored; `known` ops this
    /// repo lacks are ignored.
    pub async fn ancestors_until(
        &self,
        heads: &[OperationId],
        known: &[OperationId],
    ) -> Result<Vec<(OperationId, Operation)>> {
        let mut head_ops = Vec::with_capacity(heads.len());
        for id in heads {
            head_ops.push(self.load_operation(id).await?);
        }
        // The root op is never a root of the walk: jj's walk would then
        // load the whole op log to reach it.
        let mut root_ops = Vec::with_capacity(known.len());
        for id in known {
            if self.has_operation(id).await? {
                root_ops.push(self.load_operation(id).await?);
            }
        }
        let mut ops: Vec<jj_lib::operation::Operation> =
            op_walk::walk_ancestors_range(&head_ops, &root_ops)
                .try_collect()
                .await?;
        // jj walks children first.
        ops.reverse();
        Ok(ops
            .into_iter()
            .filter(|op| op.id() != self.root_operation_id())
            .map(|op| (op.id().clone(), op.store_operation().clone()))
            .collect())
    }

    /// Proves this build can sync the repo, at open rather than obscurely
    /// mid-sync.
    ///
    /// Its stored formats must be ones this build understands: reads every
    /// current op head and its view through the mesh codec,
    /// the same validation applied to replicated bytes. A repo written by
    /// a different jj series fails here with a pointed error.
    ///
    /// Also verifies the working-copy commits carry the `change-id` git
    /// header: change ids replicate through the git objects alone (the
    /// local extras table never leaves the machine), so a jj writing
    /// without the header would sync commits whose change identity
    /// silently diverges across the mesh. The working-copy commit is
    /// checked because it is always jj-written; commits imported from
    /// plain git legitimately lack the header and are consistent anyway
    /// (their synthetic change ids derive from the commit id).
    ///
    /// Shallow and partial git clones are refused: syncing assumes a
    /// stored commit has its whole closure, which they cut.
    pub async fn self_check(&self) -> Result<()> {
        let git = self.git();
        ensure!(
            !git.is_shallow()?,
            "the git repo is shallow, which syncing does not support. Fetch \
             its full history with `git --git-dir {} fetch --unshallow`",
            self.git_repo_path().display(),
        );
        ensure!(
            git.config_snapshot()
                .string("extensions.partialClone")
                .is_none(),
            "the git repo is a partial clone, which syncing does not support",
        );
        for head in self.op_heads().await? {
            if head == *self.root_operation_id() {
                continue;
            }
            let parse = || -> Result<()> {
                let meta = super::codec::parse_operation(&self.read_operation_bytes(&head)?)?;
                super::codec::parse_view(&self.read_view_bytes(&meta.view_id)?)?;
                Ok(())
            };
            parse().with_context(|| {
                format!(
                    "cannot decode op head {}; was the repo written by a jj \
                     release outside the supported {} series?",
                    head.hex(),
                    super::jj::supported_series(),
                )
            })?;

            let op = self.read_operation(&head).await?;
            let view = self.read_view(&op.view_id).await?;
            for wc_commit in view.wc_commit_ids.values() {
                self.check_change_id_header(wc_commit)?;
            }
        }
        Ok(())
    }

    /// Ensures a jj-written commit carries the `change-id` git header (see
    /// [`Self::self_check`]).
    fn check_change_id_header(&self, id: &CommitId) -> Result<()> {
        if self.is_root_commit(id) {
            return Ok(());
        }

        let git = self.git();
        let object = git
            .find_object(to_gix_id(id)?)
            .map_err(|err| anyhow!("cannot read working-copy commit {}: {err}", id.hex()))?;
        let commit = object
            .try_to_commit_ref()
            .map_err(|err| anyhow!("cannot decode working-copy commit {}: {err}", id.hex()))?;

        ensure!(
            jj_lib::git_backend::extract_change_id_from_commit(&commit).is_some(),
            "working-copy commit {} has no change-id header, so change ids \
             would not survive syncing; enable `git.write-change-id-header` \
             in the jj config (the default) and run any jj command in the \
             repo",
            id.hex(),
        );
        Ok(())
    }

    /// Whether `id` is jj's virtual root commit, never a real git object.
    pub(super) fn is_root_commit(&self, id: &CommitId) -> bool {
        id == self.loader.store().root_commit_id()
    }

    /// The git object hash of the repo.
    pub fn object_hash(&self) -> Result<ObjectHash> {
        ObjectHash::try_from(self.git().object_hash()).map_err(|err| anyhow!(err))
    }

    /// The git repo, reading objects raw: gix honors replacement refs by
    /// default, which would yield another object's bytes under a replaced
    /// id, while peers replicate objects by id.
    pub fn git(&self) -> gix::Repository {
        let mut git = self.git_backend().git_repo();
        git.objects.ignore_replacements = true;
        git
    }

    pub fn git_backend(&self) -> &GitBackend {
        self.loader
            .store()
            .backend_impl::<GitBackend>()
            .expect("backend type checked at open")
    }

    /// Path to the git repository holding the commit data (the `.git`
    /// directory when colocated).
    pub fn git_repo_path(&self) -> &Path {
        self.git_backend().git_repo_path()
    }

    /// Whether the repo is colocated with a user-visible `.git`.
    pub fn is_colocated(&self) -> bool {
        self.git_repo_path() == self.repo.root().join(".git")
    }

    /// Whether the git repo lives inside `.jj` with no worktree attached,
    /// where only jj writes refs. False when colocated, backed by an
    /// external git repo (`jj git init --git-repo`), or when a git worktree
    /// (a colocated secondary workspace) lets the user edit refs directly.
    /// Checked on every call: worktrees come and go without a reopen.
    pub fn owns_git_refs(&self) -> bool {
        let git = self.git_repo_path();
        if git != self.repo.repo_dir().join("store").join("git") {
            return false;
        }
        match std::fs::read_dir(git.join("worktrees")) {
            Ok(mut worktrees) => worktrees.next().is_none(),
            Err(err) => err.kind() == std::io::ErrorKind::NotFound,
        }
    }

    /// Takes jj's git import/export lock, failing after [`LOCK_TIMEOUT`].
    pub(super) fn lock_git_import_export(&self) -> Result<FileLock> {
        let path = self.repo.repo_dir().join("git_import_export.lock");
        let deadline = Instant::now() + LOCK_TIMEOUT;
        loop {
            if let Some(lock) = FileLock::try_lock(path.clone())? {
                return Ok(lock);
            }
            ensure!(
                Instant::now() < deadline,
                "jj held {} for over {LOCK_TIMEOUT:?}",
                path.display(),
            );
            std::thread::sleep(LOCK_RETRY);
        }
    }
}

/// Converts a jj commit id into a gix object id.
pub(super) fn to_gix_id(id: &CommitId) -> Result<gix::ObjectId> {
    gix::ObjectId::try_from(id.as_bytes()).map_err(|err| anyhow!("bad commit id: {err}"))
}

/// Reads a raw object file from a simple op store directory.
fn read_raw(dir: &Path, id: &impl ObjectId) -> Result<Vec<u8>> {
    let path = dir.join(id.hex());
    std::fs::read(&path).with_context(|| format!("cannot read {}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::{fs, process::Command};

    use super::*;
    use crate::testing::Fixture;

    fn open(dir: &Path) -> OpenRepo {
        JjRepo::discover(dir).unwrap().open().unwrap()
    }

    #[tokio::test]
    async fn reads_heads_and_walks_to_root() {
        let fx = Fixture::new();
        let dir = fx.init_repo("a");
        fx.jj(&dir, &["new", "-m", "second"]);
        let repo = open(&dir);

        let heads = repo.op_heads().await.unwrap();
        assert_eq!(heads.len(), 1);
        assert!(repo.has_operation(&heads[0]).await.unwrap());

        // init + describe + new, in parents-first order ending at the head.
        let ops = repo.ancestors_until(&heads, &[]).await.unwrap();
        assert!(ops.len() >= 3);
        assert_eq!(ops.last().unwrap().0, heads[0]);
        let mut seen = HashSet::new();
        for (id, op) in &ops {
            for parent in &op.parents {
                assert!(
                    seen.contains(parent) || parent == repo.root_operation_id(),
                    "operation emitted before its parent",
                );
            }
            seen.insert(id.clone());
        }

        // Every op's view is readable, and the git repo is where it says.
        for (_, op) in &ops {
            repo.read_view(&op.view_id).await.unwrap();
        }
        assert!(repo.git_repo_path().is_dir());
        // A repo written by the supported jj passes the format self-check.
        repo.self_check().await.unwrap();

        let absent = OperationId::new(vec![0xff; 64]);
        assert!(!repo.has_operation(&absent).await.unwrap());
        // The all-zeros root operation is synthesized, not stored, but must
        // still count as present.
        assert!(repo.has_operation(repo.root_operation_id()).await.unwrap());
        // A truncated id is a prefix of a stored one, but not stored itself.
        let truncated = OperationId::new(heads[0].as_bytes()[..8].to_vec());
        assert!(!repo.has_operation(&truncated).await.unwrap());
    }

    /// Ops and views replicated as raw bytes keep their ids byte for byte,
    /// and jj itself must accept the result.
    #[tokio::test]
    async fn replicates_ops_with_identical_ids() {
        let fx = Fixture::new();
        let a = fx.init_repo("a");
        let b = fx.path().join("b");
        let cp = Command::new("cp")
            .arg("-r")
            .args([&a, &b])
            .status()
            .unwrap();
        assert!(cp.success());
        fx.jj(&a, &["new", "-m", "after-fork"]);
        fx.jj(&a, &["describe", "-m", "after-fork-amended"]);

        let (ra, rb) = (open(&a), open(&b));
        let a_heads = ra.op_heads().await.unwrap();
        let b_heads = rb.op_heads().await.unwrap();
        assert_ne!(a_heads, b_heads);

        // Mirror the sync write order: git objects must land before the ops
        // that reference them (jj indexes the referenced commits as soon as
        // it loads the repo at the new head).
        copy_missing(
            &ra.git_repo_path().join("objects"),
            &rb.git_repo_path().join("objects"),
        );

        let missing = ra.ancestors_until(&a_heads, &b_heads).await.unwrap();
        assert_ne!(missing, []);
        let mut writes = rb.raw_write_batch();
        for (id, op) in &missing {
            let view = ra.read_view_bytes(&op.view_id).unwrap();
            writes.write_view_bytes(&op.view_id, &view).unwrap();
            let bytes = ra.read_operation_bytes(id).unwrap();
            writes.write_operation_bytes(id, &bytes).unwrap();
        }
        // Staged writes are invisible until the batch persists.
        let (head_op, _) = missing.last().unwrap();
        assert!(!rb.has_operation(head_op).await.unwrap());
        writes.persist().unwrap();
        for (id, _) in &missing {
            assert_eq!(
                rb.read_operation_bytes(id).unwrap(),
                ra.read_operation_bytes(id).unwrap(),
            );
        }
        rb.update_op_heads(&b_heads, &a_heads[0]).await.unwrap();

        assert_eq!(rb.op_heads().await.unwrap(), a_heads);
        // jj itself must accept the replicated op log.
        fx.jj(&b, &["op", "log"]);
    }

    /// A known op excludes its whole ancestry, also where the heads reach
    /// it through another path, as an op merging divergent heads does.
    #[tokio::test]
    async fn ancestors_until_excludes_the_known_ops_ancestry() {
        let fx = Fixture::new();
        let a = fx.init_repo("a");
        fx.commit_file(&a, "base.txt", "base");
        let repo = open(&a);
        let base = repo.op_heads().await.unwrap().remove(0);
        fx.jj(&a, &["describe", "-m", "left"]);
        let left = repo.op_heads().await.unwrap().remove(0);
        fx.jj(
            &a,
            &[
                "--at-op",
                &base.hex(),
                "--ignore-working-copy",
                "describe",
                "-m",
                "right",
            ],
        );
        // Any command merges the divergent op heads.
        fx.jj(&a, &["status"]);

        let heads = repo.op_heads().await.unwrap();
        let delta = repo
            .ancestors_until(&heads, std::slice::from_ref(&left))
            .await
            .unwrap();
        let ids: Vec<&OperationId> = delta.iter().map(|(id, _)| id).collect();
        assert!(!ids.contains(&&base), "base resent: {ids:?}");
        assert!(!ids.contains(&&left));
        // The right-side op, the merge and the heads, parents first.
        assert!(ids.len() >= 2 && ids.len() <= 3, "{ids:?}");
        for head in &heads {
            assert!(ids.contains(&head), "head {} missing", head.hex());
        }
        for (n, (_, op)) in delta.iter().enumerate() {
            for parent in &op.parents {
                assert!(!ids[n..].contains(&parent), "parent after its child");
            }
        }
    }

    /// Copies the files under `from` into `to`, leaving existing ones alone.
    fn copy_missing(from: &Path, to: &Path) {
        fs::create_dir_all(to).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_missing(&entry.path(), &target);
            } else if !target.exists() {
                fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    /// A repo whose jj writes commits without the change-id header must
    /// fail the self-check: its change ids would not survive syncing.
    #[tokio::test]
    async fn self_check_rejects_missing_change_id_header() {
        let fx = Fixture::new();
        let dir = fx.init_repo("a");
        fx.jj(
            &dir,
            &[
                "config",
                "set",
                "--repo",
                "git.write-change-id-header",
                "false",
            ],
        );
        // Rewrite the working-copy commit under the disabled setting.
        fx.jj(&dir, &["new", "-m", "no header"]);

        let repo = open(&dir);
        let err = repo.self_check().await.unwrap_err();
        assert!(
            format!("{err:#}").contains("write-change-id-header"),
            "{err:#}",
        );

        // Re-enabling the header heals the repo on the next jj command.
        fx.jj(
            &dir,
            &[
                "config",
                "set",
                "--repo",
                "git.write-change-id-header",
                "true",
            ],
        );
        fx.jj(&dir, &["new", "-m", "healed"]);
        open(&dir).self_check().await.unwrap();
    }

    /// A shallow git repo must fail the self-check: its commits lack
    /// their ancestry.
    #[tokio::test]
    async fn self_check_rejects_shallow_repo() {
        let fx = Fixture::new();
        let dir = fx.init_repo("a");
        fx.commit_file(&dir, "file.txt", "content");
        let repo = open(&dir);
        let commit = fx.jj_output(&dir, &["log", "-r", "@-", "--no-graph", "-T", "commit_id"]);
        fs::write(repo.git_repo_path().join("shallow"), format!("{commit}\n")).unwrap();

        let err = open(&dir).self_check().await.unwrap_err();
        assert!(format!("{err:#}").contains("shallow"), "{err:#}");
    }

    /// A partial clone must fail the self-check: objects are missing.
    #[tokio::test]
    async fn self_check_rejects_partial_clone() {
        let fx = Fixture::new();
        let dir = fx.init_repo("a");
        let config = open(&dir).git_repo_path().join("config");
        let mut contents = fs::read_to_string(&config).unwrap();
        contents.push_str("[extensions]\n\tpartialClone = origin\n");
        fs::write(&config, contents).unwrap();

        let err = open(&dir).self_check().await.unwrap_err();
        assert!(format!("{err:#}").contains("partial clone"), "{err:#}");
    }

    #[tokio::test]
    async fn publish_rejects_unstored_head() {
        let fx = Fixture::new();
        let dir = fx.init_repo("a");
        let repo = open(&dir);

        let heads = repo.op_heads().await.unwrap();
        let unstored = OperationId::new(vec![0xff; 64]);
        let err = repo.update_op_heads(&heads, &unstored).await.unwrap_err();
        assert!(err.to_string().contains("not stored"));

        // The bogus publish must not have touched the existing heads.
        assert_eq!(repo.op_heads().await.unwrap(), heads);
    }

    /// A git worktree on the internal git repo (a colocated secondary
    /// workspace) opens its refs to the user.
    #[test]
    fn worktrees_revoke_git_ref_ownership() {
        let fx = Fixture::new();
        let dir = fx.init_pull_target("a", "ws");
        let repo = open(&dir);
        assert!(repo.owns_git_refs());

        let worktree = repo.git_repo_path().join("worktrees").join("wt");
        fs::create_dir_all(&worktree).unwrap();
        assert!(!repo.owns_git_refs());
        fs::remove_dir(&worktree).unwrap();
        assert!(repo.owns_git_refs());
    }
}
