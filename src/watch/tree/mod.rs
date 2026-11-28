//! Ignore-aware watching of a whole working copy.
//!
//! Watching a working copy recursively would register a kernel watch on
//! every directory, ignored build trees included: tens of thousands of
//! watches and a constant event stream to discard. Instead the tree is
//! walked with gitignore semantics and only non-ignored directories get a
//! watch, one non-recursive watch each. The same rules (see [`rules`])
//! filter events for ignored files inside watched directories.
//!
//! FSEvents (macOS) is the exception: it watches whole trees natively,
//! and every registration change restarts its stream with a round trip
//! to `fseventsd` (hundreds of milliseconds, serialized system-wide).
//! There the root gets one recursive watch, and events from outside the
//! watched set are dropped in the callback, so the set stays the single
//! definition of the watched tree on every platform.
//!
//! This is a change signal for snapshot scheduling, not an exact tracker:
//! a spurious signal only costs a no-op snapshot, and a missed one is
//! absorbed by the next edit. The invariants that do matter:
//! - `.jj` and `.git` never signal (the daemon's own syncs, and jj's and
//!   the watcher's consumers' state churn, must not feed back);
//! - nested repos and workspaces, which jj skips, are not watched;
//! - a directory that appears non-ignored, however it appeared (created,
//!   renamed in, unignored), starts being watched;
//! - the watcher's own cost stays bounded whatever the tree contains:
//!   the event queue is bounded, and the walks rebuilding the watched set are coalesced and run off-thread.

mod rules;

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher as _, WatcherKind};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use self::rules::{GITIGNORE, Rules};
use super::backend;

/// Cap on watched directories. Each kernel watch pins an inode and costs
/// around a kilobyte of unswappable kernel memory, so this bounds what
/// one pathological tree takes from the machine. Changes under
/// directories past the cap go unnoticed until something else triggers a
/// snapshot.
const MAX_WATCHED_DIRS: usize = 10_000;

/// Bound on queued filesystem events. A build writing into watched
/// directories emits thousands per second while the consumer can be busy
/// for minutes (a fetch, a snapshot), so the queue must not grow with it.
/// Overflow degrades exactly like the kernel's own queue overflow: one
/// re-derivation and one change signal.
const SIGNAL_QUEUE: usize = 4096;

/// Signals carry the full event: paths decide relevance downstream.
type Signal = backend::Signal<Event>;

/// An ignore-aware watch on one working copy.
///
/// Dropping it stops notify's background threads.
pub struct TreeWatcher {
    root: PathBuf,
    watcher: RecommendedWatcher,
    signals: mpsc::Receiver<Signal>,
    /// Set by the notify callback when the queue is full, so events lost
    /// to backpressure are handled like a kernel queue overflow.
    overflowed: Arc<AtomicBool>,
    /// Directories currently watched, shared with the notify callback
    /// which drops events from outside them.
    watched: Arc<Mutex<BTreeSet<PathBuf>>>,
    /// Ignore evaluation, shared with the walk that runs off-thread.
    rules: Arc<Mutex<Rules>>,
    /// Whether the watched set must be re-derived. Set while handling
    /// events and acted on once per batch: one walk is expensive, and a
    /// checkout can touch thousands of paths that each ask for one.
    stale: bool,
    /// A change was consumed but not yet reported: [`changed`](Self::changed)
    /// dropped mid-way reports it on the next call instead of losing it.
    pending: bool,
}

impl TreeWatcher {
    /// Starts watching the working copy rooted at `root` (a canonical
    /// path; event paths are matched against it by prefix), in a repo
    /// whose git directory is `git_dir`.
    ///
    /// The initial walk plus one watch registration per directory is
    /// seconds of blocking syscalls on a large tree, so it runs on a
    /// blocking thread.
    pub async fn new(root: &Path, git_dir: &Path) -> Result<Self> {
        let (root, git_dir) = (root.to_owned(), git_dir.to_owned());
        crate::spawn_blocking(move || Self::build(&root, &git_dir))
            .await
            .context("working copy watch task failed")?
    }

    /// Builds the watcher and its initial watched set. Blocking.
    fn build(root: &Path, git_dir: &Path) -> Result<Self> {
        let (tx, signals) = mpsc::channel(SIGNAL_QUEUE);
        let overflowed = Arc::new(AtomicBool::new(false));
        let full = overflowed.clone();
        let dirs = Arc::new(Mutex::new(BTreeSet::new()));
        let filter = dirs.clone();
        let tree_root = root.to_owned();

        let mut watcher = backend::watcher(
            move |mut event| {
                let dirs = filter.lock().unwrap();
                // Pathless rescans (queue overflows) and FSEvents' own drops,
                // tagged with an info, concern the whole tree.
                let rescan = event.need_rescan()
                    && (event.paths.is_empty()
                        || event.info().is_some()
                        || event
                            .paths
                            .iter()
                            .any(|dir| holds_watched(&dirs, &tree_root, dir)));
                event
                    .paths
                    .retain(|path| !is_internal(path) && is_in_tree(&dirs, path));
                (!event.paths.is_empty() || rescan).then_some(Signal::Event(event))
            },
            move |signal| {
                if tx.try_send(signal).is_err() {
                    full.store(true, Ordering::Relaxed);
                }
            },
        )?;
        if is_recursive() {
            #[cfg(target_os = "macos")]
            raise_fd_limit();
            watcher
                .watch(root, RecursiveMode::Recursive)
                .with_context(|| format!("cannot watch {}", root.display()))?;
        }

        let mut watch = TreeWatcher {
            root: root.to_owned(),
            watcher,
            signals,
            overflowed,
            watched: dirs,
            rules: Arc::new(Mutex::new(Rules::new(root, git_dir))),
            stale: false,
            pending: false,
        };
        let dirs = walk_dirs(&watch.root, watch.rules.clone())?;
        watch.apply(dirs);
        Ok(watch)
    }

    /// Waits for the next change to a non-ignored file or directory.
    /// Errors when the watch is dead (root gone, backend failed) and the
    /// whole watcher must be rebuilt.
    ///
    /// Cancel-safe: a change consumed before the future was dropped is
    /// reported by the next call.
    pub async fn changed(&mut self) -> Result<()> {
        loop {
            if !self.pending {
                let signal = self
                    .signals
                    .recv()
                    .await
                    .ok_or_else(|| anyhow!("filesystem watcher stopped"))?;
                self.pending = self.handle(signal)?;
            }
            self.pending |= self.drain_queued()?;
            self.settle().await?;

            if std::mem::take(&mut self.pending) {
                return Ok(());
            }
        }
    }

    /// Handles everything already queued, in one batch: an event burst
    /// costs at most one walk. Returns whether any of it was a real
    /// change.
    fn drain_queued(&mut self) -> Result<bool> {
        let mut relevant = false;
        while let Ok(signal) = self.signals.try_recv() {
            relevant |= self.handle(signal)?;
        }
        relevant |= self.take_overflow();
        Ok(relevant)
    }

    /// Re-derives the watched set if anything in this batch invalidated
    /// it.
    async fn settle(&mut self) -> Result<()> {
        if self.stale {
            let root = self.root.clone();
            let rules = self.rules.clone();
            // On a large tree the walk is hundreds of milliseconds of
            // syscalls: it must not sit on a runtime worker.
            let dirs = crate::spawn_blocking(move || walk_dirs(&root, rules))
                .await
                .context("working copy walk task failed")??;
            self.apply(dirs);
            self.stale = false;
        }
        Ok(())
    }

    /// Consumes the overflow flag, treating lost events as a full
    /// re-derivation plus one change.
    fn take_overflow(&mut self) -> bool {
        if self.overflowed.swap(false, Ordering::Relaxed) {
            debug!(root = %self.root.display(), "working copy event queue overflowed");
            self.stale = true;
            return true;
        }
        false
    }

    /// Interprets one signal, returning whether it is a real change.
    fn handle(&mut self, signal: Signal) -> Result<bool> {
        let event = match signal {
            Signal::Event(event) => event,
            Signal::Failed(msg) => bail!(msg),
        };

        // The kernel dropped events: the only safe answer is to
        // re-derive everything and report a change.
        if event.need_rescan() {
            self.stale = true;
            return Ok(true);
        }

        let mut relevant = false;
        for path in &event.paths {
            relevant |= self.handle_path(path)?;
        }
        Ok(relevant)
    }

    /// Interprets one changed path. What the path *is* now decides how it
    /// is treated, not what the event claims happened to it: a rename
    /// reports the same kind whether the path appeared or disappeared,
    /// and only the filesystem knows which.
    fn handle_path(&mut self, path: &Path) -> Result<bool> {
        if path == self.root {
            // The root's own disappearance is the one event its children
            // cannot report; any other event on it concerns its children,
            // which report themselves.
            ensure!(
                path.exists(),
                "the watched working copy root was removed or moved",
            );
            return Ok(false);
        }

        // A `.jj` or `.git` appearing or vanishing makes its directory a
        // nested repo or a plain one again; the root's own are state.
        if is_reserved(path) {
            if path.parent() != Some(&self.root) {
                self.stale = true;
            }
            return Ok(false);
        }

        // An ignore-rule change moves the tracked/ignored boundary, and
        // is an edit in itself.
        if path.file_name().is_some_and(|name| name == GITIGNORE) {
            if let Some(dir) = path.parent() {
                self.rules.lock().unwrap().forget(dir);
            }
            self.stale = true;
            return Ok(true);
        }

        match fs::symlink_metadata(path) {
            // Symlinks are content to jj, never directories to descend.
            Ok(meta) if meta.is_dir() => {
                // Already watched: a metadata event on the directory
                // itself, whose children report themselves.
                if self.is_watched(path) || self.ignored(path, true) || is_nested_repo(path) {
                    return Ok(false);
                }
                // It needs watches, and whatever landed inside it before
                // they existed was never seen: re-derive and signal.
                self.stale = true;
                Ok(true)
            }
            Ok(_) => Ok(!self.ignored(path, false)),
            // Gone: removed, or renamed away. A watched directory loses
            // its kernel watch with it, so re-derive (a recreation must
            // be seen as new).
            Err(_) => {
                if self.is_watched(path) {
                    self.stale = true;
                    return Ok(true);
                }
                // Directory-only rules cannot be evaluated against
                // something that no longer exists; treating it as a file
                // at worst reports a change costing a no-op snapshot.
                Ok(!self.ignored(path, false))
            }
        }
    }

    fn ignored(&self, path: &Path, is_dir: bool) -> bool {
        self.rules.lock().unwrap().is_ignored(path, is_dir)
    }

    fn is_watched(&self, dir: &Path) -> bool {
        self.watched.lock().unwrap().contains(dir)
    }

    /// Moves the watches onto a freshly derived directory set.
    fn apply(&mut self, dirs: BTreeSet<PathBuf>) {
        if is_recursive() {
            *self.watched.lock().unwrap() = dirs;
            return;
        }
        // The set is published before registering, so events from new
        // directories pass the callback as soon as they arrive. The lock
        // is not held across registration: inotify runs the callback on
        // the thread serving `watch` calls.
        let old = std::mem::replace(&mut *self.watched.lock().unwrap(), dirs.clone());
        for gone in old.difference(&dirs) {
            // Failures are fine: the kernel drops watches of removed
            // directories on its own.
            let _ = self.watcher.unwatch(gone);
        }
        for new in dirs.difference(&old) {
            if let Err(err) = self.watcher.watch(new, RecursiveMode::NonRecursive) {
                // Racing a deletion is normal; anything else (a watch
                // limit) degrades that subtree, not the watcher.
                debug!(dir = %new.display(), "cannot watch directory: {err}");
            }
        }
    }
}

/// Whether the backend watches the root recursively (FSEvents) instead
/// of each directory.
fn is_recursive() -> bool {
    RecommendedWatcher::kind() == WatcherKind::Fsevent
}

/// Raises the process's soft open-file limit to 10240.
///
/// FSEvents corrupts the descriptor table once the process watches more
/// roots than about a tenth of that limit, see
/// <https://github.com/notify-rs/notify/pull/971> and its reproducer
/// <https://github.com/daandemeyer/fsevents-fd-repro>.
#[cfg(target_os = "macos")]
fn raise_fd_limit() {
    static RAISED: std::sync::Once = std::sync::Once::new();
    RAISED.call_once(|| {
        /// The value `setrlimit(2)` recommends
        const OPEN_MAX: libc::rlim_t = 10240;

        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `limit` is a valid `rlimit` to write into.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } != 0 {
            warn!(error = %std::io::Error::last_os_error(), "cannot read the open-file limit");
            return;
        }
        let target = limit.rlim_max.min(OPEN_MAX);
        if limit.rlim_cur >= target {
            return;
        }
        limit.rlim_cur = target;
        // SAFETY: `limit` is a valid `rlimit`, its soft value within the hard one.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) } != 0 {
            warn!(error = %std::io::Error::last_os_error(), "cannot raise the open-file limit");
        } else {
            debug!(limit = target, "raised the open-file limit");
        }
    });
}

/// Whether an event on `path` comes from the watched tree: a watched
/// directory itself or a direct child of one. Under a recursive watch,
/// events from ignored and nested subtrees arrive too and fail this.
fn is_in_tree(watched: &BTreeSet<PathBuf>, path: &Path) -> bool {
    watched.contains(path) || path.parent().is_some_and(|dir| watched.contains(dir))
}

/// Whether the subtree at `dir` holds watched directories, for rescans
/// FSEvents reports per subtree. The watched set holds every ancestor of
/// its members up to `root`.
fn holds_watched(watched: &BTreeSet<PathBuf>, root: &Path, dir: &Path) -> bool {
    watched.contains(dir) || root.starts_with(dir)
}

/// Walks the tree and returns the directories deserving a watch. The
/// `ignore` crate's own handling is off: [`Rules`] is the single source of
/// truth, and the only one reading rule files defensively.
fn walk_dirs(root: &Path, rules: Arc<Mutex<Rules>>) -> Result<BTreeSet<PathBuf>> {
    let walk = ignore::WalkBuilder::new(root)
        .hidden(false) // Dotfiles are regular files to jj.
        .ignore(false) // jj reads gitignore files, not .ignore.
        .parents(false) // The root is the repo root; nothing above applies.
        .git_ignore(false)
        .git_global(false)
        .git_exclude(false)
        .require_git(false)
        .follow_links(false)
        .filter_entry(move |entry| {
            if is_reserved(entry.path()) {
                return false;
            }
            // Only directories are collected, so files are pruned before
            // they cost an ignore evaluation.
            entry.file_type().is_some_and(|ty| ty.is_dir())
                && !rules.lock().unwrap().is_ignored(entry.path(), true)
                && (entry.depth() == 0 || !is_nested_repo(entry.path()))
        })
        .build();

    let mut dirs = BTreeSet::new();
    for entry in walk {
        match entry {
            Ok(entry) => {
                if dirs.len() >= MAX_WATCHED_DIRS {
                    warn!(
                        root = %root.display(),
                        "working copy exceeds {MAX_WATCHED_DIRS} watchable directories; \
                         changes past the cap will not trigger snapshots",
                    );
                    break;
                }
                dirs.insert(entry.into_path());
            }
            // Unreadable subtrees are skipped, not fatal: their contents
            // cannot be snapshotted either.
            Err(err) => debug!(root = %root.display(), "walk error: {err}"),
        }
    }
    if !dirs.contains(root) {
        bail!("the working copy root is gone or unreadable");
    }
    Ok(dirs)
}

/// jj's and git's state entries.
const RESERVED: [&str; 2] = [".jj", ".git"];

/// Whether a path is inside jj's or git's own state: never a working-copy
/// change, and the bulk of self-inflicted event traffic. The state entries
/// themselves are not: they tell nested repos apart.
fn is_internal(path: &Path) -> bool {
    path.ancestors().skip(1).any(is_reserved)
}

/// Whether a path is a `.jj` or `.git` entry.
fn is_reserved(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| RESERVED.contains(&name))
}

/// Whether a directory is a nested repo or workspace, which jj skips
/// entirely when snapshotting.
fn is_nested_repo(dir: &Path) -> bool {
    RESERVED
        .iter()
        .any(|name| dir.join(name).symlink_metadata().is_ok())
}

#[cfg(test)]
mod tests {
    use std::{os::unix::fs::symlink, time::Duration};

    use super::*;
    use crate::testing::{
        self,
        watch::{QUIET, drain},
    };

    const WAIT: Duration = Duration::from_secs(5);

    async fn assert_changed(watch: &mut TreeWatcher) {
        tokio::time::timeout(WAIT, watch.changed())
            .await
            .expect("no change detected")
            .unwrap();
    }

    async fn assert_quiet(watch: &mut TreeWatcher) {
        let outcome = tokio::time::timeout(QUIET, watch.changed()).await;
        assert!(outcome.is_err(), "unexpected change reported");
    }

    /// A working copy root, canonicalized like the daemon's.
    fn workdir(tmp: &tempfile::TempDir) -> PathBuf {
        let root = tmp.path().join("wc");
        fs::create_dir(&root).unwrap();
        root.canonicalize().unwrap()
    }

    async fn watch(root: &Path) -> TreeWatcher {
        testing::watch::tree(root, &root.join(".git")).await
    }

    #[tokio::test]
    async fn reports_edits_to_tracked_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        let mut watch = watch(&root).await;

        fs::write(root.join("file.rs"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    #[tokio::test]
    async fn skips_jj_and_git_internals() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::create_dir_all(root.join(".jj/repo")).unwrap();
        fs::create_dir_all(root.join(".git/objects")).unwrap();
        let mut watch = watch(&root).await;

        fs::write(root.join(".jj/repo/op"), "x").unwrap();
        fs::write(root.join(".git/objects/pack"), "x").unwrap();
        assert_quiet(&mut watch).await;

        // .gitignore is not ".git": dotfiles still count.
        fs::write(root.join(".env"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    #[tokio::test]
    async fn skips_nested_repos() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::create_dir_all(root.join("nested/.jj")).unwrap();
        fs::create_dir(root.join("sub")).unwrap();
        let mut watch = watch(&root).await;

        fs::write(root.join("nested/file"), "x").unwrap();
        assert_quiet(&mut watch).await;

        // A directory turning into a nested workspace stops signaling.
        fs::write(root.join("sub/.git"), "gitdir: elsewhere").unwrap();
        assert_quiet(&mut watch).await;
        fs::write(root.join("sub/file"), "x").unwrap();
        assert_quiet(&mut watch).await;
    }

    #[tokio::test]
    async fn skips_ignored_directories_and_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::write(root.join(GITIGNORE), "/target/\n*.log\n").unwrap();
        fs::create_dir(root.join("target")).unwrap();
        fs::create_dir(root.join("src")).unwrap();
        let mut watch = watch(&root).await;

        // The ignored directory holds no watch: churn inside is invisible.
        fs::create_dir(root.join("target/debug")).unwrap();
        fs::write(root.join("target/debug/out"), "x").unwrap();
        // An ignored file in a watched directory is filtered by matching.
        fs::write(root.join("src/build.log"), "x").unwrap();
        assert_quiet(&mut watch).await;

        fs::write(root.join("src/main.rs"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    #[tokio::test]
    async fn nested_gitignore_and_negations_apply() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::write(root.join(GITIGNORE), "*.log\n").unwrap();
        fs::create_dir(root.join("sub")).unwrap();
        fs::write(root.join("sub").join(GITIGNORE), "!keep.log\n").unwrap();
        let mut watch = watch(&root).await;

        fs::write(root.join("sub/noise.log"), "x").unwrap();
        assert_quiet(&mut watch).await;

        // The deeper negation wins over the root-level ignore.
        fs::write(root.join("sub/keep.log"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    /// git ranks a directory's own `.gitignore` above `info/exclude`;
    /// so must the watcher, or it filters out edits jj tracks.
    #[tokio::test]
    async fn gitignore_outranks_git_exclude() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::create_dir_all(root.join(".git/info")).unwrap();
        fs::write(root.join(".git/info/exclude"), "*.log\n").unwrap();
        fs::write(root.join(GITIGNORE), "!important.log\n").unwrap();
        let mut watch = watch(&root).await;

        fs::write(root.join("boring.log"), "x").unwrap();
        assert_quiet(&mut watch).await;

        fs::write(root.join("important.log"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    /// `info/exclude` comes from the repo's git directory, wherever it
    /// lives: a git worktree or a non-colocated repo has none in the
    /// working copy.
    #[tokio::test]
    async fn git_exclude_comes_from_the_git_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        let git_dir = tmp.path().join("git");
        fs::create_dir_all(git_dir.join("info")).unwrap();
        fs::write(git_dir.join("info/exclude"), "*.log\n").unwrap();
        let mut watch = testing::watch::tree(&root, &git_dir).await;

        fs::write(root.join("boring.log"), "x").unwrap();
        assert_quiet(&mut watch).await;

        fs::write(root.join("file.txt"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    #[tokio::test]
    async fn new_directories_get_watched() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        let mut watch = watch(&root).await;

        // The creation itself is a change (and triggers the walk that
        // watches the new directory).
        fs::create_dir(root.join("newdir")).unwrap();
        assert_changed(&mut watch).await;
        drain(&mut watch).await;

        fs::write(root.join("newdir/file"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    /// A directory renamed within the tree must keep being watched under
    /// its new name: renames are how editors and refactors move code, and
    /// the destination is not a removal however notify labels the event.
    #[tokio::test]
    async fn renamed_directories_get_watched() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::create_dir(root.join("before")).unwrap();
        let mut watch = watch(&root).await;

        fs::rename(root.join("before"), root.join("after")).unwrap();
        assert_changed(&mut watch).await;
        drain(&mut watch).await;

        fs::write(root.join("after/file"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    /// The same for a directory moved in from outside the working copy.
    #[tokio::test]
    async fn directories_moved_in_get_watched() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        let outside = tmp.path().join("outside");
        fs::create_dir(&outside).unwrap();
        let mut watch = watch(&root).await;

        fs::rename(&outside, root.join("moved")).unwrap();
        assert_changed(&mut watch).await;
        drain(&mut watch).await;

        fs::write(root.join("moved/file"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    #[tokio::test]
    async fn gitignore_change_rescans() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::create_dir(root.join("logs")).unwrap();
        let mut watch = watch(&root).await;

        fs::write(root.join(GITIGNORE), "/logs/\n").unwrap();
        // The rule edit is itself a change...
        assert_changed(&mut watch).await;
        drain(&mut watch).await;

        // ...after which the newly ignored directory goes quiet.
        fs::write(root.join("logs/app"), "x").unwrap();
        assert_quiet(&mut watch).await;
    }

    /// A rule file symlinked to a device must not be read: a `.gitignore`
    /// pointing at `/dev/zero` in a synced working copy would otherwise
    /// be read until the daemon dies of it.
    #[tokio::test]
    async fn refuses_unreasonable_rule_files() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        symlink("/dev/zero", root.join(GITIGNORE)).unwrap();

        // Both the walk and the event path must survive it.
        let mut watch = watch(&root).await;
        fs::write(root.join("file.rs"), "x").unwrap();
        assert_changed(&mut watch).await;
    }

    /// Symlinks are content, not directories to descend: treating one as
    /// a directory would re-derive the watched set on its every event.
    #[tokio::test]
    async fn symlinked_directories_are_not_watched() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        fs::create_dir(root.join("real")).unwrap();
        let mut watch = watch(&root).await;

        symlink(root.join("real"), root.join("link")).unwrap();
        assert_changed(&mut watch).await;
        drain(&mut watch).await;

        assert!(
            !watch.is_watched(&root.join("link")),
            "a symlink must never hold a watch",
        );
    }

    #[tokio::test]
    async fn root_removal_kills_the_watch() {
        let tmp = tempfile::tempdir().unwrap();
        let root = workdir(&tmp);
        let mut watch = watch(&root).await;

        fs::remove_dir_all(&root).unwrap();
        let outcome = tokio::time::timeout(WAIT, watch.changed()).await;
        assert!(
            matches!(outcome, Ok(Err(_))),
            "root removal must surface as a watch error",
        );
    }
}
