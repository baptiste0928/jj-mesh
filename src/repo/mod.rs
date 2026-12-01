//! Local jj repository handling.
//!
//! jj's on-disk formats are internal and unstable, so before touching a repo
//! we verify its store `type` files match the backends this build supports
//! (git commit backend, simple op store and op heads store).
//!
//! [`JjRepo`] is a validated repo on disk, [`StoreFingerprint`] its
//! captured store configuration, and [`Workspace`] one of its working
//! copies. A bare repo (see [`JjRepo::init_bare`]) has the main workspace
//! layout without a working copy. The `jj` module invokes the user's jj
//! binary, `open` opens the stores through jj_lib (with raw batched writes
//! in `write`), `codec` validates replicated bytes, `transfer` moves
//! them between peers, and `relocate` moves a repo's storage on disk.

mod codec;
mod jj;
mod open;
mod relocate;
pub(crate) mod transfer;
mod workspace;
mod write;

use std::{
    ffi::OsStr,
    fs,
    os::unix::ffi::OsStrExt as _,
    path::{Path, PathBuf},
};

use anyhow::{Context as _, Result, ensure};
use jj_lib::{
    default_backend_factories::{
        default_index_store_initializer, default_op_heads_store_initializer,
        default_op_store_initializer, default_submodule_store_initializer,
        default_workspace_store_initializer,
    },
    git_backend::GitBackend,
    repo::ReadonlyRepo,
    signing_factory::signer_from_settings,
};
use pollster::FutureExt as _;

use crate::config::ObjectHash;

pub use self::{
    jj::{
        jj_bin, jj_output, jj_peer_warning, jj_version, jj_version_warning, repo_present, run_jj,
        spawn_error,
    },
    open::OpenRepo,
    relocate::{Relocation, RelocationError},
    workspace::{Checkout, Identity, Workspace},
};

/// The jj release series this build accepts, as minors of `0.<minor>.<patch>`
/// versions.
const SUPPORTED_JJ_MINORS: std::ops::RangeInclusive<u32> = 46..=47;

/// Store backends supported by jj-mesh, as `(<store dir>, <expected type>)`
/// pairs relative to `.jj/repo`.
const SUPPORTED_STORES: [(&str, &str); 3] = [
    ("store", "git"),
    ("op_store", "simple_op_store"),
    ("op_heads", "simple_op_heads_store"),
];

/// A local jj repository, validated to be mesh-compatible.
#[derive(Debug, Clone)]
pub struct JjRepo {
    root: PathBuf,
}

/// The store configuration captured at repo open, compared against a fresh
/// capture to detect a repo changing underneath a running daemon (converted
/// colocation, swapped backend, replaced repo).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreFingerprint {
    /// Contents of the store `type` files, in [`SUPPORTED_STORES`] order.
    store_types: [String; SUPPORTED_STORES.len()],
    /// Contents of `store/git_target`: where the git data lives, and
    /// thereby whether the repo is colocated.
    git_target: String,
    /// Device and inode of the op heads directory.
    op_heads_dir: (u64, u64),
}

impl JjRepo {
    /// Finds the repo of the workspace containing `path` (see
    /// [`Workspace::discover`]) and validates it.
    pub fn discover(path: &Path) -> Result<Self> {
        Workspace::discover(path)?.repo()
    }

    /// The repo whose main workspace is rooted at `root`, validated. Unlike
    /// [`Self::discover`], never looks in the parents.
    pub fn at(root: &Path) -> Result<Self> {
        let repo = JjRepo {
            root: root.to_owned(),
        };
        repo.validate()?;
        Ok(repo)
    }

    /// Creates a bare repo at `root`, which must not exist: the stores of a
    /// main workspace, holding only the root operation, and a git store
    /// using `object_hash`. Built through jj_lib, as the jj CLI needs a
    /// working copy.
    pub fn init_bare(root: &Path, object_hash: ObjectHash) -> Result<Self> {
        let repo_dir = root.join(".jj").join("repo");
        fs::create_dir_all(&repo_dir)
            .with_context(|| format!("cannot create {}", repo_dir.display()))?;
        let settings = open::settings()?;
        let git_settings = settings.git_backend_settings()?;
        ReadonlyRepo::init(
            settings,
            &repo_dir,
            &|_, store_path| {
                let backend =
                    GitBackend::init_internal(&git_settings, store_path, object_hash.kind())?;
                Ok(Box::new(backend))
            },
            signer_from_settings(settings)?,
            default_workspace_store_initializer(),
            default_op_store_initializer(),
            default_op_heads_store_initializer(),
            default_index_store_initializer(),
            default_submodule_store_initializer(),
        )
        .block_on()
        .with_context(|| format!("cannot create a repo in {}", root.display()))?;
        Self::at(root)
    }

    /// Whether no repo storage is at `root`: its `.jj/repo` is missing, not
    /// merely unreadable.
    pub fn is_missing(root: &Path) -> bool {
        fs::symlink_metadata(root.join(".jj").join("repo"))
            .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
    }

    /// The main workspace root (the directory containing `.jj/repo`).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The repo storage directory (`.jj/repo`).
    pub fn repo_dir(&self) -> PathBuf {
        self.root.join(".jj").join("repo")
    }

    /// The repo storage directory, canonical.
    pub(crate) fn canonical_repo_dir(&self) -> Result<PathBuf> {
        fs::canonicalize(self.repo_dir())
            .with_context(|| format!("cannot resolve {}", self.repo_dir().display()))
    }

    /// The git store directory, canonical, as `store/git_target` locates it.
    pub fn git_dir(&self) -> Result<PathBuf> {
        let store = self.repo_dir().join("store");
        let target = store.join("git_target");
        let git = fs::read(&target).with_context(|| format!("cannot read {}", target.display()))?;
        let git = store.join(OsStr::from_bytes(git.trim_ascii()));
        fs::canonicalize(&git).with_context(|| format!("cannot resolve {}", git.display()))
    }

    /// Whether the git store is colocated: `.git` at the main workspace root.
    pub fn is_colocated(&self) -> Result<bool> {
        let git = self.git_dir()?;
        Ok(fs::canonicalize(self.root.join(".git")).is_ok_and(|root_git| root_git == git))
    }

    /// Directory holding the op head marker files. Every mutating jj
    /// command atomically swaps files here, so watching it yields a
    /// per-command change signal.
    pub fn op_heads_dir(&self) -> PathBuf {
        self.repo_dir().join("op_heads").join("heads")
    }

    /// Opens the repo's stores through jj_lib for sync operations.
    pub fn open(&self) -> Result<OpenRepo> {
        OpenRepo::open(self.clone())
    }

    /// Captures the store configuration an open repo depends on. jj_lib
    /// resolves it once at open and never re-reads it, so a daemon holding
    /// the repo open must detect drift itself: a changed fingerprint means
    /// the open stores are stale and the repo must be reopened.
    pub fn fingerprint(&self) -> Result<StoreFingerprint> {
        use std::os::unix::fs::MetadataExt as _;

        let git_target = self.repo_dir().join("store").join("git_target");
        let git_target = fs::read_to_string(&git_target)
            .with_context(|| format!("cannot read {}", git_target.display()))?;
        // The identity (not just the path) of the op heads directory: a
        // repo replaced wholesale keeps the path but not the inode, and
        // leaves the directory watch dead on the old one.
        let heads = fs::metadata(self.op_heads_dir())
            .with_context(|| format!("cannot stat {}", self.op_heads_dir().display()))?;

        Ok(StoreFingerprint {
            store_types: self.store_types()?,
            git_target,
            op_heads_dir: (heads.dev(), heads.ino()),
        })
    }

    /// Reads the (trimmed) contents of the store `type` files, in
    /// [`SUPPORTED_STORES`] order.
    fn store_types(&self) -> Result<[String; SUPPORTED_STORES.len()]> {
        let mut types: [String; SUPPORTED_STORES.len()] = Default::default();
        for (actual, (store, _)) in types.iter_mut().zip(SUPPORTED_STORES) {
            let path = self.repo_dir().join(store).join("type");
            fs::read_to_string(&path)
                .with_context(|| format!("cannot read {}", path.display()))?
                .trim()
                .clone_into(actual);
        }
        Ok(types)
    }

    /// Checks that the repo uses supported backends.
    fn validate(&self) -> Result<()> {
        for (actual, (store, expected)) in self.store_types()?.iter().zip(SUPPORTED_STORES) {
            ensure!(
                actual == expected,
                "unsupported `{store}` backend in {}: `{actual}` (jj-mesh requires `{expected}`)",
                self.root.display(),
            );
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Creates a fake mesh-compatible repo layout under `root`.
    fn fake_repo(root: &Path) {
        for (store, name) in SUPPORTED_STORES {
            let dir = root.join(".jj").join("repo").join(store);
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("type"), name).unwrap();
        }
    }

    #[test]
    fn discover_from_subdirectory() {
        let tmp = tempfile::tempdir().unwrap();
        fake_repo(tmp.path());
        let subdir = tmp.path().join("src/deep");
        fs::create_dir_all(&subdir).unwrap();

        let repo = JjRepo::discover(&subdir).unwrap();
        assert_eq!(repo.root(), fs::canonicalize(tmp.path()).unwrap());
    }

    #[test]
    fn discover_rejects_non_repo() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(JjRepo::discover(tmp.path()).is_err());
    }

    #[test]
    fn fingerprint_detects_store_changes() {
        let tmp = tempfile::tempdir().unwrap();
        fake_repo(tmp.path());
        let store = tmp.path().join(".jj/repo/store");
        fs::write(store.join("git_target"), "git").unwrap();
        let heads = tmp.path().join(".jj/repo/op_heads/heads");
        fs::create_dir_all(&heads).unwrap();

        let repo = JjRepo::discover(tmp.path()).unwrap();
        let before = repo.fingerprint().unwrap();
        assert_eq!(repo.fingerprint().unwrap(), before);

        // A colocation conversion rewrites git_target.
        fs::write(store.join("git_target"), "../../../.git").unwrap();
        assert_ne!(repo.fingerprint().unwrap(), before);
        fs::write(store.join("git_target"), "git").unwrap();
        assert_eq!(repo.fingerprint().unwrap(), before);

        // A replaced op heads directory (repo recreated wholesale) changes
        // the fingerprint even when every file reads the same. Keep the
        // old directory around: a freed inode may be handed straight back.
        fs::rename(&heads, tmp.path().join("old-heads")).unwrap();
        fs::create_dir_all(&heads).unwrap();
        assert_ne!(repo.fingerprint().unwrap(), before);
    }

    #[test]
    fn workspace_name_follows_renames() {
        let fixture = crate::testing::Fixture::new();
        let dir = fixture.init_repo("proj");

        let workspace = JjRepo::discover(&dir).unwrap().workspace().unwrap();
        assert_eq!(workspace.name().unwrap(), "default");

        fixture.jj(&dir, &["workspace", "rename", "machine-a"]);
        assert_eq!(workspace.name().unwrap(), "machine-a");
    }

    #[test]
    fn discover_rejects_unsupported_backend() {
        let tmp = tempfile::tempdir().unwrap();
        fake_repo(tmp.path());
        let type_path = tmp.path().join(".jj/repo/store/type");
        fs::write(&type_path, "local").unwrap();

        let err = JjRepo::discover(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("unsupported `store` backend"));
    }
}
