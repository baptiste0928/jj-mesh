//! Workspaces: the working copies sharing one repo's stores.
//!
//! The main workspace holds the repo in its `.jj/repo` directory; a
//! secondary one (`jj workspace add`) has a `.jj/repo` file pointing there
//! instead. jj records every workspace's root in the repo's workspace
//! store, which stays on the machine (it is not part of the op log).
//! Entries outlive deleted and forgotten workspaces, so a recorded root
//! only counts as a live workspace while it still points back to the repo
//! and the view still names the workspace it holds;
//! [`JjRepo::has_workspaces`] counts any entry instead.

use std::{
    collections::BTreeSet,
    ffi::OsStr,
    fs,
    io::ErrorKind,
    os::unix::ffi::OsStrExt as _,
    path::{Path, PathBuf},
};

use anyhow::{Context as _, Result, anyhow, ensure};
use jj_lib::{
    config::{ConfigLayer, ConfigSource, StackedConfig},
    default_backend_factories::{default_backend_factories, default_working_copy_factory},
    file_util::{self, normalize_path},
    lock::FileLock,
    op_store::OperationId,
    protos,
    ref_name::{WorkspaceName, WorkspaceNameBuf},
    repo::RepoLoader,
    settings::UserSettings,
};
use pollster::FutureExt as _;
use prost::Message as _;

use super::{JjRepo, OpenRepo};

/// A jj workspace on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Workspace {
    root: PathBuf,
    /// The repo storage directory it uses, canonical.
    repo_dir: PathBuf,
}

/// The user a workspace is added for: jj records it on the operation and
/// the working-copy commit.
#[derive(Debug, Clone)]
pub struct Identity {
    pub name: String,
    pub email: String,
}

/// What a working copy was last updated to: its workspace, and the
/// operation whose view it reflects.
#[derive(Debug, Clone)]
pub struct Checkout {
    pub workspace: String,
    pub operation: OperationId,
}

impl Workspace {
    /// Finds the workspace containing `path`, like jj, by walking up to the
    /// closest `.jj` directory.
    pub fn discover(path: &Path) -> Result<Self> {
        let path =
            fs::canonicalize(path).with_context(|| format!("cannot resolve {}", path.display()))?;
        let root = path
            .ancestors()
            .find(|dir| dir.join(".jj").is_dir())
            .ok_or_else(|| anyhow!("no jj repo found in {} or its parents", path.display()))?;
        Self::at(root)
    }

    /// The workspace rooted at `root`, a canonical path. Resolves
    /// `.jj/repo` the way jj does: a file holds the repo directory's path,
    /// relative to `.jj`.
    pub(super) fn at(root: &Path) -> Result<Self> {
        let jj_dir = root.join(".jj");
        let pointer = jj_dir.join("repo");
        let repo_dir = if pointer.is_file() {
            let target =
                fs::read(&pointer).with_context(|| format!("cannot read {}", pointer.display()))?;
            jj_dir.join(OsStr::from_bytes(&target))
        } else {
            pointer
        };
        let repo_dir = fs::canonicalize(&repo_dir)
            .with_context(|| format!("cannot resolve the repo of {}", root.display()))?;

        Ok(Workspace {
            root: root.to_owned(),
            repo_dir,
        })
    }

    /// The workspace root (the directory containing `.jj`).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Whether this is the workspace holding the repo storage.
    pub fn is_main(&self) -> bool {
        self.main_root() == Some(&self.root)
    }

    /// The repo this workspace uses, validated.
    pub fn repo(&self) -> Result<JjRepo> {
        let root = self.main_root().ok_or_else(|| {
            anyhow!(
                "{} uses a repo outside any workspace: {}",
                self.root.display(),
                self.repo_dir.display(),
            )
        })?;
        JjRepo::at(root)
    }

    /// The root of the main workspace, whose `.jj` holds the storage.
    fn main_root(&self) -> Option<&Path> {
        self.repo_dir
            .parent()
            .filter(|dir| dir.file_name() == Some(".jj".as_ref()))
            .and_then(Path::parent)
    }

    /// The workspace's current name.
    pub fn name(&self) -> Result<String> {
        Ok(self.checkout()?.workspace)
    }

    /// What the working copy was last updated to, read from its checkout
    /// file (a single small read; the exact `jj-lib` pin protects the
    /// format). Read without the working-copy lock: jj replaces the file
    /// atomically, and a jj command racing this read only makes the
    /// staleness check it feeds conservative.
    pub fn checkout(&self) -> Result<Checkout> {
        let path = self.root.join(".jj").join("working_copy").join("checkout");
        let bytes = fs::read(&path).with_context(|| format!("cannot read {}", path.display()))?;
        let checkout = protos::local_working_copy::Checkout::decode(&*bytes)
            .with_context(|| format!("cannot decode {}", path.display()))?;
        Ok(Checkout {
            // An empty name is jj's legacy form of `default`.
            workspace: match checkout.workspace_name {
                name if name.is_empty() => "default".to_owned(),
                name => name,
            },
            operation: OperationId::new(checkout.operation_id),
        })
    }

    /// Deletes the directories of `workspaces`, the main one (which may
    /// contain the others) last, then forgets them in the workspace store
    /// of each repo that outlives them (see `JjRepo::forget_workspaces`).
    pub fn delete_all(workspaces: &[Workspace]) -> Result<()> {
        // Read from disk, not from the listing: moving a repo into a bare
        // repo repoints its workspaces after they were listed.
        let mut repos: Vec<JjRepo> = Vec::new();
        for workspace in workspaces {
            if let Ok(repo) = Workspace::at(&workspace.root).and_then(|ws| ws.repo())
                && !repos.iter().any(|known| known.root() == repo.root())
            {
                repos.push(repo);
            }
        }

        let (main, others): (Vec<_>, Vec<_>) =
            workspaces.iter().partition(|workspace| workspace.is_main());
        for workspace in others.into_iter().chain(main) {
            match fs::remove_dir_all(&workspace.root) {
                Err(err) if err.kind() != ErrorKind::NotFound => {
                    return Err(err)
                        .with_context(|| format!("cannot delete {}", workspace.root.display()));
                }
                _ => {}
            }
        }

        let roots: Vec<&Path> = workspaces.iter().map(Workspace::root).collect();
        for repo in repos.iter().filter(|repo| !JjRepo::is_missing(repo.root())) {
            repo.forget_workspaces(&roots).with_context(|| {
                format!(
                    "deleted, but cannot update the workspace store of {}",
                    repo.root().display()
                )
            })?;
        }
        Ok(())
    }
}

impl JjRepo {
    /// The main workspace.
    pub fn workspace(&self) -> Result<Workspace> {
        Workspace::at(self.root())
    }

    /// The workspaces on disk using the repo: the main one unless the repo
    /// is bare, then the roots its workspace store records that still point
    /// back to it. Decided from local data only, unlike
    /// [`OpenRepo::workspaces`]: operations synced from peers must not
    /// decide what jj-mesh deletes or moves.
    pub fn local_workspaces(&self) -> Result<Vec<Workspace>> {
        let mut found = Vec::new();
        if self.has_working_copy() {
            found.push(self.workspace()?);
        }
        let Some(index) = self.workspace_index()? else {
            return Ok(found);
        };
        let repo_dir = self.canonical_repo_dir()?;
        for entry in index.workspaces {
            // Recorded relative to the repo dir.
            let Ok(root) = fs::canonicalize(self.repo_dir().join(OsStr::from_bytes(&entry.path)))
            else {
                continue;
            };
            if found.iter().any(|workspace| workspace.root == root) {
                continue;
            }
            if let Ok(workspace) = Workspace::at(&root)
                && workspace.repo_dir == repo_dir
            {
                found.push(workspace);
            }
        }
        Ok(found)
    }

    /// The workspaces on disk of the repo at `root`, none when its storage
    /// is missing (see [`Self::is_missing`]).
    pub fn local_workspaces_at(root: &Path) -> Result<Vec<Workspace>> {
        if Self::is_missing(root) {
            return Ok(Vec::new());
        }
        Self::at(root)?.local_workspaces()
    }

    /// Whether the main working copy exists or the workspace store records
    /// any root, live or not (see `daemon::bare`).
    pub fn has_workspaces(&self) -> Result<bool> {
        Ok(self.has_working_copy()
            || (self.workspace_index()?).is_some_and(|index| !index.workspaces.is_empty()))
    }

    /// Whether the main workspace has a working copy: the repo is not bare.
    fn has_working_copy(&self) -> bool {
        self.root().join(".jj").join("working_copy").is_dir()
    }

    /// Drops the workspace store entries recording the workspace `roots`.
    pub(super) fn forget_workspaces(&self, roots: &[&Path]) -> Result<()> {
        self.update_workspace_index(|index, repo_dir| {
            index.workspaces.retain(|entry| {
                let root = normalize_path(&repo_dir.join(OsStr::from_bytes(&entry.path)));
                !roots.contains(&root.as_path())
            });
        })
    }

    /// The path of the workspace store index.
    pub(super) fn workspace_index_path(&self) -> PathBuf {
        self.repo_dir().join("workspace_store").join("index")
    }

    /// Edits the workspace store index under jj's lock on it, given the
    /// canonical repo dir its relative roots start from. A repo without an
    /// index is left alone.
    pub(super) fn update_workspace_index(
        &self,
        edit: impl FnOnce(&mut protos::simple_workspace_store::Workspaces, &Path),
    ) -> Result<()> {
        let path = self.workspace_index_path();
        let _lock = FileLock::lock(path.with_extension("lock"))?;
        let Some(mut index) = self.workspace_index()? else {
            return Ok(());
        };
        edit(&mut index, &self.canonical_repo_dir()?);

        let dir = path.parent().expect("the index is in a directory");
        let temp = file_util::new_temp_file_with_default_permissions(dir)
            .with_context(|| format!("cannot write in {}", dir.display()))?;
        fs::write(temp.path(), index.encode_to_vec())
            .with_context(|| format!("cannot write {}", temp.path().display()))?;
        temp.persist(&path)
            .with_context(|| format!("cannot replace {}", path.display()))?;
        Ok(())
    }

    /// Reads the workspace store index, `None` when the repo has none yet.
    pub(super) fn workspace_index(
        &self,
    ) -> Result<Option<protos::simple_workspace_store::Workspaces>> {
        let path = self.workspace_index_path();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(err).with_context(|| format!("cannot read {}", path.display()));
            }
        };
        let index = protos::simple_workspace_store::Workspaces::decode(&*bytes)
            .with_context(|| format!("cannot decode {}", path.display()))?;
        Ok(Some(index))
    }

    /// Adds a workspace named `name` at `root`, which must not exist, like
    /// `jj workspace add`: the jj CLI cannot run in a bare repo, which has
    /// no workspace to run in.
    pub fn add_workspace(&self, root: &Path, name: &str, user: &Identity) -> Result<()> {
        let mut layer = ConfigLayer::empty(ConfigSource::User);
        layer.set_value("user.name", user.name.as_str())?;
        layer.set_value("user.email", user.email.as_str())?;
        let hostname = gethostname::gethostname().to_string_lossy().into_owned();
        layer.set_value("operation.hostname", hostname)?;
        let username = std::env::var("USER").unwrap_or_default();
        layer.set_value("operation.username", username)?;
        let mut config = StackedConfig::with_defaults();
        config.add_layer(layer);
        let settings = UserSettings::from_config_and_home_dir(config, None)?;

        let repo_dir = self.repo_dir();
        let repo =
            RepoLoader::init_from_file_system(&settings, &repo_dir, &default_backend_factories())?
                .load_at_head(None)
                .block_on()?;
        let names = repo.view().wc_commit_ids();
        ensure!(
            !names.contains_key(WorkspaceName::new(name)),
            "the workspace {name} already exists",
        );

        fs::create_dir_all(root).with_context(|| format!("cannot create {}", root.display()))?;
        jj_lib::workspace::Workspace::init_workspace_with_existing_repo(
            root,
            &repo_dir,
            &repo,
            &*default_working_copy_factory(),
            WorkspaceNameBuf::from(name),
            None,
        )
        .block_on()
        .with_context(|| format!("cannot add a workspace in {}", root.display()))?;
        Ok(())
    }
}

impl OpenRepo {
    /// The workspaces of this repo on this machine that the view names
    /// (`names`), with their names: the main one, then the roots the
    /// workspace store records that still point back to this repo.
    /// Workspaces that cannot be read are skipped.
    pub fn workspaces(&self, names: &BTreeSet<String>) -> Result<Vec<(String, Workspace)>> {
        let main = self.jj().workspace()?;
        let mut roots = vec![main.root.clone()];
        roots.extend(self.recorded_roots(names)?);

        let mut found: Vec<(String, Workspace)> = Vec::new();
        for root in roots {
            let Ok(workspace) = Workspace::at(&root) else {
                continue;
            };
            if workspace.repo_dir != main.repo_dir || found.iter().any(|(_, ws)| ws.root == root) {
                continue;
            }
            if let Ok(name) = workspace.name()
                && names.contains(&name)
            {
                found.push((name, workspace));
            }
        }
        Ok(found)
    }

    /// The canonical roots the workspace store records for `names`.
    fn recorded_roots(&self, names: &BTreeSet<String>) -> Result<Vec<PathBuf>> {
        let store = self.workspace_store();
        let repo_dir = self.jj().repo_dir();
        let mut roots = Vec::new();
        for name in names {
            let Some(path) = store
                .get_workspace_path(name.as_ref())
                .context("cannot read the workspace store")?
            else {
                continue;
            };
            // Recorded relative to the repo dir.
            if let Ok(root) = fs::canonicalize(repo_dir.join(path)) {
                roots.push(root);
            }
        }
        Ok(roots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Fixture;

    #[test]
    fn discover_resolves_secondary_workspaces() {
        let fx = Fixture::new();
        let main = fs::canonicalize(fx.init_repo("main")).unwrap();
        fx.jj(&main, &["workspace", "add", "../child"]);
        let child = fs::canonicalize(fx.path().join("child")).unwrap();
        fs::create_dir(child.join("sub")).unwrap();

        let workspace = Workspace::discover(&child.join("sub")).unwrap();
        assert_eq!(workspace.root(), child);
        assert!(!workspace.is_main());
        assert_eq!(workspace.repo().unwrap().root(), main);
        assert_eq!(workspace.name().unwrap(), "child");

        assert!(Workspace::discover(&main).unwrap().is_main());
    }

    #[test]
    fn lists_live_workspaces_only() {
        let fx = Fixture::new();
        let main = fx.init_repo("main");
        fx.jj(&main, &["workspace", "add", "../live"]);
        fx.jj(&main, &["workspace", "add", "../deleted"]);
        fx.jj(&main, &["workspace", "add", "../forgotten"]);
        fs::remove_dir_all(fx.path().join("deleted")).unwrap();
        fx.jj(&main, &["workspace", "forget", "forgotten"]);
        let repo = JjRepo::discover(&main).unwrap().open().unwrap();

        let roots = |names: &[&str]| -> Vec<PathBuf> {
            let names = names.iter().map(|name| (*name).to_owned()).collect();
            let workspaces = repo.workspaces(&names).unwrap();
            workspaces
                .iter()
                .map(|(_, ws)| ws.root().to_owned())
                .collect()
        };
        let canonical = |name: &str| fs::canonicalize(fx.path().join(name)).unwrap();
        assert_eq!(
            roots(&["default", "live", "deleted"]),
            [canonical("main"), canonical("live")],
        );
        // Only the workspaces the view names count, the main one included;
        // a forgotten workspace stays recorded, so the view is the filter.
        assert_eq!(roots(&["live"]), [canonical("live")]);
        assert_eq!(
            roots(&["live", "forgotten"]),
            [canonical("forgotten"), canonical("live")],
        );

        // A recorded root now holding another repo's workspace is not ours.
        fx.init_repo("other");
        fx.jj(
            &fx.path().join("other"),
            &["workspace", "add", "../deleted"],
        );
        assert_eq!(
            roots(&["default", "live", "deleted"]),
            [canonical("main"), canonical("live")],
        );
    }
}
