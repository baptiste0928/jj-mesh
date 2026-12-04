//! `jj-mesh repo import`: attach an existing repo to a mesh repo.

use std::path::PathBuf;

use anyhow::{Result, ensure};
use clap::{Args, ValueHint};
use clap_complete::ArgValueCandidates;

use super::{
    jj,
    pull::pull,
    settings::{Scope, SettingsArgs},
};
use crate::{
    cli::{complete, ui},
    config::{ConfigDir, MeshState, Repo},
    daemon::control::{self, Request},
    hint::hinted,
};

/// Import an existing repo into a mesh repo (experimental)
///
/// Merges the history of a jj repo with the mesh repo's, as if it were a
/// clone of it, and keeps it in sync from then on: typically a separate
/// clone of the same upstream, or a clone that was forgotten with
/// `jj-mesh repo forget`.
///
/// The import is refused when the merge would be destructive: when both
/// copies created a workspace with the same name, or one of them forgot a
/// workspace the other still has; when the histories share no commit; or
/// when a bookmark, remote-tracking bookmark or tag points to different
/// commits on each side.
#[derive(Debug, Args)]
pub struct ImportArgs {
    /// Name or id of the repo in the mesh
    #[arg(add = ArgValueCandidates::new(complete::mesh_repos))]
    name: String,

    /// Path inside the jj repo to import (defaults to the current directory)
    #[arg(value_hint = ValueHint::DirPath)]
    path: Option<PathBuf>,

    /// Rename the main workspace (defaults to the machine name for `default`)
    ///
    /// We assign a workspace for each copy of the repo across the mesh, so
    /// the current head of each machine is displayed in `jj log`.
    #[arg(long)]
    workspace: Option<String>,

    /// Skip the confirmation prompt
    #[arg(long, short = 'y')]
    yes: bool,

    #[command(flatten)]
    settings: SettingsArgs,
}

/// Runs the `repo import` command.
pub fn run(args: ImportArgs, dir: &ConfigDir) -> Result<()> {
    let path = args.path.unwrap_or_else(|| PathBuf::from("."));
    let repo = super::discover_repo(&path, "importing")?;
    let root = repo.root();

    // Best-effort pre-checks, so a doomed import fails before the rename
    // and settings below change the repo (the daemon re-validates).
    control::ensure_daemon_blocking(dir)?;
    let state = MeshState::load(dir)?;
    let id = state.resolve_repo(&args.name)?;
    let quoted = shell_words::quote(&args.name);
    ensure!(
        !state.machine.server,
        hinted(
            "cannot import on a server, which holds every mesh repo in a bare repo",
            format!(
                "Import it on another machine, or `jj-mesh clone {quoted}` here, then fetch \
                 from this copy with `jj git remote add` and `jj git fetch --remote`"
            ),
        )
    );
    let registered = Repo {
        path: root.to_owned(),
        bare: false,
    };
    state.check_clone(&id, registered)?;

    // The merged history spreads to every machine, and sync never deletes.
    let prompt = format!(
        "Merge the history of {} into the mesh repo {}? This cannot be undone",
        ui::path(root),
        args.name,
    );
    if !args.yes && !ui::approve(&prompt)? {
        ui::info("Aborted");
        return Ok(());
    }

    let renamed = super::name_main_workspace(&repo, args.workspace, &state.machine.name)?;
    // Written before registration: the daemon reads them once.
    args.settings.write(root, Scope::Repo)?;

    let request = Request::ImportRepo {
        name: args.name.clone(),
        path: root.to_owned(),
    };
    if let Err(err) = pull(dir, &args.name, &request) {
        if let Some(name) = renamed {
            ui::note(format_args!("The main workspace keeps its new name {name}"));
        }
        if !args.settings.is_empty() {
            ui::note("The settings stay written to the repo config");
        }
        return Err(err);
    }

    // Any jj command merges both histories; doing it here leaves the repo
    // ready to use, and shows a problem with the merge right away.
    if let Err(err) = jj(Some(root), &["status"]) {
        ui::warning(format_args!("Imported, but jj fails in the repo: {err:#}"));
        ui::hint(format_args!(
            "Run `jj status` in {}, and `jj workspace update-stale` if the working copy is stale",
            ui::path(root),
        ));
    }
    ui::success(format_args!(
        "Imported repo {} at {}",
        args.name,
        ui::path(root)
    ));
    Ok(())
}
