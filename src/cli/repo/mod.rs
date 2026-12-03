//! `jj-mesh repo`: manage the repos synchronized on the mesh.

mod add;
mod batch;
mod clone;
mod forget;
mod import;
mod pull;
mod remove;
mod rename;
mod settings;

use std::path::Path;

use anyhow::{Result, ensure};
use clap::{Args, Subcommand};

pub(super) use self::{
    add::{AddArgs, run as add},
    clone::{CloneArgs, run as clone},
    import::{ImportArgs, run as import},
};
use crate::{
    cli::ui,
    config::{ConfigDir, validate_name},
    repo::{JjRepo, Workspace, spawn_error},
};

/// Manage the repos synchronized on the mesh
///
/// Registered repos will be synced on the mesh and available for other
/// machines to clone. Use `jj-mesh status` to list the repos currently
/// available on the mesh.
#[derive(Debug, Args)]
pub struct RepoArgs {
    #[command(subcommand)]
    command: RepoCommand,
}

#[derive(Debug, Subcommand)]
enum RepoCommand {
    Add(add::AddArgs),
    Clone(clone::CloneArgs),
    Forget(forget::ForgetArgs),
    Import(import::ImportArgs),
    Remove(remove::RemoveArgs),
    Rename(rename::RenameArgs),
}

/// Runs the `repo` command.
pub fn run(args: RepoArgs, dir: &ConfigDir) -> Result<()> {
    match args.command {
        RepoCommand::Add(args) => add::run(args, dir),
        RepoCommand::Clone(args) => clone::run(args, dir),
        RepoCommand::Forget(args) => forget::run(args, dir),
        RepoCommand::Import(args) => import::run(args, dir),
        RepoCommand::Remove(args) => remove::run(args, dir),
        RepoCommand::Rename(args) => rename::run(args, dir),
    }
}

/// The repo of the workspace at `path`.
///
/// Warns when the workspace is a secondary one: `verb` (e.g. "adding")
/// covers the whole repo.
fn discover_repo(path: &Path, verb: &str) -> Result<JjRepo> {
    let workspace = Workspace::discover(path)?;
    let repo = workspace.repo()?;
    if !workspace.is_main() {
        ui::warning(format_args!(
            "{} is a secondary workspace, {verb} its repo at {} (all its workspaces are synced)",
            ui::path(workspace.root()),
            ui::path(repo.root()),
        ));
    }
    Ok(repo)
}

/// Names the main workspace of `repo` for the mesh, returning a new name.
///
/// Uses `requested`, or the machine name while it has jj's `default` name,
/// so workspace names stay unique across the mesh; a deliberately named
/// workspace is kept. Returns the new name only when it changed.
fn name_main_workspace(
    repo: &JjRepo,
    requested: Option<String>,
    machine: &str,
) -> Result<Option<String>> {
    let current = repo.workspace()?.name()?;
    let name = match requested {
        Some(name) => name,
        None if current == "default" => machine.to_owned(),
        None => return Ok(None),
    };
    if name == current {
        return Ok(None);
    }
    // The daemon would leave a workspace with an invalid name unsynced.
    validate_name("workspace", &name)?;
    jj(Some(repo.root()), &["workspace", "rename", &name])?;
    Ok(Some(name))
}

/// The value of the jj config `key` as seen from `dir`, `None` when unset.
fn config(dir: Option<&Path>, key: &str) -> Option<String> {
    jj(dir, &["config", "get", key])
        .ok()
        .map(|value| value.trim().to_owned())
}

/// Runs a jj command, surfacing its stderr on failure. Returns its stdout.
fn jj(dir: Option<&Path>, args: &[&str]) -> Result<String> {
    let mut command = std::process::Command::new(crate::repo::jj_bin());
    if let Some(dir) = dir {
        command.current_dir(dir);
    }
    let out = command
        .args(args)
        .output()
        .map_err(|err| spawn_error(err, dir))?;
    // Diagnostics embed bytes read from repo files; mask them line by
    // line so escape sequences never reach the terminal.
    let stderr: Vec<String> = String::from_utf8_lossy(&out.stderr)
        .trim()
        .lines()
        .map(crate::config::sanitize)
        .collect();
    ensure!(
        out.status.success(),
        "jj {} failed:\n{}",
        args.join(" "),
        stderr.join("\n"),
    );
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}
