//! `jj-mesh repo`: manage the repos synchronized on the mesh.

mod add;
mod batch;
mod clone;
mod forget;
mod remove;
mod rename;
mod settings;

use std::path::Path;

use anyhow::{Result, ensure};
use clap::{Args, Subcommand};

pub(super) use self::{
    add::{AddArgs, run as add},
    clone::{CloneArgs, run as clone},
};
use crate::{config::ConfigDir, repo::spawn_error};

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
    Remove(remove::RemoveArgs),
    Rename(rename::RenameArgs),
}

/// Runs the `repo` command.
pub fn run(args: RepoArgs, dir: &ConfigDir) -> Result<()> {
    match args.command {
        RepoCommand::Add(args) => add::run(args, dir),
        RepoCommand::Clone(args) => clone::run(args, dir),
        RepoCommand::Forget(args) => forget::run(args, dir),
        RepoCommand::Remove(args) => remove::run(args, dir),
        RepoCommand::Rename(args) => rename::run(args, dir),
    }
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
