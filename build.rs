//! Embeds the commit the binary was built from as `JJ_MESH_COMMIT`, with a
//! `+` suffix when the tree had uncommitted changes. The first source found
//! wins:
//! - the `JJ_MESH_COMMIT` env var, set by the Nix build;
//! - `.cargo_vcs_info.json`, written by `cargo package` in published crates;
//! - `git`, only when the crate root is a checkout, so that a repo above it
//!   (dotfiles in `~`) is never picked up.

use std::{env, fs, path::Path, process::Command};

fn main() {
    println!("cargo::rerun-if-env-changed=JJ_MESH_COMMIT");

    let commit = match env::var("JJ_MESH_COMMIT") {
        Ok(commit) if !commit.is_empty() => commit,
        _ => match package_commit().or_else(git_commit) {
            Some((sha, true)) => format!("{sha}+"),
            Some((sha, false)) => sha,
            None => "unknown".to_owned(),
        },
    };

    println!("cargo::rustc-env=JJ_MESH_COMMIT={commit}");
}

/// Commit and dirty flag recorded by `cargo package`.
fn package_commit() -> Option<(String, bool)> {
    let info = fs::read(".cargo_vcs_info.json").ok()?;
    let info: serde_json::Value = serde_json::from_slice(&info).ok()?;
    let sha = info["git"]["sha1"].as_str()?.get(..8)?.to_owned();
    let dirty = info["git"]["dirty"].as_bool().unwrap_or(false);
    Some((sha, dirty))
}

/// Commit and dirty flag of the git checkout at the crate root.
fn git_commit() -> Option<(String, bool)> {
    if !Path::new(".git").exists() {
        return None;
    }
    for file in [".git/HEAD", ".git/index"] {
        if Path::new(file).exists() {
            println!("cargo::rerun-if-changed={file}");
        }
    }

    let sha = git(&["rev-parse", "--short=8", "HEAD"])?;
    let dirty = git(&["status", "--porcelain"]).is_some_and(|status| !status.is_empty());
    Some((sha, dirty))
}

/// Trimmed stdout of a successful `git` command.
fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    output.status.success().then_some(stdout)
}
