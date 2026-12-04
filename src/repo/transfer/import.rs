//! Checks refusing destructive imports of a repo with its own history.
//!
//! An import fetches a mesh repo into an existing repo (see `jj-mesh
//! import`). jj merges any two histories, as they share the root op, but
//! some merges are destructive: the checks refuse them before any op head
//! or git ref moves.
//!
//! - [`check_histories`], once the incoming heads are staged and indexed:
//!   - a workspace both sides created on their own, or one the mesh
//!     forgot, would take over or drop the local working copy;
//!   - a workspace forgotten here that the mesh still uses would drop the
//!     working copy of another machine;
//!   - histories sharing no commit but the root would spread a wrong repo
//!     across the mesh for good.
//!
//!   [`check_held`] runs them against the mesh heads the repo already holds.
//! - [`check_refs`], from the mirror (see [`super::mirror`]): a git ref the
//!   merge conflicts is written as one side, which colocated imports
//!   resolve to, abandoning the other side's commits.
//!
//! A refused import leaves what it fetched unpublished: the ops and git
//! objects, and jj's keep refs (`refs/jj/keep/*`) on the incoming head
//! commits, until `jj util gc`. A retry fetches the heads again.

use std::{collections::BTreeSet, fmt};

use anyhow::{Result, anyhow};
use jj_lib::{
    backend::CommitId, object_id::ObjectId as _, op_store::OperationId, op_walk,
    operation::Operation,
};
use pollster::FutureExt as _;

use super::mirror::{GitRefs, is_imported, target};
use crate::{hint::hinted, repo::OpenRepo};

/// Marks an error refusing an import: retrying elsewhere cannot help.
#[derive(Debug)]
pub struct Refused;

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("import refused")
    }
}

/// Refuses an import against the mesh `heads` the repo already holds.
///
/// A fetch checks only the heads it brings, yet registering the repo
/// publishes its own ops over the held ones too.
pub fn check_held(repo: &OpenRepo, heads: &[OperationId]) -> Result<()> {
    check_histories(repo, &repo.op_heads().block_on()?, heads)
}

/// Refuses an import when a workspace would clash, or histories are unrelated.
///
/// The import brings the `incoming` heads into a repo at the `local` ones.
/// Histories sharing an op other than the root are related by
/// construction.
pub(super) fn check_histories(
    repo: &OpenRepo,
    local: &[OperationId],
    incoming: &[OperationId],
) -> Result<()> {
    let (local, incoming) = (load(repo, local)?, load(repo, incoming)?);
    let base = op_walk::closest_common_ancestors(local.clone(), incoming.clone()).block_on()?;
    check_workspaces(&local, &base, &incoming)?;
    let root = repo.root_operation_id();
    if base.iter().all(|op| op.id() == root) {
        check_related(repo, &local, &incoming)?;
    }
    Ok(())
}

/// Refuses workspaces created on both sides, or forgotten on either side.
///
/// Compared with the closest common ancestors `base`:
/// - a local workspace present on one side only was created on both sides,
///   or forgotten on the mesh: the merge would take over or drop it;
/// - a mesh workspace the `local` ops forgot would, once published, drop
///   the working copy of the machine using it.
fn check_workspaces(local: &[Operation], base: &[Operation], incoming: &[Operation]) -> Result<()> {
    let (local, base, incoming) = (workspaces(local)?, workspaces(base)?, workspaces(incoming)?);
    let clashes: Vec<&str> = local
        .iter()
        .filter(|name| base.contains(*name) != incoming.contains(*name))
        .map(String::as_str)
        .collect();
    if !clashes.is_empty() {
        return Err(hinted(
            format!(
                "workspaces {} were created on both sides on their own, or forgotten on the mesh",
                clashes.join(", ")
            ),
            "Rename them here with `jj workspace rename`",
        )
        .context(Refused));
    }
    let forgotten: Vec<&str> = base
        .intersection(&incoming)
        .filter(|name| !local.contains(*name))
        .map(String::as_str)
        .collect();
    if !forgotten.is_empty() {
        return Err(hinted(
            format!(
                "workspaces {} were forgotten or renamed here, but the mesh still uses them",
                forgotten.join(", ")
            ),
            "Undo the forget or rename here with `jj op revert`, or import with \
             `--workspace` set to the former name",
        )
        .context(Refused));
    }
    Ok(())
}

/// Refuses ops whose view heads share no ancestor but the root commit.
fn check_related(repo: &OpenRepo, local: &[Operation], incoming: &[Operation]) -> Result<()> {
    let heads = |ops: &[Operation]| -> Result<Vec<CommitId>> {
        let mut heads = Vec::new();
        for op in ops {
            heads.extend(op.view().block_on()?.heads().iter().cloned());
        }
        Ok(heads)
    };
    let index = repo.merged_index(&[local, incoming].concat())?;
    let shared = index
        .as_index()
        .common_ancestors(&heads(local)?, &heads(incoming)?)
        .block_on()?;
    if shared.iter().any(|id| !repo.is_root_commit(id)) {
        return Ok(());
    }
    Err(anyhow!("the histories share no commit").context(Refused))
}

/// Refuses the imported git refs the merge conflicts.
///
/// Such a ref is resolved in both the `local` and `incoming` merged refs,
/// and conflicted in the `merged` ones. A conflict one side already holds
/// is not the import's doing.
pub(super) fn check_refs(merged: &GitRefs, local: &GitRefs, incoming: &GitRefs) -> Result<()> {
    let conflicts: Vec<String> = merged
        .iter()
        .filter(|(name, merged)| {
            is_imported(name)
                && !merged.is_resolved()
                && target(local, name).is_resolved()
                && target(incoming, name).is_resolved()
        })
        .map(|(name, merged)| {
            let sides: Vec<String> = merged
                .present_adds()
                .map(|id| id.hex()[..12].to_owned())
                .collect();
            format!("{} ({})", name.as_str(), sides.join(", "))
        })
        .collect();
    if conflicts.is_empty() {
        return Ok(());
    }
    Err(hinted(
        format!(
            "git refs point to different commits on each side: {}",
            conflicts.join("; ")
        ),
        "Make them agree and retry: `jj git fetch` from a repo with the remote \
         configured, or move or delete the bookmark (then `jj git export` in a \
         non-colocated repo)",
    )
    .context(Refused))
}

/// The workspace names of the views of `ops`.
fn workspaces(ops: &[Operation]) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for op in ops {
        let view = op.view().block_on()?;
        names.extend(
            view.wc_commit_ids()
                .keys()
                .map(|name| name.as_str().to_owned()),
        );
    }
    Ok(names)
}

/// Loads the operations `ids`.
fn load(repo: &OpenRepo, ids: &[OperationId]) -> Result<Vec<Operation>> {
    ids.iter()
        .map(|id| repo.load_operation(id).block_on())
        .collect()
}
