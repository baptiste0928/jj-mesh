//! End-to-end transfer tests: fetch/serve exchanges over in-memory stream
//! pairs against real jj repos, as the daemon runs them over QUIC.

use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
};

use jj_lib::{backend::CommitId, object_id::ObjectId as _};

use super::*;
use crate::{
    config::ObjectHash,
    net::{
        fetch::{
            FetchRequest, GitFrame, GitRequest, MAX_GIT_FRAME_SIZE, OpFrame, PhaseCompressor,
            WireObjectKind,
        },
        wire::{MAX_FRAME_SIZE, read_message, write_message},
    },
    repo::OpenRepo,
    testing::*,
};

#[tokio::test]
async fn fast_forward_sync_transfers_ops_and_git_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");

    // Real file content on a, so commits, trees and blobs must travel.
    fs::write(a.join("file.txt"), "mesh content\n").unwrap();
    fx.jj(&a, &["commit", "-m", "add file"]);
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@-"]);

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    let outcome = sync_once(&rb, &ra, &wants).await;

    assert!(outcome.ops > 0);
    assert!(outcome.git_objects > 0);
    // The wanted heads were published: they superseded b's old head.
    assert_eq!(rb.op_heads().await.unwrap(), wants);
    // And they were indexed before publication.
    assert_heads_indexed(&rb).await;

    // jj itself must accept the synced repo: log walks commits, which
    // requires the git objects and the change-id extras. The fork
    // shares the workspace name with `a` (real machines never do; the
    // clone flow assigns unique names), so b's working copy is
    // legitimately stale and skipped here.
    fx.jj(&b, &["op", "log", "--ignore-working-copy"]);
    fx.jj(&b, &["log", "-r", "all()", "--ignore-working-copy"]);

    // Re-fetching the same heads is a no-op.
    let again = sync_once(&rb, &ra, &wants).await;
    assert_eq!(again.ops, 0);
    assert_eq!(rb.op_heads().await.unwrap(), wants);
}

/// A bare repo starts at the root operation, which the first fetch
/// supersedes like any local head.
#[tokio::test]
async fn fetch_into_bare_repo_supersedes_the_root() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "file.txt", "content");
    let bare = crate::repo::JjRepo::init_bare(&fx.path().join("bare"), ObjectHash::Sha1).unwrap();
    let (ra, rb) = (open(&a), Arc::new(bare.open().unwrap()));
    assert!(!bare.has_workspaces().unwrap());
    assert_eq!(
        rb.op_heads().await.unwrap(),
        [rb.root_operation_id().clone()]
    );

    let wants = ra.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;
    assert_eq!(rb.op_heads().await.unwrap(), wants);
    assert_heads_indexed(&rb).await;
}

/// Repos of different git object hashes refuse to sync, before any git
/// object is requested.
#[tokio::test]
async fn fetch_refuses_another_object_hash() {
    let fx = Fixture::new();
    let a = fx.init_repo_hashed("a", ObjectHash::Sha256);
    fx.commit_file(&a, "file.txt", "content");
    let bare = crate::repo::JjRepo::init_bare(&fx.path().join("bare"), ObjectHash::Sha1).unwrap();
    let (ra, rb) = (open(&a), Arc::new(bare.open().unwrap()));

    let wants = ra.op_heads().await.unwrap();
    let err = try_sync(&rb, &ra, &wants, GitTransferFormat::Pack)
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("object hash"), "{err:#}");
    assert_eq!(
        rb.op_heads().await.unwrap(),
        [rb.root_operation_id().clone()]
    );
}

/// Stored but unpublished heads are fetched again; published ones are not.
#[tokio::test]
async fn stored_but_unpublished_heads_are_missing() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");
    fx.jj(&a, &["new", "-m", "on a"]);
    let (ra, rb) = (open(&a), open(&b));
    let a_heads = ra.op_heads().await.unwrap();
    let b_heads = rb.op_heads().await.unwrap();

    assert_eq!(rb.missing_heads(&a_heads).unwrap(), a_heads);
    assert_eq!(ra.missing_heads(&b_heads).unwrap(), vec![]);
    assert_eq!(ra.missing_heads(&a_heads).unwrap(), vec![]);
    let root = ra.root_operation_id().clone();
    assert_eq!(ra.missing_heads(&[root]).unwrap(), vec![]);

    let head = &a_heads[0];
    let op = ra.read_operation(head).await.unwrap();
    let mut writes = rb.raw_write_batch();
    writes
        .write_view_bytes(&op.view_id, &ra.read_view_bytes(&op.view_id).unwrap())
        .unwrap();
    writes
        .write_operation_bytes(head, &ra.read_operation_bytes(head).unwrap())
        .unwrap();
    writes.persist().unwrap();
    assert!(rb.has_operation(head).await.unwrap());
    assert_eq!(rb.missing_heads(&a_heads).unwrap(), a_heads);

    sync_once(&rb, &ra, &a_heads).await;
    assert_eq!(rb.op_heads().await.unwrap(), a_heads);
    assert_eq!(rb.missing_heads(&a_heads).unwrap(), vec![]);
}

/// An incremental sync must carry only the objects the change touched,
/// not the whole working tree: the server prunes everything reachable
/// from the fetcher's haves.
#[tokio::test]
async fn incremental_sync_transfers_only_changed_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    // Enough files that a full-tree resend would be conspicuous.
    for n in 0..20 {
        fs::write(a.join(format!("file{n}.txt")), format!("content {n}\n")).unwrap();
    }
    fx.jj(&a, &["commit", "-m", "populate"]);
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");

    // b now has every object; a changes a single file.
    fs::write(a.join("file0.txt"), "changed\n").unwrap();
    fx.jj(&a, &["commit", "-m", "one change"]);

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    let outcome = sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;

    // The changed blob, the root tree and the commits, nowhere near the
    // 20-plus objects a full resend carries.
    assert!(
        outcome.git_objects < 10,
        "sent {} objects",
        outcome.git_objects
    );
    assert_eq!(rb.op_heads().await.unwrap(), wants);
}

/// A commit on an older commit, which the fetcher holds but not as a
/// head (what rebases and `jj new <rev>` produce), sends only its own
/// objects: not the base's history, nor the files changed since the base.
#[tokio::test]
async fn sync_on_top_of_an_older_commit_transfers_only_new_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..20 {
        fs::create_dir_all(a.join("dir")).unwrap();
        fs::write(a.join(format!("dir/file{n}.txt")), format!("content {n}\n")).unwrap();
        fx.jj(&a, &["commit", "-m", &format!("commit {n}")]);
    }
    fork(&a, &fx.path().join("loose"));
    fork(&a, &fx.path().join("pack"));

    fx.jj(&a, &["new", "-r", "description(substring:\"commit 10\")"]);
    fx.commit_file(&a, "dir/side.txt", "side");

    let ra = open(&a);
    let wants = ra.op_heads().await.unwrap();
    for format in [GitTransferFormat::Loose, GitTransferFormat::Pack] {
        let fetcher = open(&fx.path().join(format!("{format:?}").to_lowercase()));
        sync_exact(&fetcher, &ra, &wants, format).await;
        assert_eq!(fetcher.op_heads().await.unwrap(), wants);
    }
}

/// A replacement ref on the server does not leak into the transfer: the
/// commits travel as their raw objects, with their own closures.
#[tokio::test]
async fn sync_ignores_replacement_refs() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "base.txt", "base");
    fork(&a, &fx.path().join("loose"));
    fork(&a, &fx.path().join("pack"));
    fx.commit_file(&a, "old.txt", "old");
    fx.commit_file(&a, "new.txt", "new");

    let commit = |rev| fx.jj_output(&a, &["log", "-r", rev, "--no-graph", "-T", "commit_id"]);
    git(
        open(&a).git().path(),
        &["replace", &commit("@-"), &commit("@--")],
    );
    let ra = open(&a);
    let wants = ra.op_heads().await.unwrap();
    for format in [GitTransferFormat::Loose, GitTransferFormat::Pack] {
        let fetcher = open(&fx.path().join(format!("{format:?}").to_lowercase()));
        sync_exact(&fetcher, &ra, &wants, format).await;
        assert_eq!(fetcher.op_heads().await.unwrap(), wants);
    }
}

/// A fetcher with commits of its own, unknown to the server, still gets
/// only what it lacks: its haves are the commits the fetched views share
/// with it, not its own heads.
#[tokio::test]
async fn sync_with_local_commits_transfers_only_new_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..5 {
        fx.commit_file(&a, &format!("file{n}.txt"), &format!("commit {n}"));
    }
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");
    fx.commit_file(&b, "b.txt", "from b");
    fx.commit_file(&a, "a.txt", "from a");

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
}

/// Histories that diverged long ago, both rewriting the same commit,
/// still transfer only what the fetcher lacks: commits it holds hidden
/// are neither resent nor lost as bases.
#[tokio::test]
async fn sync_after_divergence_transfers_only_new_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..5 {
        fx.commit_file(&a, &format!("file{n}.txt"), &format!("commit {n}"));
    }
    let b = fx.path().join("b");
    fork(&a, &b);
    fx.jj(&b, &["describe", "-r", "@-", "-m", "from b"]);
    for n in 0..20 {
        fx.commit_file(&b, &format!("b{n}.txt"), &format!("b {n}"));
    }
    fs::write(a.join("file4.txt"), "edited\n").unwrap();
    fx.jj(&a, &["status"]);
    fx.jj(&a, &["describe", "-r", "@-", "-m", "from a"]);

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
}

/// An incremental sync past the pack threshold lands as one pack in the
/// live repo, complete, and leaves no keep file behind once applied.
#[tokio::test]
async fn large_incremental_sync_switches_to_a_pack() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "base.txt", "base");
    let b = fx.path().join("b");
    fork(&a, &b);
    for dir in 0..16 {
        fs::create_dir(a.join(format!("dir{dir}"))).unwrap();
        for file in 0..serve::PACK_MIN_OBJECTS / 16 {
            fs::write(
                a.join(format!("dir{dir}/{file}.txt")),
                format!("{dir} {file}\n"),
            )
            .unwrap();
        }
    }
    fx.jj(&a, &["commit", "-m", "many files"]);

    let (ra, rb) = (open(&a), open(&b));
    let git_dir = rb.git().path().to_owned();
    let packs = pack_files(&git_dir, "pack");
    let wants = ra.op_heads().await.unwrap();
    let outcome = sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
    assert!(outcome.git_objects >= serve::PACK_MIN_OBJECTS);
    assert_eq!(pack_files(&git_dir, "pack"), packs + 1);
    assert_eq!(pack_files(&git_dir, "keep"), 0);
}

/// A clone receives the server's object store as it is: each of its pack
/// files, then its loose objects packed, and ends complete.
#[tokio::test]
async fn clone_receives_the_object_store() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..5 {
        fx.commit_file(&a, &format!("file{n}.txt"), &format!("commit {n}"));
    }
    let server_git = open(&a).git().path().to_owned();
    git(&server_git, &["gc", "--quiet"]);
    fx.commit_file(&a, "packed.txt", "after gc");
    git(&server_git, &["repack", "-q", "-d"]);
    fx.commit_file(&a, "loose.txt", "after repack");
    let packs = pack_files(&server_git, "pack");
    assert!(packs > 1);

    let b = fx.init_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    try_sync(&rb, &ra, &wants, GitTransferFormat::Store)
        .await
        .unwrap();
    assert_complete(&rb);
    let git_dir = rb.git().path().to_owned();
    assert_eq!(pack_files(&git_dir, "pack"), packs + 1);
    assert_eq!(pack_files(&git_dir, "keep"), 0);
}

/// A store transfer cut short can leave the fetcher every commit but not
/// their trees: the retry still receives the whole store.
#[tokio::test]
async fn store_retry_after_a_partial_transfer_is_complete() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..3 {
        fx.commit_file(&a, &format!("file{n}.txt"), &format!("commit {n}"));
    }
    let b = fx.init_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    let server = ra.git();
    let fetcher = rb.git();
    for id in object_ids(server.path(), Some("commit")) {
        let object = server.find_object(gix::ObjectId::from_hex(id.as_bytes()).unwrap());
        let data = &object.unwrap().data;
        gix::prelude::Write::write_buf(&fetcher.objects, gix::object::Kind::Commit, data).unwrap();
    }

    let wants = ra.op_heads().await.unwrap();
    try_sync(&rb, &ra, &wants, GitTransferFormat::Store)
        .await
        .unwrap();
    assert_complete(&rb);
}

/// The closure is emitted parents first, each commit after its whole
/// closure, with no duplicates, across merges: any prefix of the stream
/// leaves a store where every commit has its trees and ancestry.
#[tokio::test]
async fn closure_is_emitted_parents_first() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "base.txt", "base");
    // Two branches and their merge, plus a merge with an older parent.
    fx.jj(&a, &["new", "-r", "@-", "-m", "left"]);
    fx.commit_file(&a, "left.txt", "left");
    fx.jj(&a, &["new", "-r", "root()", "-m", "right"]);
    fx.commit_file(&a, "right.txt", "right");
    fx.jj(
        &a,
        &[
            "new",
            "description(substring:\"left\")",
            "description(substring:\"right\")",
        ],
    );
    fx.commit_file(&a, "merge.txt", "merged");
    fx.jj(&a, &["new", "description(substring:\"base\")", "@-"]);

    let ra = open(&a);
    let emitted = closure(&ra, &view_heads(&ra).await, &[]);
    let git_dir = ra.git().path().to_owned();
    for (n, (id, kind)) in emitted.iter().enumerate() {
        assert!(
            !emitted[..n].iter().any(|(other, _)| other == id),
            "{id} emitted twice"
        );
        if *kind != WireObjectKind::Commit {
            continue;
        }
        for object in git_output(&git_dir, &["rev-list", "--objects", &id.to_string()]).lines() {
            let object =
                gix::ObjectId::from_hex(object.split(' ').next().unwrap().as_bytes()).unwrap();
            assert!(
                object == *id || emitted[..n].iter().any(|(other, _)| *other == object),
                "{id} emitted before {object}",
            );
        }
    }
}

/// Rewriting a commit the fetcher holds (a working-copy snapshot, a
/// description, a rebase) sends only what changed since that version.
#[tokio::test]
async fn sync_after_rewrites_transfers_only_new_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "trunk.txt", "trunk");
    for n in 0..5 {
        fs::write(a.join(format!("wip{n}.txt")), format!("wip {n}\n")).unwrap();
    }
    fx.jj(&a, &["commit", "-m", "wip"]);
    fx.commit_file(&a, "next.txt", "next");
    let b = fx.path().join("b");
    fork(&a, &b);
    let (ra, rb) = (open(&a), open(&b));

    // A snapshot of one more edit to the working copy.
    fs::write(a.join("wip0.txt"), "edited\n").unwrap();
    fx.jj(&a, &["status"]);
    let wants = ra.op_heads().await.unwrap();
    let outcome = sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
    assert!(
        outcome.git_objects <= 3,
        "sent {} objects",
        outcome.git_objects
    );

    // A description, and the stack rebased onto a new trunk commit.
    fx.jj(
        &a,
        &[
            "describe",
            "-r",
            "description(substring:\"wip\")",
            "-m",
            "described",
        ],
    );
    fx.jj(
        &a,
        &[
            "new",
            "-r",
            "description(substring:\"trunk\")",
            "-m",
            "trunk 2",
        ],
    );
    fx.commit_file(&a, "trunk2.txt", "trunk 2");
    fx.jj(
        &a,
        &[
            "rebase",
            "-s",
            "description(substring:\"described\")",
            "-d",
            "description(substring:\"trunk 2\")",
        ],
    );
    let wants = ra.op_heads().await.unwrap();
    sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
}

/// A conflicted commit stores its terms as whole-tree subtrees: its sides
/// are compared against its parents' and other versions' trees, so only
/// the base term's differences are resent, not whole trees.
#[tokio::test]
async fn sync_of_a_conflict_transfers_its_terms_sparsely() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..10 {
        fs::write(a.join(format!("file{n}.txt")), format!("content {n}\n")).unwrap();
    }
    fx.jj(&a, &["commit", "-m", "base"]);
    fx.commit_file(&a, "file0.txt", "left");
    fx.jj(&a, &["new", "-r", "description(substring:\"base\")"]);
    fx.commit_file(&a, "file0.txt", "right");
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");

    fx.jj(
        &a,
        &[
            "rebase",
            "-r",
            "description(substring:\"right\")",
            "-d",
            "description(substring:\"left\")",
        ],
    );
    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    let outcome = try_sync(&rb, &ra, &wants, GitTransferFormat::Loose)
        .await
        .unwrap();
    assert_complete(&rb);
    // A full resend of the three terms carries over 30 objects.
    assert!(
        outcome.git_objects < 12,
        "sent {} objects",
        outcome.git_objects
    );
}

/// A new empty commit on the working copy, whose op references nothing
/// else (no git HEAD outside colocated repos): the fetcher's view heads
/// still bound what is sent.
#[tokio::test]
async fn sync_of_a_new_commit_transfers_only_new_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    for n in 0..5 {
        fx.commit_file(&a, &format!("file{n}.txt"), &format!("commit {n}"));
    }
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");
    fx.jj(&a, &["new"]);

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    let outcome = sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
    assert!(
        outcome.git_objects <= 1,
        "sent {} objects",
        outcome.git_objects
    );
}

/// Divergent op heads on the server are served from their merged index.
#[tokio::test]
async fn sync_of_divergent_server_heads_transfers_only_new_objects() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "base.txt", "base");
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");
    let ra = open(&a);
    let base = ra.op_heads().await.unwrap().remove(0);
    fx.commit_file(&a, "left.txt", "left");
    fx.jj(
        &a,
        &[
            "--at-op",
            &base.hex(),
            "--ignore-working-copy",
            "new",
            "-m",
            "right",
        ],
    );

    let wants = ra.op_heads().await.unwrap();
    assert_eq!(wants.len(), 2);
    let rb = open(&b);
    sync_exact(&rb, &ra, &wants, GitTransferFormat::Loose).await;
}

/// Wants the op log does not reference are refused: a peer cannot pull
/// arbitrary objects out of the git store.
#[tokio::test]
async fn closure_refuses_wants_outside_the_op_log() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    let ra = open(&a);
    let git_dir = ra.git().path().to_owned();
    let tree = git_output(&git_dir, &["hash-object", "-t", "tree", "-w", "/dev/null"]);
    let stray = git_output(&git_dir, &["commit-tree", &tree, "-m", "stray"]);

    let wants = [CommitId::new(
        data_encoding::HEXLOWER.decode(stray.as_bytes()).unwrap(),
    )];
    let err = serve::walk_git_closure(&ra, &[], &wants).unwrap_err();
    assert!(
        format!("{err:#}").contains("not in the operation log"),
        "{err:#}"
    );
}

/// Moving a directory resends its content, matched by path only, but the
/// fetcher still ends complete.
#[tokio::test]
async fn sync_of_a_moved_directory_is_complete() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fs::create_dir(a.join("old")).unwrap();
    for n in 0..5 {
        fs::write(a.join(format!("old/file{n}.txt")), format!("content {n}\n")).unwrap();
    }
    fx.jj(&a, &["commit", "-m", "old"]);
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");
    fs::rename(a.join("old"), a.join("new")).unwrap();
    fx.jj(&a, &["commit", "-m", "moved"]);

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    try_sync(&rb, &ra, &wants, GitTransferFormat::Loose)
        .await
        .unwrap();
    assert_complete(&rb);
}

#[tokio::test]
async fn divergent_sync_keeps_both_heads() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fork(&a, &fx.path().join("b"));
    let b = fx.path().join("b");

    fx.jj(&a, &["new", "-m", "from a"]);
    fx.jj(&b, &["new", "-m", "from b"]);

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    let b_head_before = rb.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;

    // Both lines of history stay: divergence is left for jj.
    let mut expected: Vec<OperationId> = wants;
    expected.extend(b_head_before);
    expected.sort_unstable();
    let mut heads = rb.op_heads().await.unwrap();
    heads.sort_unstable();
    assert_eq!(heads, expected);
    assert_heads_indexed(&rb).await;
    fx.jj(&b, &["op", "log"]);
}

#[tokio::test]
async fn colocated_sync_mirrors_git_branches() {
    let fx = Fixture::new();
    let dir_a = fx.path().join("a");
    fx.jj(fx.path(), &["git", "init", "--colocate", "a"]);
    fx.jj(&dir_a, &["describe", "-m", "base"]);
    fx.jj(&dir_a, &["bookmark", "create", "main", "-r", "@"]);
    // A jj command after the bookmark exports it to the colocated git.
    fx.jj(&dir_a, &["new", "-m", "past-bookmark"]);
    fork(&dir_a, &fx.path().join("b"));
    let dir_b = fx.path().join("b");

    fs::write(dir_a.join("file.txt"), "moved\n").unwrap();
    fx.jj(&dir_a, &["commit", "-m", "advance"]);
    fx.jj(&dir_a, &["bookmark", "set", "main", "-r", "@-"]);
    // Export the bookmark move to git on a.
    fx.jj(&dir_a, &["new", "-m", "trigger export"]);

    let (ra, rb) = (open(&dir_a), open(&dir_b));
    assert!(rb.is_colocated());
    let wants = ra.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;

    // The git branch in b's colocated .git must match a's export.
    let expected = git_rev(&dir_a, "refs/heads/main");
    assert_eq!(git_rev(&dir_b, "refs/heads/main"), expected);
    fx.jj(&dir_b, &["log", "-r", "all()"]);
}

/// A git HEAD symbolic to a branch the mirror moves must be detached at
/// its current commit first, as jj's export does: otherwise git's index
/// and worktree fall behind the branch, and jj's next import reads the
/// jump as a checkout.
#[tokio::test]
async fn mirror_detaches_head_before_moving_its_branch() {
    let fx = Fixture::new();
    let dir_a = fx.path().join("a");
    fx.jj(fx.path(), &["git", "init", "--colocate", "a"]);
    fx.jj(&dir_a, &["describe", "-m", "base"]);
    fx.jj(&dir_a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&dir_a, &["new", "-m", "export"]);
    fork(&dir_a, &fx.path().join("b"));
    let dir_b = fx.path().join("b");

    // The user checks the branch out in b's colocated git.
    git(
        &dir_b.join(".git"),
        &["symbolic-ref", "HEAD", "refs/heads/main"],
    );
    let checked_out = git_rev(&dir_b, "refs/heads/main");

    fs::write(dir_a.join("file.txt"), "moved\n").unwrap();
    fx.jj(&dir_a, &["commit", "-m", "advance"]);
    fx.jj(&dir_a, &["bookmark", "set", "main", "-r", "@-"]);
    fx.jj(&dir_a, &["new", "-m", "trigger export"]);

    let (ra, rb) = (open(&dir_a), open(&dir_b));
    let wants = ra.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;

    assert_eq!(
        git_rev(&dir_b, "refs/heads/main"),
        git_rev(&dir_a, "refs/heads/main")
    );
    assert_eq!(git_rev(&dir_b, "HEAD"), checked_out);
    assert!(
        !git_ok(&dir_b.join(".git"), &["symbolic-ref", "-q", "HEAD"]),
        "HEAD must be detached"
    );
}

/// [`mirror_detaches_head_before_moving_its_branch`], in the git worktree
/// of a colocated secondary workspace: each worktree has its own HEAD.
#[tokio::test]
async fn mirror_detaches_worktree_head_before_moving_its_branch() {
    let fx = Fixture::new();
    let dir_a = fx.path().join("a");
    fx.jj(fx.path(), &["git", "init", "--colocate", "a"]);
    fx.jj(&dir_a, &["describe", "-m", "base"]);
    fx.jj(&dir_a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&dir_a, &["new", "-m", "export"]);
    fork(&dir_a, &fx.path().join("b"));
    let dir_b = fx.path().join("b");
    fx.jj(&dir_b, &["workspace", "add", "--colocate", "../child"]);
    let child_git = fx.path().join("child").join(".git");

    // The user checks the branch out in the child's worktree.
    git(&child_git, &["symbolic-ref", "HEAD", "refs/heads/main"]);
    let checked_out = git_rev(&dir_b, "refs/heads/main");

    fs::write(dir_a.join("file.txt"), "moved\n").unwrap();
    fx.jj(&dir_a, &["commit", "-m", "advance"]);
    fx.jj(&dir_a, &["bookmark", "set", "main", "-r", "@-"]);
    fx.jj(&dir_a, &["new", "-m", "trigger export"]);

    let (ra, rb) = (open(&dir_a), open(&dir_b));
    let wants = ra.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;

    assert_eq!(
        git_rev(&dir_b, "refs/heads/main"),
        git_rev(&dir_a, "refs/heads/main")
    );
    assert_eq!(git_rev_at(&child_git, "HEAD"), checked_out);
    assert!(
        !git_ok(&child_git, &["symbolic-ref", "-q", "HEAD"]),
        "the worktree HEAD must be detached"
    );
}

/// A fresh colocated repo has an unborn HEAD symbolic to `main`, and its
/// directory is empty. When the mirror creates `main`, HEAD must stay
/// unborn: otherwise jj's next import reads a checkout of `main`, and
/// its snapshot of the empty directory records the deletion of every
/// file. This is the clone flow.
#[tokio::test]
async fn mirror_keeps_head_unborn_when_creating_its_branch() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.commit_file(&a, "file.txt", "content");
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@-"]);
    fx.jj(&a, &["new", "-m", "export"]);
    let b = fx.init_colocated_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));

    sync_missing(&rb, &ra).await;
    assert_eq!(
        git_rev(&b, "refs/heads/main"),
        git_rev(&a, "refs/heads/main")
    );
    assert!(
        !git_ok(&b.join(".git"), &["rev-parse", "--verify", "-q", "HEAD"]),
        "HEAD must stay unborn"
    );

    // jj merges the divergent heads: nothing to import, nothing to snapshot.
    fx.jj(&b, &["status"]);
    let stray = fx.jj_output(&b, &["log", "-r", "all() ~ ::main ~ empty()", "--no-graph"]);
    assert_eq!(
        stray, "",
        "the merge must not commit the empty working copy"
    );
}

/// A peer that omits git objects its views reference must fail the fetch
/// before anything is staged: published, such a head could never be
/// loaded or indexed.
#[tokio::test]
async fn rejects_fetch_when_referenced_git_objects_are_missing() {
    let fx = Fixture::new();
    let dir = fx.init_repo("a");
    let repo = open(&dir);
    let local_head = repo.op_heads().await.unwrap().remove(0);

    let (client, remote) = tokio::io::duplex(1 << 20);
    let (mut client_rx, mut client_tx) = tokio::io::split(client);
    let (mut server_rx, mut server_tx) = tokio::io::split(remote);

    let parent = local_head.clone();
    let server = tokio::spawn(async move {
        use prost::Message as _;

        let mut compressor = PhaseCompressor::new().unwrap();
        let _request: FetchRequest = read_message(&mut server_rx, MAX_FRAME_SIZE).await.unwrap();
        // A view whose head names a commit the git phase never delivers.
        let view = crate::repo::codec::proto::View {
            head_ids: vec![vec![0xAB; 20]],
            ..Default::default()
        }
        .encode_to_vec();
        let op = crate::repo::codec::proto::Operation {
            view_id: vec![9; 64],
            parents: vec![parent.as_bytes().to_vec()],
            metadata: Some(crate::repo::codec::proto::OperationMetadata {
                description: "crafted".to_owned(),
                hostname: "evil".to_owned(),
                username: "evil".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec();
        let frames = [
            OpFrame::Begin { ops: 1, views: 1 },
            OpFrame::View {
                id: vec![9; 64],
                view: compressor.compress(&view).unwrap(),
            },
            OpFrame::Op {
                id: vec![1; 64],
                op: compressor.compress(&op).unwrap(),
            },
            OpFrame::Done,
        ];
        for frame in frames {
            write_message(&mut server_tx, &frame, MAX_FRAME_SIZE)
                .await
                .unwrap();
        }
        // Answer the git request without sending the object it asks for.
        let _git: GitRequest = read_message(&mut server_rx, MAX_GIT_FRAME_SIZE)
            .await
            .unwrap();
        write_message(&mut server_tx, &GitFrame::Done, MAX_GIT_FRAME_SIZE)
            .await
            .unwrap();
    });

    let err = fetch_from(
        &repo,
        &[OperationId::new(vec![1; 64])],
        Mode::Plain(GitTransferFormat::Loose),
        &mut client_tx,
        &mut client_rx,
        ProgressSink::default(),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("did not send"), "{err:#}");
    server.await.unwrap();

    // Nothing was staged or published: the crafted op was never stored
    // and the local head is untouched.
    let want = OperationId::new(vec![1; 64]);
    assert!(!repo.has_operation(&want).await.unwrap());
    assert_eq!(repo.op_heads().await.unwrap(), vec![local_head]);
}

/// Branches the user created directly in the colocated `.git` (unknown
/// to any jj view) must survive the ref mirror, and upstream bookmark
/// deletions must still propagate.
#[tokio::test]
async fn mirror_preserves_user_branches_and_propagates_deletions() {
    let fx = Fixture::new();
    let dir_a = fx.path().join("a");
    fx.jj(fx.path(), &["git", "init", "--colocate", "a"]);
    fx.jj(&dir_a, &["describe", "-m", "base"]);
    fx.jj(&dir_a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&dir_a, &["new", "-m", "export"]);
    fork(&dir_a, &fx.path().join("b"));
    let dir_b = fx.path().join("b");

    // A user-made branch in b's .git, invisible to every view.
    let user_commit = git_rev(&dir_b, "HEAD");
    let branch = Fixture::git_env(&mut Command::new("git"))
        .current_dir(&dir_b)
        .args(["branch", "user-branch", &user_commit])
        .status()
        .unwrap();
    assert!(branch.success());

    // Upstream: delete the bookmark and export the deletion.
    fx.jj(&dir_a, &["bookmark", "delete", "main"]);
    fx.jj(&dir_a, &["new", "-m", "export deletion"]);

    let (ra, rb) = (open(&dir_a), open(&dir_b));
    let wants = ra.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;

    // The user's branch survived; the deleted bookmark propagated.
    assert_eq!(git_rev(&dir_b, "refs/heads/user-branch"), user_commit);
    let gone = Fixture::git_env(&mut Command::new("git"))
        .current_dir(&dir_b)
        .args(["rev-parse", "--verify", "refs/heads/main"])
        .output()
        .unwrap();
    assert!(!gone.status.success(), "deleted bookmark must propagate");
}

/// The clone flow: a freshly initialized non-colocated repo with a
/// renamed workspace pulls the server's object store; jj then
/// merges the fresh workspace into the replicated history on the next
/// command.
#[tokio::test]
async fn clone_pull_into_fresh_repo() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    // Real file content so the pack carries blobs and trees.
    fs::write(a.join("file.txt"), "mesh content\n").unwrap();
    fx.jj(&a, &["commit", "-m", "add file"]);
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@-"]);
    fx.jj(&a, &["new", "-m", "second"]);

    let b = fx.init_pull_target("b", "machine-b");

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();
    let init_heads = rb.op_heads().await.unwrap();
    let outcome = try_sync(&rb, &ra, &wants, GitTransferFormat::Store)
        .await
        .unwrap();
    assert!(outcome.git_objects > 0);

    // The wanted head was published next to the fresh repo's init head.
    let mut expected: Vec<OperationId> = wants.clone();
    expected.extend(init_heads);
    expected.sort_unstable();
    let mut heads = rb.op_heads().await.unwrap();
    heads.sort_unstable();
    assert_eq!(heads, expected);

    // The commit index was built for the published head: the fetch, not
    // the user's next jj command, paid for indexing the pulled history.
    let op_link = b.join(".jj/repo/index/op_links").join(wants[0].hex());
    assert!(op_link.is_file(), "missing index op link {op_link:?}");

    // The objects landed as one pack, not loose, and the `.keep` file
    // protecting it was removed once the apply published.
    let pack_dir = rb
        .git_backend()
        .git_repo()
        .objects
        .store_ref()
        .path()
        .join("pack");
    let names: Vec<std::path::PathBuf> = fs::read_dir(&pack_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    let has_ext = |ext: &str| {
        names
            .iter()
            .any(|name| name.extension().is_some_and(|e| e == ext))
    };
    assert!(
        has_ext("pack") && has_ext("idx"),
        "expected a pack and its index, got {names:?}",
    );
    assert!(
        !has_ext("keep"),
        "keep file must be removed after apply: {names:?}",
    );

    // Divergent by construction: init ops are not mesh ancestors.
    assert_eq!(rb.op_heads().await.unwrap().len(), 2);

    // The next jj command merges: both workspaces coexist, and the
    // mesh history is visible from the fresh machine.
    fx.jj(&b, &["status"]);
    let list = fx.jj_output(&b, &["workspace", "list"]);
    assert!(
        list.lines().any(|line| line.starts_with("machine-b")),
        "{list}"
    );
    assert!(list.contains("default:"), "{list}");
    assert_eq!(rb.op_heads().await.unwrap().len(), 1, "merged");
}

/// Rewriting synced ancestors of another machine's working copy
/// (describe, squash, sign) must arrive as a clean rebase of the tip,
/// not as divergent changes, with no op churn once both sides settle.
#[tokio::test]
async fn ancestor_rewrite_syncs_without_divergence() {
    let fx = Fixture::new();
    // The adding machine keeps jj's default (colocated) layout.
    let a = fx.init_repo("a");
    let b = fx.init_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    sync_missing(&rb, &ra).await;
    // Merge the clone divergence on b and settle both sides.
    fx.jj(&b, &["status"]);
    sync_missing(&ra, &rb).await;
    fx.jj(&a, &["status"]);

    // A stack on a, with a's working copy on its tip.
    fs::write(a.join("f.txt"), "one\n").unwrap();
    fx.jj(&a, &["commit", "-m", "change-A"]);
    fs::write(a.join("f.txt"), "two\n").unwrap();
    fx.jj(&a, &["commit", "-m", "change-B"]);
    fx.jj(&a, &["describe", "-m", "change-C"]);
    sync_missing(&rb, &ra).await;

    // b rewrites the middle of the stack; jj rebases the tip.
    fx.jj(
        &b,
        &[
            "describe",
            "-r",
            "subject(\"change-B\")",
            "-m",
            "change-B-upd",
        ],
    );
    sync_missing(&ra, &rb).await;

    // a sees a fast-forward with the tip rebased onto the update: one
    // op head, no divergent changes, no stray branch.
    assert_eq!(ra.op_heads().await.unwrap().len(), 1);
    let log = fx.jj_output(&a, &["log", "-r", "all()"]);
    assert!(log.contains("change-B-upd"), "{log}");
    assert!(!log.contains("divergent"), "{log}");
    assert_eq!(log.matches("change-C").count(), 1, "{log}");

    // And the mesh settles: once b has the op a's jj command may record
    // (a's moved git HEAD), no ops ping-pong between the machines.
    sync_missing(&rb, &ra).await;
    fx.jj(&b, &["log"]);
    assert!(!sync_missing(&ra, &rb).await, "unexpected op churn on b");
    fx.jj(&a, &["log"]);
    assert!(!sync_missing(&rb, &ra).await, "unexpected op churn on a");
}

/// A clone with a progress sink must report the phases in order with
/// exact totals: the op and git object counts the server announced, both
/// fully reached across the store's packs.
#[tokio::test]
async fn progress_reports_phases_and_exact_totals() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fs::write(a.join("file.txt"), "mesh content\n").unwrap();
    fx.jj(&a, &["commit", "-m", "add file"]);
    git(open(&a).git().path(), &["gc", "--quiet"]);
    fx.commit_file(&a, "loose.txt", "after gc");
    let b = fx.init_pull_target("b", "machine-b");

    let (ra, rb) = (open(&a), open(&b));
    let wants = ra.op_heads().await.unwrap();

    let (client, remote) = tokio::io::duplex(1 << 20);
    let (mut client_rx, mut client_tx) = tokio::io::split(client);
    let (mut server_rx, mut server_tx) = tokio::io::split(remote);
    let serve_task = tokio::spawn(async move {
        let request: FetchRequest = read_message(&mut server_rx, MAX_FRAME_SIZE).await.unwrap();
        serve(&ra, request, &mut server_tx, &mut server_rx)
            .await
            .unwrap();
    });

    let samples = std::sync::Mutex::new(Vec::<TransferProgress>::new());
    let sink = |progress: TransferProgress| samples.lock().unwrap().push(progress);
    let outcome = fetch_from(
        &rb,
        &wants,
        Mode::Plain(GitTransferFormat::Store),
        &mut client_tx,
        &mut client_rx,
        ProgressSink::new(&sink),
    )
    .await
    .unwrap();
    serve_task.await.unwrap();
    let samples = samples.into_inner().unwrap();

    // The phases arrive strictly in order; the pulled head is new to the
    // fresh repo, so the index phase must run before publication.
    let mut phases: Vec<TransferPhase> = samples.iter().map(|p| p.phase).collect();
    phases.dedup();
    assert_eq!(
        phases,
        [
            TransferPhase::Ops,
            TransferPhase::Git,
            TransferPhase::Resolve,
            TransferPhase::Apply,
            TransferPhase::Index,
        ],
    );

    // Counters are monotonic within each phase.
    for pair in samples.windows(2) {
        if pair[0].phase == pair[1].phase {
            assert!(pair[1].current >= pair[0].current, "{pair:?}");
            assert!(pair[1].bytes >= pair[0].bytes, "{pair:?}");
        }
    }

    // Op phase: the announced total is exact and reached, and covers
    // at least the ops the fetch stored.
    let last_ops = samples
        .iter()
        .rfind(|p| p.phase == TransferPhase::Ops)
        .unwrap();
    assert_eq!(last_ops.total, Some(last_ops.current));
    assert!(last_ops.current >= outcome.ops as u64);
    assert!(last_ops.bytes > 0);

    // Git phase: the total comes with the phase's Begin.
    let git: Vec<&TransferProgress> = samples
        .iter()
        .filter(|p| p.phase == TransferPhase::Git)
        .collect();
    let announced = git.iter().find(|p| p.total.is_some()).unwrap();
    assert_eq!(announced.total, Some(outcome.git_objects as u64));
    assert!(git.last().unwrap().bytes > 0);

    // Resolve phase: the resolved count reaches the total.
    let resolved = samples
        .iter()
        .rfind(|p| p.phase == TransferPhase::Resolve)
        .unwrap();
    assert_eq!(resolved.current, outcome.git_objects as u64);
}

/// Repos containing gitlink (submodule) tree entries must sync: the
/// linked commit lives in another repository and is not sent.
#[tokio::test]
async fn syncs_trees_with_gitlink_entries() {
    let fx = Fixture::new();
    let dir_a = fx.path().join("a");
    fx.jj(fx.path(), &["git", "init", "--colocate", "a"]);
    fx.jj(&dir_a, &["describe", "-m", "base"]);
    fork(&dir_a, &fx.path().join("b"));
    let dir_b = fx.path().join("b");

    // Craft a commit whose tree has a gitlink to a commit that does
    // not exist here, as a submodule checkout would.
    let script = "tree=$(printf '160000 commit 1111111111111111111111111111111111111111\\tsub\\n' \
                  | git mktree --missing) && git branch gitlink $(git commit-tree $tree -m gitlink)";
    let crafted = Fixture::git_env(&mut Command::new("sh"))
        .current_dir(&dir_a)
        .args(["-ec", script])
        .status()
        .unwrap();
    assert!(crafted.success());
    // Import the crafted branch into jj's view.
    fx.jj(&dir_a, &["git", "import"]);

    let (ra, rb) = (open(&dir_a), open(&dir_b));
    let wants = ra.op_heads().await.unwrap();
    sync_once(&rb, &ra, &wants).await;
    // The wanted heads were published: they superseded b's old head.
    assert_eq!(rb.op_heads().await.unwrap(), wants);

    // The gitlink commit's own objects arrived; the submodule target
    // was correctly skipped.
    let gitlink_commit = git_rev(&dir_a, "refs/heads/gitlink");
    let present = Fixture::git_env(&mut Command::new("git"))
        .current_dir(&dir_b)
        .args(["cat-file", "-e", &gitlink_commit])
        .status()
        .unwrap();
    assert!(present.success());
}

/// A colocated pull target with `main` and `feat` bookmarks pulled from
/// `a`, settled on both sides (the first pull is divergent by
/// construction, and a jj command on each side merges it).
async fn settled_colocated_pair(fx: &Fixture) -> (PathBuf, PathBuf, Arc<OpenRepo>, Arc<OpenRepo>) {
    let a = fx.init_repo("a");
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&a, &["bookmark", "create", "feat", "-r", "@"]);
    fx.jj(&a, &["new", "-m", "export"]);
    let b = fx.init_colocated_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    assert!(ra.is_colocated());
    assert!(rb.is_colocated());
    sync_missing(&rb, &ra).await;
    fx.jj(&b, &["status"]);
    sync_missing(&ra, &rb).await;
    fx.jj(&a, &["status"]);
    (a, b, ra, rb)
}

/// Moves `bookmark` in `dir` forward to a new commit and exports it to
/// git, returning the git id.
fn move_bookmark(fx: &Fixture, dir: &Path, bookmark: &str, file: &str) -> String {
    fx.jj(dir, &["new", bookmark]);
    fx.commit_file(dir, file, &format!("{bookmark} moved"));
    fx.jj(dir, &["bookmark", "set", bookmark, "-r", "@-"]);
    fx.jj(dir, &["new", "-m", "export"]);
    git_rev(dir, &format!("refs/heads/{bookmark}"))
}

/// A colocated clone's first pull is divergent by construction (its init
/// ops share only the root with the mesh history), so the mirror must
/// still land the mesh's git refs in its `.git`: otherwise jj's next
/// import reads the missing refs as deletions and wipes the bookmarks
/// mesh-wide.
#[tokio::test]
async fn colocated_pull_target_keeps_mesh_bookmarks() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&a, &["new", "-m", "export"]);
    let b = fx.init_colocated_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));

    sync_missing(&rb, &ra).await;
    assert_eq!(
        git_rev(&b, "refs/heads/main"),
        git_rev(&a, "refs/heads/main")
    );

    // jj merges the divergent heads and imports git: nothing to import.
    fx.jj(&b, &["status"]);
    let bookmarks = fx.jj_output(&b, &["bookmark", "list"]);
    assert!(bookmarks.contains("main"), "{bookmarks}");
    sync_missing(&ra, &rb).await;
    fx.jj(&a, &["status"]);
    let bookmarks = fx.jj_output(&a, &["bookmark", "list"]);
    assert!(bookmarks.contains("main"), "{bookmarks}");
}

/// Two colocated instances changing refs concurrently: the sync is
/// divergent, and the mirror must still apply the refs only the peer
/// changed, while leaving the ones changed locally to jj's merge.
#[tokio::test]
async fn divergent_sync_mirrors_refs_the_peer_changed() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;

    // a moves main and b moves feat, concurrently.
    let a_main = move_bookmark(&fx, &a, "main", "a.txt");
    let b_feat = move_bookmark(&fx, &b, "feat", "b.txt");

    sync_missing(&rb, &ra).await;
    assert_eq!(rb.op_heads().await.unwrap().len(), 2);
    // The peer's move landed in b's .git; b's own move stayed.
    assert_eq!(git_rev(&b, "refs/heads/main"), a_main);
    assert_eq!(git_rev(&b, "refs/heads/feat"), b_feat);

    // jj merges and imports: both moves hold, nothing reverts.
    fx.jj(&b, &["status"]);
    assert_eq!(git_rev(&b, "refs/heads/main"), a_main);
    assert_eq!(git_rev(&b, "refs/heads/feat"), b_feat);
    sync_missing(&ra, &rb).await;
    fx.jj(&a, &["status"]);
    assert_eq!(git_rev(&a, "refs/heads/main"), a_main);
    assert_eq!(git_rev(&a, "refs/heads/feat"), b_feat);
    assert_eq!(ra.op_heads().await.unwrap().len(), 1);
}

/// A receiver left with two op heads by a divergent sync (the daemon
/// runs no jj command while divergent) must still mirror the next peer
/// change: with the mirror skipped, jj's merge would revert it.
#[tokio::test]
async fn already_divergent_receiver_still_mirrors() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;

    move_bookmark(&fx, &a, "main", "a1.txt");
    fx.jj(&b, &["new", "-m", "concurrent on b"]);
    sync_missing(&rb, &ra).await;
    assert_eq!(rb.op_heads().await.unwrap().len(), 2);

    // a moves main again while b is still divergent.
    let a_main = move_bookmark(&fx, &a, "main", "a2.txt");
    sync_missing(&rb, &ra).await;
    assert_eq!(git_rev(&b, "refs/heads/main"), a_main);

    fx.jj(&b, &["status"]);
    assert_eq!(git_rev(&b, "refs/heads/main"), a_main);
    sync_missing(&ra, &rb).await;
    fx.jj(&a, &["status"]);
    assert_eq!(git_rev(&a, "refs/heads/main"), a_main);
}

/// Both sides moving a ref along one line (b's target descends from a's,
/// with the commits reaching b through git rather than the mesh) is no
/// conflict for jj, which picks the descendant. The mirror must land it in
/// a's `.git` too, or a's next import reverts b's move.
#[tokio::test]
async fn divergent_moves_along_one_line_mirror_the_descendant() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;

    let a_main = move_bookmark(&fx, &a, "main", "a.txt");
    let fetch = Fixture::git_env(&mut Command::new("git"))
        .current_dir(&b)
        .arg("fetch")
        .arg(a.join(".git"))
        .arg("main:refs/heads/tmp")
        .status()
        .unwrap();
    assert!(fetch.success());
    fx.jj(&b, &["status"]);
    fx.jj(&b, &["new", "tmp"]);
    fx.commit_file(&b, "b.txt", "main moved again");
    fx.jj(&b, &["bookmark", "set", "main", "-r", "@-"]);
    fx.jj(&b, &["bookmark", "delete", "tmp"]);
    fx.jj(&b, &["new", "-m", "export"]);
    let b_main = git_rev(&b, "refs/heads/main");
    assert_ne!(a_main, b_main);

    sync_missing(&ra, &rb).await;
    assert_eq!(ra.op_heads().await.unwrap().len(), 2);
    assert_eq!(git_rev(&a, "refs/heads/main"), b_main);
    // jj reconciles the divergence and finds nothing to import.
    fx.jj(&a, &["status"]);
    assert_eq!(git_rev(&a, "refs/heads/main"), b_main);
    let main = fx.jj_output(&a, &["log", "-r", "main", "--no-graph", "-T", "commit_id"]);
    assert_eq!(main, b_main);
}

/// Both sides moving a ref to unrelated commits conflict, and each `.git`
/// holds its own side: the mirror must write the same side on both, or
/// their imports resolve to different sides and merge back to the base.
#[tokio::test]
async fn concurrent_moves_of_one_ref_resolve_alike() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;
    let a_main = move_bookmark(&fx, &a, "main", "a.txt");
    let b_main = move_bookmark(&fx, &b, "main", "b.txt");
    let lowest = a_main.clone().min(b_main.clone());

    sync_missing(&rb, &ra).await;
    sync_missing(&ra, &rb).await;
    assert_eq!(git_rev(&a, "refs/heads/main"), lowest);
    assert_eq!(git_rev(&b, "refs/heads/main"), lowest);

    // Both import before seeing the other's import.
    fx.jj(&a, &["status"]);
    fx.jj(&b, &["status"]);
    sync_missing(&rb, &ra).await;
    sync_missing(&ra, &rb).await;
    for dir in [&a, &b] {
        // The losing side's working copy was rebased away.
        fx.jj(dir, &["workspace", "update-stale"]);
        let main = fx.jj_output(dir, &["log", "-r", "main", "--no-graph", "-T", "commit_id"]);
        assert_eq!(main, lowest);
        assert_eq!(git_rev(dir, "refs/heads/main"), lowest);
    }
}

/// A receiver still divergent over a conflicted ref holds one of its
/// sides in git: a peer's resolution must replace it, or the receiver's
/// next import reverts the resolution.
#[tokio::test]
async fn conflicted_ref_follows_the_peer_resolution() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;
    move_bookmark(&fx, &a, "main", "a.txt");
    move_bookmark(&fx, &b, "main", "b.txt");
    sync_missing(&rb, &ra).await;
    sync_missing(&ra, &rb).await;
    assert_eq!(rb.op_heads().await.unwrap().len(), 2);

    fx.jj(&a, &["status"]);
    let resolved = move_bookmark(&fx, &a, "main", "resolved.txt");
    sync_missing(&rb, &ra).await;
    assert_eq!(git_rev(&b, "refs/heads/main"), resolved);

    let imports = || {
        fx.jj_output(&b, &["op", "log", "--ignore-working-copy"])
            .matches("import git refs")
            .count()
    };
    let before = imports();
    // b's working copy is stale when its side lost the conflict.
    fx.jj(&b, &["workspace", "update-stale"]);
    assert_eq!(imports(), before);
    assert_eq!(git_rev(&b, "refs/heads/main"), resolved);
}

/// A ref jj wrote but has not recorded yet (a running `jj git fetch`)
/// survives a sync into a store only jj writes.
#[tokio::test]
async fn sync_keeps_refs_jj_has_not_recorded_yet() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    let b = fx.init_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    sync_missing(&rb, &ra).await;
    fx.jj(&b, &["status"]);

    let store = store_git_dir(&b);
    let tree = git_output(&store, &["hash-object", "-t", "tree", "-w", "/dev/null"]);
    let fetched = git_output(&store, &["commit-tree", &tree, "-m", "fetched"]);
    git(
        &store,
        &["update-ref", "refs/remotes/origin/main", &fetched],
    );
    fx.commit_file(&a, "a.txt", "unrelated");
    sync_missing(&rb, &ra).await;
    assert_eq!(git_rev_at(&store, "refs/remotes/origin/main"), fetched);
}

/// A non-colocated pull target must mirror refs into its backing git
/// repo too: jj only imports git when the user enables colocation, and
/// then reads every ref the replicated view lists but git lacks as a
/// deletion, abandoning the commits only those refs reached.
#[tokio::test]
async fn non_colocated_pull_target_survives_colocation_enable() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&a, &["new", "-m", "export"]);
    let b = fx.init_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    assert!(!rb.is_colocated());

    sync_missing(&rb, &ra).await;
    let expected = git_rev(&a, "refs/heads/main");
    assert_eq!(git_rev_at(&store_git_dir(&b), "refs/heads/main"), expected);

    fx.jj(&b, &["status"]);
    fx.jj(&b, &["git", "colocation", "enable"]);
    let bookmarks = fx.jj_output(&b, &["bookmark", "list"]);
    assert!(bookmarks.contains("main"), "{bookmarks}");
    assert_eq!(git_rev(&b, "refs/heads/main"), expected);
}

/// Healing brings a stale non-colocated store in line with the merged
/// view: missing refs come back and leftover ones go.
#[tokio::test]
async fn heal_repairs_stale_refs_of_non_colocated_store() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&a, &["new", "-m", "export"]);
    let b = fx.init_pull_target("b", "machine-b");
    let (ra, rb) = (open(&a), open(&b));
    sync_missing(&rb, &ra).await;
    fx.jj(&b, &["status"]);

    let store = store_git_dir(&b);
    let expected = git_rev_at(&store, "refs/heads/main");
    git(&store, &["update-ref", "-d", "refs/heads/main"]);
    git(&store, &["update-ref", "refs/heads/stale", &expected]);

    let heal = rb.clone();
    crate::spawn_blocking(move || mirror::heal(&heal))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(git_rev_at(&store, "refs/heads/main"), expected);
    assert!(!git_ok(
        &store,
        &["rev-parse", "--verify", "refs/heads/stale"]
    ));

    // jj sees nothing to import.
    fx.jj(&b, &["git", "colocation", "enable"]);
    let bookmarks = fx.jj_output(&b, &["bookmark", "list"]);
    assert!(bookmarks.contains("main"), "{bookmarks}");
    assert!(!bookmarks.contains("stale"), "{bookmarks}");
}

/// Healing never touches a colocated `.git`: a ref missing there may be
/// a deletion the user made in git that jj has not imported yet.
#[tokio::test]
async fn heal_leaves_colocated_git_alone() {
    let fx = Fixture::new();
    let (_a, b, _ra, rb) = settled_colocated_pair(&fx).await;
    let git_dir = b.join(".git");
    git(&git_dir, &["update-ref", "-d", "refs/heads/feat"]);

    let heal = rb.clone();
    crate::spawn_blocking(move || mirror::heal(&heal))
        .await
        .unwrap()
        .unwrap();
    assert!(!git_ok(
        &git_dir,
        &["rev-parse", "--verify", "refs/heads/feat"]
    ));
}

/// jj records a tag by the commit it peels to, while git stores the tag
/// object of an annotated tag: the mirror must swap against the stored
/// form, or a moved or deleted annotated tag never follows the mesh.
#[tokio::test]
async fn mirror_deletes_annotated_tags() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;
    let commit = git_rev(&a, "refs/heads/main");
    git(&a.join(".git"), &["tag", "-a", "v1", "-m", "v1", &commit]);
    fx.jj(&a, &["status"]);
    sync_missing(&rb, &ra).await;
    assert_eq!(git_rev(&b, "refs/tags/v1^{commit}"), commit);

    // b stores the same tag annotated, as a git clone would.
    let b_git = b.join(".git");
    git(&b_git, &["tag", "-d", "v1"]);
    git(&b_git, &["tag", "-a", "v1", "-m", "v1", &commit]);
    fx.jj(&b, &["status"]);
    sync_missing(&ra, &rb).await;
    fx.jj(&a, &["status"]);

    git(&a.join(".git"), &["tag", "-d", "v1"]);
    fx.jj(&a, &["status"]);
    sync_missing(&rb, &ra).await;
    assert!(!git_ok(&b_git, &["rev-parse", "--verify", "refs/tags/v1"]));
}

/// Syncs, asserting the fetcher ends complete and received exactly the
/// objects it lacked.
async fn sync_exact(
    fetcher: &Arc<OpenRepo>,
    server: &Arc<OpenRepo>,
    wants: &[OperationId],
    format: GitTransferFormat,
) -> FetchOutcome {
    let git_dir = fetcher.git().path().to_owned();
    let before = object_ids(&git_dir, None);
    let outcome = try_sync(fetcher, server, wants, format).await.unwrap();
    assert_complete(fetcher);
    let gained = object_ids(&git_dir, None).difference(&before).count();
    assert_eq!(outcome.git_objects, gained, "sent objects the fetcher had");
    outcome
}

/// Asserts every commit in the repo's git store has its whole closure
/// stored, whether a ref reaches it or not.
fn assert_complete(repo: &OpenRepo) {
    let git_dir = repo.git().path().to_owned();
    let commits: Vec<String> = object_ids(&git_dir, Some("commit")).into_iter().collect();
    let mut args = vec!["rev-list", "--objects", "--missing=print"];
    args.extend(commits.iter().map(String::as_str));
    let missing: Vec<String> = git_output(&git_dir, &args)
        .lines()
        .filter(|line| line.starts_with('?'))
        .map(str::to_owned)
        .collect();
    assert!(missing.is_empty(), "missing objects: {missing:?}");
}

/// The number of files with extension `ext` in a git store's pack
/// directory.
fn pack_files(git_dir: &Path, ext: &str) -> usize {
    let ext = Some(std::ffi::OsStr::new(ext));
    let entries = fs::read_dir(git_dir.join("objects/pack")).unwrap();
    entries
        .filter(|entry| entry.as_ref().unwrap().path().extension() == ext)
        .count()
}

/// The ids of every object in a git store, of `kind` when given.
fn object_ids(git_dir: &Path, kind: Option<&str>) -> HashSet<String> {
    git_output(
        git_dir,
        &[
            "cat-file",
            "--batch-all-objects",
            "--batch-check=%(objectname) %(objecttype)",
        ],
    )
    .lines()
    .filter_map(|line| line.split_once(' '))
    .filter(|(_, object_kind)| kind.is_none_or(|kind| *object_kind == kind))
    .map(|(id, _)| id.to_owned())
    .collect()
}

/// The commit ids of the repo's current view heads.
async fn view_heads(repo: &OpenRepo) -> Vec<Vec<u8>> {
    let op = repo
        .read_operation(&repo.op_heads().await.unwrap()[0])
        .await
        .unwrap();
    let view = repo.read_view(&op.view_id).await.unwrap();
    view.head_ids
        .iter()
        .map(|id| id.as_bytes().to_vec())
        .collect()
}

/// The objects the server emits for `wants` minus `haves`, in order.
fn closure(
    repo: &OpenRepo,
    wants: &[Vec<u8>],
    haves: &[Vec<u8>],
) -> Vec<(gix::ObjectId, WireObjectKind)> {
    let ids =
        |ids: &[Vec<u8>]| -> Vec<CommitId> { ids.iter().cloned().map(CommitId::new).collect() };
    serve::walk_git_closure(repo, &ids(haves), &ids(wants)).unwrap()
}

/// A mesh repo `a`, and `b`, a separate jj clone of its git repo.
///
/// `a` has a bookmarked commit; `b` has its own op log and workspace name.
fn import_pair(fx: &Fixture) -> (PathBuf, PathBuf, Arc<OpenRepo>, Arc<OpenRepo>) {
    let a = fx.init_repo("a");
    fx.jj(&a, &["bookmark", "create", "main", "-r", "@"]);
    fx.jj(&a, &["new", "-m", "export"]);
    fx.jj(fx.path(), &["git", "clone", "--colocate", "a", "b"]);
    let b = fx.path().join("b");
    fx.jj(&b, &["workspace", "rename", "machine-b"]);
    let (ra, rb) = (open(&a), open(&b));
    (a, b, ra, rb)
}

/// Asserts `result` refused an import mentioning `message`.
///
/// The op heads of `repo` must be as they were.
async fn assert_refused(
    result: anyhow::Result<FetchOutcome>,
    message: &str,
    repo: &OpenRepo,
    heads: &[OperationId],
) {
    let err = result.expect_err("the import must be refused");
    assert!(err.downcast_ref::<import::Refused>().is_some(), "{err:#}");
    assert!(format!("{err:#}").contains(message), "{err:#}");
    assert_eq!(repo.op_heads().await.unwrap(), heads);
}

/// Histories sharing no commit but the root are refused.
#[tokio::test]
async fn import_refuses_unrelated_histories() {
    let fx = Fixture::new();
    let a = fx.init_repo("a");
    let b = fx.init_repo("b");
    fx.jj(&b, &["workspace", "rename", "machine-b"]);
    let (ra, rb) = (open(&a), open(&b));

    let heads = rb.op_heads().await.unwrap();
    let result = try_import(&rb, &ra).await;
    assert_refused(result, "share no commit", &rb, &heads).await;
}

/// A workspace both sides created on their own is refused.
///
/// jj's merge would hand the local working copy over to the mesh's one.
#[tokio::test]
async fn import_refuses_a_workspace_created_on_both_sides() {
    let fx = Fixture::new();
    let (_, b, ra, rb) = import_pair(&fx);
    fx.jj(&b, &["workspace", "rename", "default"]);

    let heads = rb.op_heads().await.unwrap();
    let result = try_import(&rb, &ra).await;
    assert_refused(result, "default", &rb, &heads).await;
}

/// A bookmark on different commits on each side is refused until they agree.
///
/// The refusal leaves git untouched.
#[tokio::test]
async fn import_refuses_conflicting_refs_until_they_agree() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = import_pair(&fx);
    let a_main = move_bookmark(&fx, &a, "main", "a.txt");
    let b_main = move_bookmark(&fx, &b, "main", "b.txt");

    let heads = rb.op_heads().await.unwrap();
    let result = try_import(&rb, &ra).await;
    assert_refused(result, "refs/heads/main", &rb, &heads).await;
    assert_eq!(git_rev(&b, "refs/heads/main"), b_main);

    fx.jj(&b, &["bookmark", "delete", "main"]);
    fx.jj(&b, &["status"]);
    try_import(&rb, &ra).await.unwrap();
    fx.jj(&b, &["status"]);
    assert_eq!(git_rev(&b, "refs/heads/main"), a_main);
}

/// A forgotten clone imports back, unless the mesh forgot its workspace.
///
/// Its workspace shares the mesh's history.
#[tokio::test]
async fn import_takes_back_a_forgotten_clone_unless_its_workspace_is_gone() {
    let fx = Fixture::new();
    let (a, b, ra, _) = settled_colocated_pair(&fx).await;
    fx.commit_file(&a, "a.txt", "work on a");
    fx.commit_file(&b, "b.txt", "work on b");
    let [kept, gone] = ["kept", "gone"].map(|name| {
        let dir = fx.path().join(name);
        fork(&b, &dir);
        (open(&dir), dir)
    });

    try_import(&kept.0, &ra).await.unwrap();
    fx.jj(&kept.1, &["status"]);
    let log = fx.jj_output(&kept.1, &["log", "-r", "all()", "-T", "description"]);
    assert!(
        log.contains("work on a") && log.contains("work on b"),
        "{log}"
    );

    fx.jj(&a, &["workspace", "forget", "machine-b"]);
    let heads = gone.0.op_heads().await.unwrap();
    let result = try_import(&gone.0, &ra).await;
    assert_refused(result, "machine-b", &gone.0, &heads).await;
}

/// A copy that forgot a workspace the mesh still uses is refused.
///
/// Publishing the forget would drop that machine's working copy, and its
/// colocated git HEAD would bring back the commits it was on.
#[tokio::test]
async fn import_refuses_a_forget_of_a_mesh_workspace() {
    let fx = Fixture::new();
    let (a, b, ra, _) = settled_colocated_pair(&fx).await;
    let c = fx.path().join("c");
    fork(&b, &c);
    fx.jj(&c, &["workspace", "forget", "default"]);
    fx.commit_file(&a, "a.txt", "work on a");

    let rc = open(&c);
    let heads = rc.op_heads().await.unwrap();
    let result = try_import(&rc, &ra).await;
    assert_refused(result, "default", &rc, &heads).await;
}

/// A ref the mesh already holds conflicted does not refuse an import.
#[tokio::test]
async fn import_accepts_a_conflict_the_mesh_already_holds() {
    let fx = Fixture::new();
    let (a, b, ra, rb) = settled_colocated_pair(&fx).await;
    move_bookmark(&fx, &a, "main", "a.txt");
    move_bookmark(&fx, &b, "main", "b.txt");
    sync_missing(&ra, &rb).await;

    fx.jj(fx.path(), &["git", "clone", "--colocate", "a", "c"]);
    let c = fx.path().join("c");
    fx.jj(&c, &["workspace", "rename", "machine-c"]);
    try_import(&open(&c), &ra).await.unwrap();
}
