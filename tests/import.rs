//! Tests importing an existing repo into a mesh repo, both machines online.

mod harness;

use std::{
    path::{Path, PathBuf},
    process::Command,
};

use harness::{TestMesh, add_and_clone, descriptions, op_heads, wait_converged};
use jj_mesh::{daemon::control::Request, testing::Fixture};

fn git(dir: &Path, args: &[&str]) {
    let out = Fixture::git_env(Command::new("git").current_dir(dir).args(args))
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {out:?}");
}

/// A bare git upstream with one plain git commit on main.
fn upstream(mesh: &TestMesh) {
    let seed = mesh.jj.path().join("seed");
    std::fs::create_dir(&seed).unwrap();
    git(&seed, &["init", "-b", "main"]);
    std::fs::write(seed.join("file"), "upstream").unwrap();
    git(&seed, &["add", "."]);
    git(&seed, &["commit", "-m", "upstream"]);
    git(mesh.jj.path(), &["clone", "--bare", "seed", "up.git"]);
}

/// A colocated `jj git clone` of the upstream in `name`, as `workspace`.
fn clone_upstream(mesh: &TestMesh, name: &str, workspace: &str) -> PathBuf {
    mesh.jj.jj(
        mesh.jj.path(),
        &["git", "clone", "--colocate", "up.git", name],
    );
    let dir = mesh.jj.path().join(name);
    mesh.jj.jj(&dir, &["workspace", "rename", workspace]);
    dir
}

/// Separate clones of one upstream merge, each side's work reaching the other.
#[tokio::test]
async fn import_merges_a_separate_clone() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    upstream(&mesh);
    let dir_a = clone_upstream(&mesh, "a", "machine-a");
    mesh.jj.commit_file(&dir_a, "a.txt", "work on a");
    a.add_repo("proj", &dir_a).await;
    let dir_b = clone_upstream(&mesh, "b", "machine-b");
    mesh.jj.commit_file(&dir_b, "b.txt", "work on b");

    b.wait_available("proj").await;
    b.import_repo("proj", &dir_b).await.unwrap();
    // Any jj command merges both histories, which then flow back.
    mesh.jj.jj(&dir_b, &["status"]);
    wait_converged(&dir_a, &dir_b).await;
    for dir in [&dir_a, &dir_b] {
        let log = descriptions(&mesh, dir);
        assert!(
            log.contains("work on a") && log.contains("work on b"),
            "{log}"
        );
    }
}

/// A refused import goes through once fixed.
///
/// The refusal leaves the repo unregistered and its history as it was.
#[tokio::test]
async fn refused_import_goes_through_once_fixed() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    upstream(&mesh);
    let dir_a = clone_upstream(&mesh, "a", "machine-a");
    mesh.jj.commit_file(&dir_a, "a.txt", "work on a");
    mesh.jj
        .jj(&dir_a, &["bookmark", "create", "feat", "-r", "@-"]);
    a.add_repo("proj", &dir_a).await;
    let dir_b = clone_upstream(&mesh, "b", "machine-b");
    mesh.jj.commit_file(&dir_b, "b.txt", "work on b");
    mesh.jj
        .jj(&dir_b, &["bookmark", "create", "feat", "-r", "@-"]);

    b.wait_available("proj").await;
    let heads = op_heads(&dir_b).await;
    let err = b.import_repo("proj", &dir_b).await.unwrap_err();
    assert!(format!("{err:#}").contains("refs/heads/feat"), "{err:#}");
    assert_eq!(op_heads(&dir_b).await, heads);
    assert!(b.status().await.repos.is_empty());

    mesh.jj
        .jj(&dir_b, &["bookmark", "rename", "feat", "feat-b"]);
    b.import_repo("proj", &dir_b).await.unwrap();
    mesh.jj.jj(&dir_b, &["status"]);
    wait_converged(&dir_a, &dir_b).await;
}

/// A clone forgotten on this machine imports back.
///
/// It may be unchanged, ahead of the mesh (nothing to fetch: the import
/// only registers, publishing no stale head), or diverged.
#[tokio::test]
async fn forgotten_clone_imports_back() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;
    let forget = Request::ForgetRepo {
        name: "proj".to_owned(),
    };

    b.request(&forget).await;
    b.import_repo("proj", &dir_b).await.unwrap();
    wait_converged(&dir_a, &dir_b).await;

    b.request(&forget).await;
    mesh.jj.commit_file(&dir_b, "b1.txt", "ahead on b");
    let heads = op_heads(&dir_b).await;
    b.import_repo("proj", &dir_b).await.unwrap();
    assert_eq!(op_heads(&dir_b).await, heads);
    wait_converged(&dir_a, &dir_b).await;
    assert!(descriptions(&mesh, &dir_a).contains("ahead on b"));

    b.request(&forget).await;
    mesh.jj.commit_file(&dir_a, "a.txt", "work on a");
    mesh.jj.commit_file(&dir_b, "b2.txt", "work on b");
    b.import_repo("proj", &dir_b).await.unwrap();
    mesh.jj.jj(&dir_b, &["status"]);
    wait_converged(&dir_a, &dir_b).await;
    assert!(descriptions(&mesh, &dir_a).contains("work on b"));
    assert!(descriptions(&mesh, &dir_b).contains("work on a"));
}

/// A forgotten clone that forgot another machine's workspace is refused.
///
/// Publishing the forget would drop that machine's working copy. The clone
/// holds every mesh op, so nothing is fetched: the refusal comes from the
/// held heads.
#[tokio::test]
async fn import_refuses_a_forget_of_a_mesh_workspace() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;
    b.request(&Request::ForgetRepo {
        name: "proj".to_owned(),
    })
    .await;
    mesh.jj.jj(&dir_b, &["workspace", "forget", "default"]);

    let heads = op_heads(&dir_b).await;
    let err = b.import_repo("proj", &dir_b).await.unwrap_err();
    assert!(format!("{err:#}").contains("default"), "{err:#}");
    assert_eq!(op_heads(&dir_b).await, heads);
    assert!(b.status().await.repos.is_empty());

    mesh.jj.jj(&dir_b, &["op", "revert"]);
    b.import_repo("proj", &dir_b).await.unwrap();
    wait_converged(&dir_a, &dir_b).await;
}

/// A secondary workspace path imports its repo, registered at the main root.
#[tokio::test]
async fn import_from_a_secondary_workspace_registers_the_repo() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    upstream(&mesh);
    let dir_a = clone_upstream(&mesh, "a", "machine-a");
    a.add_repo("proj", &dir_a).await;
    let dir_b = clone_upstream(&mesh, "b", "machine-b");
    mesh.jj.jj(
        &dir_b,
        &["workspace", "add", "--name", "machine-b-2", "../b-2"],
    );

    b.wait_available("proj").await;
    b.import_repo("proj", &mesh.jj.path().join("b-2"))
        .await
        .unwrap();
    let registered = b.wait_repo("proj").await;
    assert_eq!(registered, std::fs::canonicalize(&dir_b).unwrap());
}

/// A server, holding every mesh repo in a bare repo, refuses an import.
#[tokio::test]
async fn server_refuses_an_import() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    upstream(&mesh);
    let dir_a = clone_upstream(&mesh, "a", "machine-a");
    a.add_repo("proj", &dir_a).await;
    let dir_b = clone_upstream(&mesh, "b", "machine-b");

    b.wait_available("proj").await;
    b.set_server(true).await;
    let err = b.import_repo("proj", &dir_b).await.unwrap_err();
    assert!(format!("{err:#}").contains("server"), "{err:#}");
}

/// `jj-mesh import` renames a `default` main workspace after the machine.
#[tokio::test]
async fn cli_import_names_the_workspace_after_the_machine() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    upstream(&mesh);
    let dir_a = clone_upstream(&mesh, "a", "machine-a");
    a.add_repo("proj", &dir_a).await;
    mesh.jj.jj(
        mesh.jj.path(),
        &["git", "clone", "--colocate", "up.git", "b"],
    );
    let dir_b = mesh.jj.path().join("b");

    b.wait_available("proj").await;
    mesh.cli(&b, &["import", "--yes", "proj", "b"]).await;
    wait_converged(&dir_a, &dir_b).await;
    let workspaces = mesh.jj.jj_output(&dir_a, &["workspace", "list"]);
    assert!(workspaces.contains("machine-b"), "{workspaces}");
}
