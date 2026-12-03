//! The daemon pull of `repo clone` and `repo import`, showing its progress.

use std::time::Duration;

use anyhow::{Result, bail};
use indicatif::{HumanBytes, ProgressBar, ProgressStyle};

use crate::{
    cli::ui,
    config::ConfigDir,
    daemon::control::{self, CloneProgress, Request, Response, TransferPhase},
};

/// Asks the daemon to pull and register the repo `name` with `request`.
///
/// `request` is a clone or an import, whose progress is displayed. On
/// failure the repo stays unregistered, except when the response of a
/// successful pull was lost.
pub(super) fn pull(dir: &ConfigDir, name: &str, request: &Request) -> Result<()> {
    ui::info(format_args!("Pulling repo {name} from the mesh..."));
    let bar = ProgressBar::new_spinner().with_style(spinner_style());
    bar.set_message("Contacting peers...");
    bar.enable_steady_tick(Duration::from_millis(100));
    let pulled =
        control::request_streaming_blocking(dir, request, control::CLONE_IDLE_WAIT, |progress| {
            show_progress(&bar, &progress);
        });

    bar.finish_and_clear();
    match pulled? {
        Response::Cloned { .. } => Ok(()),
        response => bail!("unexpected response from the daemon: {response:?}"),
    }
}

/// Template while a phase has no known end: a spinner and a message.
fn spinner_style() -> ProgressStyle {
    ProgressStyle::with_template("{spinner:.cyan} {msg}").expect("static template")
}

/// Template once a phase's total is known.
///
/// `prefix` names the phase and source peer, `msg` carries the unit (and
/// byte count for git objects).
fn counted_style() -> ProgressStyle {
    ProgressStyle::with_template("{spinner:.cyan} {prefix} {bar:24.cyan/blue} {pos}/{len} {msg}")
        .expect("static template")
}

/// Applies a progress frame to the bar.
///
/// Switches templates as phases and totals come and go.
fn show_progress(bar: &ProgressBar, progress: &CloneProgress) {
    let CloneProgress { peer, transfer } = progress;
    let spin = |message: String| {
        bar.set_style(spinner_style());
        bar.set_message(message);
    };
    let counted = |total: u64| {
        bar.set_style(counted_style());
        bar.set_length(total);
        bar.set_position(transfer.current);
    };

    if peer.is_empty() {
        // Seeded state before the daemon picked a source peer.
        return spin("Contacting peers...".to_owned());
    }
    match transfer.phase {
        TransferPhase::Ops => match transfer.total {
            None => spin(format!(
                "Pulling history from {peer}: {} operations",
                transfer.current,
            )),
            Some(total) => {
                counted(total);
                bar.set_prefix(format!("Pulling history from {peer}"));
                bar.set_message("operations");
            }
        },
        TransferPhase::Git => match transfer.total {
            None => spin(format!(
                "Pulling files from {peer}: {}",
                HumanBytes(transfer.bytes),
            )),
            Some(total) => {
                counted(total);
                bar.set_prefix(format!("Pulling files from {peer}"));
                bar.set_message(format!("objects ({})", HumanBytes(transfer.bytes)));
            }
        },
        TransferPhase::Resolve => {
            counted(transfer.total.unwrap_or_default());
            bar.set_prefix("Resolving files");
            bar.set_message("objects");
        }
        TransferPhase::Apply => spin("Writing the repo...".to_owned()),
        TransferPhase::Index => {
            spin("Indexing commits...".to_owned());
        }
    }
}
