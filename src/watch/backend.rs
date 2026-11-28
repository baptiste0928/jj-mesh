//! Shared plumbing for watch sources: the signal they report, and the
//! notify callback construction.

use anyhow::{Context as _, Result};
use notify::{Config, Event, EventKindMask, RecommendedWatcher, Watcher as _};

/// What a watch source reports to the async side.
#[derive(Debug)]
pub(super) enum Signal<T> {
    /// A relevant event, with whatever payload the watcher needs.
    Event(T),
    /// The backend failed or the watch died; carries the error text.
    Failed(String),
}

/// Creates the notify backend. `map` decides what each event means and
/// `deliver` hands the signal to the async side; backend errors become
/// [`Signal::Failed`]. Access events are not watched: the consumer's own
/// reads (snapshots, syncs) must not feed back into the watch.
pub(super) fn watcher<T>(
    mut map: impl FnMut(Event) -> Option<Signal<T>> + Send + 'static,
    mut deliver: impl FnMut(Signal<T>) + Send + 'static,
) -> Result<RecommendedWatcher> {
    let handler = move |event: notify::Result<Event>| {
        let signal = match event {
            Err(err) => Some(Signal::Failed(format!("watch backend error: {err}"))),
            Ok(event) => map(event),
        };
        if let Some(signal) = signal {
            deliver(signal);
        }
    };
    let config = Config::default().with_event_kinds(EventKindMask::CORE);
    RecommendedWatcher::new(handler, config).context("cannot create filesystem watcher")
}
