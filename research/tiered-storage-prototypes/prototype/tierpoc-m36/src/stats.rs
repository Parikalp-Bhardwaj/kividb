//! Slow-path counters only: per-operation counters on shared lines would
//! cost more than the pins being measured.

use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! stats {
    ($($name:ident),* $(,)?) => {
        #[derive(Default)]
        pub struct Stats { $(pub(crate) $name: AtomicU64,)* }

        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
        pub struct StatsSnapshot { $(pub $name: u64,)* }

        impl Stats {
            pub fn snapshot(&self) -> StatsSnapshot {
                StatsSnapshot { $($name: self.$name.load(Ordering::Relaxed),)* }
            }
        }
    };
}

stats!(
    precheck_cold,
    fetches,
    corrupt,
    installs,
    install_aborted,
    direct_replies,
    retries,
    max_rounds,
    fallbacks,
    cancelled,
    cold_in_handler,
    demoted,
    demoted_clean,
    demote_pinned,
    demote_changed,
    demote_floor,
    demote_failed,
    io_errors,
    busy,
    timeouts,
    reply_limited,
    fallback_pin_ns_max,
);

pub(crate) fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}
