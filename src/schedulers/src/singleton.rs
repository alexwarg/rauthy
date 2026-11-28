//! Gate for the singleton scheduler jobs.
//!
//! Singleton jobs have side effects and must run exactly once across all regional HA clusters
//! that share a (multi-master) database.
//!
//! - Single region (`multi_region.region` unset): the leader executes them.
//! - Multi-region (`multi_region.region` set): the owning region is read from the database by
//!   [`watch_owner`]. Only the leader of the owning region executes them, and only after
//!   `multi_region.singleton_start_delay` has passed since startup, which prevents a region
//!   coming back from an outage from acting on a stale, not yet replicated owner.
//!
//!   If no region owns the jobs yet, the first region that has passed its start delay claims
//!   them. Waiting for the delay before claiming gives an existing claim from another region the
//!   chance to replicate first, which avoids concurrent claims in practice.

use rauthy_data::database::DB;
use rauthy_data::entity::scheduler_singleton::SingletonOwner;
use rauthy_data::rauthy_config::RauthyConfig;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

const WATCH_INTERVAL: Duration = Duration::from_secs(30);

/// Dynamic mode only: `true` if this region owns the singleton jobs and the startup delay has
/// passed. Starts as `false`, so nothing runs before the owner has been read once.
static OWNS_SINGLETONS: AtomicBool = AtomicBool::new(false);

/// Returns `true` if this node should execute singleton jobs right now.
pub async fn may_run() -> bool {
    if RauthyConfig::get().vars.multi_region.region.is_some()
        && !OWNS_SINGLETONS.load(Ordering::Relaxed)
    {
        return false;
    }
    DB::is_leader().await
}

/// Periodically reads the singleton owner from the database and updates the local gate.
/// Only spawned in dynamic mode.
pub async fn watch_owner(region: String) {
    let start_delay = RauthyConfig::get().vars.multi_region.singleton_start_delay;
    let started = Instant::now();
    let mut last: Option<SingletonOwner> = None;
    let mut interval = tokio::time::interval(WATCH_INTERVAL);

    loop {
        interval.tick().await;
        let delay_passed = started.elapsed() >= start_delay;

        let owner = match SingletonOwner::find().await {
            Ok(Some(owner)) => Some(owner),
            Ok(None) if delay_passed => {
                match SingletonOwner::claim_initial(&region).await {
                    Ok(true) => info!(region, "Initially claimed the scheduler singleton jobs"),
                    Ok(false) => {}
                    Err(err) => error!(?err, "Claiming the scheduler singleton jobs"),
                }
                match SingletonOwner::find().await {
                    Ok(owner) => owner,
                    Err(err) => {
                        error!(
                            ?err,
                            "Reading the scheduler singleton owner - keeping last state"
                        );
                        continue;
                    }
                }
            }
            Ok(None) => None,
            Err(err) => {
                error!(
                    ?err,
                    "Reading the scheduler singleton owner - keeping last state"
                );
                continue;
            }
        };

        // The owner row is only ever written manually with an increasing epoch. Seeing an older
        // epoch would mean a replication conflict was resolved in favor of an old value.
        if let (Some(prev), Some(curr)) = (&last, &owner)
            && curr.epoch < prev.epoch
        {
            warn!(
                ?prev,
                ?curr,
                "Scheduler singleton owner went back to an older epoch - ignoring it"
            );
            continue;
        }

        if owner != last {
            info!(region, ?owner, "Observed scheduler singleton owner");
        }

        let owns = owner.as_ref().and_then(|o| o.region.as_deref()) == Some(region.as_str());
        if owns && !delay_passed {
            debug!(
                "This region owns the scheduler singleton jobs, but the \
                `multi_region.singleton_start_delay` has not passed yet"
            );
        }

        let allowed = owns && delay_passed;
        if OWNS_SINGLETONS.swap(allowed, Ordering::Relaxed) != allowed {
            if allowed {
                info!(
                    region,
                    "This region now executes the scheduler singleton jobs"
                );
            } else {
                info!(
                    region,
                    "This region stopped executing the scheduler singleton jobs"
                );
            }
        }

        last = owner;
    }
}
