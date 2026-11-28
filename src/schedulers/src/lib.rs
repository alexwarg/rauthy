// Copyright 2026 Sebastian Dobe <sebastiandobe@mailbox.org>

use rauthy_data::rauthy_config::RauthyConfig;
use std::time::Duration;
use tokio::time;
use tracing::{error, info};
mod app_version;
mod authorized_keys;
mod backchannel_logout;
mod devices;
mod dyn_clients;
mod email_jobs;
mod events;
mod fido_mds;
mod ip_geo_db;
mod issued_tokens;
mod jwks;
mod magic_links;
mod passwords;
mod scim_tasks;
mod sessions;
mod singleton;
mod sponsor;
mod tokens;
mod user_login_states;
mod users;

/// Spawn all Rauthy schedulers and periodic tasks
pub fn spawn() {
    info!("Starting schedulers");

    // Idempotent jobs (mostly cleanups). Running them in multiple regional HA clusters that share
    // a multi-master database is harmless, so they are always started. Inside a single HA
    // cluster, they are executed by the leader only.
    tokio::spawn(authorized_keys::cleanup_authorized_keys());
    tokio::spawn(backchannel_logout::backchannel_logout_retry());
    tokio::spawn(scim_tasks::scim_task_retry());
    tokio::spawn(dyn_clients::dyn_client_cleanup());
    tokio::spawn(email_jobs::orphaned_email_jobs());
    tokio::spawn(events::events_cleanup());
    tokio::spawn(ip_geo_db::update_ip_geo_db());
    tokio::spawn(devices::devices_cleanup());
    tokio::spawn(magic_links::magic_link_cleanup());
    tokio::spawn(tokens::refresh_tokens_cleanup());
    tokio::spawn(user_login_states::user_login_states_cleanup());
    tokio::spawn(sessions::sessions_cleanup());
    tokio::spawn(jwks::jwks_cleanup());
    tokio::spawn(issued_tokens::cleanup_issued_tokens());

    // Singleton jobs with side effects (E-Mails, backchannel logouts, key rotation, external
    // fetches, notifications). They must run exactly once across all regional HA clusters that
    // share a database. Each tick is gated by `singleton::may_run()`.
    if let Some(region) = &RauthyConfig::get().vars.multi_region.region {
        info!(
            region,
            "Multi-region mode: the owner of the scheduler singleton jobs is managed via the \
            database"
        );
        tokio::spawn(singleton::watch_owner(region.clone()));
    }
    tokio::spawn(jwks::jwks_auto_rotate());
    tokio::spawn(passwords::password_expiry_checker());
    tokio::spawn(users::user_expiry_checker());
    tokio::spawn(app_version::app_version_check());
    tokio::spawn(fido_mds::fido_mds_updater());
    tokio::spawn(sponsor::run_sponsor_reminder());
}

/// sleeps until the next scheduled event
pub async fn sleep_schedule_next(schedule: &cron::Schedule) {
    // this 10 sec sleep is done to prevent an overlap with the calculation in some cases
    time::sleep(Duration::from_secs(10)).await;

    let Some(next) = schedule.upcoming(chrono::Local).next() else {
        error!(
            ?schedule,
            "cron schedule has no future occurrence - scheduler stops"
        );
        return std::future::pending().await;
    };
    let until = next.signed_duration_since(chrono::Local::now());

    // we are adding a future date here --> safe to cast from i64 to u64
    time::sleep(Duration::from_secs(until.num_seconds() as u64)).await;
}
