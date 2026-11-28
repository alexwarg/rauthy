//! Dynamic ownership of the scheduler singleton jobs for multi-region deployments.
//!
//! Only used when `multi_region.region` is set, which is only allowed with Postgres and a cache
//! backend that replicates between regions. The owner ([`SingletonOwner`]) lives in the `config`
//! table as JSON with the id `scheduler_singleton_owner`, so it can be inspected and changed with
//! plain SQL in an emergency.
//!
//! It is only ever written by the one-time initial claim (insert-if-absent) or by a manual admin
//! action. No automatic process overwrites it, so concurrent writes from different regions do not
//! happen in practice with a multi-master replication. The `epoch` increases with each owner
//! change, so nodes can tell a newer from an older assignment, even with replication lag.

use crate::database::DB;
use crate::entity::config::ConfigEntity;
use chrono::Utc;
use rauthy_common::is_hiqlite;
use rauthy_error::{ErrorResponse, ErrorResponseType};
use serde::{Deserialize, Serialize};

const ID_OWNER: &str = "scheduler_singleton_owner";

#[inline]
fn ensure_postgres() -> Result<(), ErrorResponse> {
    if is_hiqlite() {
        Err(ErrorResponse::new(
            ErrorResponseType::Internal,
            "Dynamic scheduler singleton ownership is only supported with Postgres",
        ))
    } else {
        Ok(())
    }
}

/// The region that currently owns the scheduler singleton jobs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SingletonOwner {
    /// `None` means paused: no region runs the singleton jobs.
    pub region: Option<String>,
    pub epoch: i64,
    pub changed_at: i64,
    pub changed_by: String,
}

impl SingletonOwner {
    pub async fn find() -> Result<Option<Self>, ErrorResponse> {
        ensure_postgres()?;

        let sql = "SELECT id, data FROM config WHERE id = $1";
        let Some(row) = DB::pg_query_opt::<ConfigEntity>(sql, &[&ID_OWNER]).await? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(&row.data)?))
    }

    /// Claims the singleton jobs for `region`, but only if no owner exists yet.
    /// Returns `true` if the claim was written.
    pub async fn claim_initial(region: &str) -> Result<bool, ErrorResponse> {
        ensure_postgres()?;

        let slf = Self {
            region: Some(region.to_string()),
            epoch: 1,
            changed_at: Utc::now().timestamp(),
            changed_by: format!("initial claim by region {region}"),
        };
        let data = serde_json::to_vec(&slf)?;

        let sql = "INSERT INTO config (id, data) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING";
        let rows_affected = DB::pg_execute(sql, &[&ID_OWNER, &data]).await?;
        Ok(rows_affected > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The documented manual failover SQL writes `jsonb` output (different key order and
    /// spacing), which must still deserialize.
    #[test]
    fn owner_deserializes_from_manual_sql() {
        let moved: SingletonOwner = serde_json::from_str(
            r#"{"epoch": 2, "region": "us-1", "changed_at": 1794855159, "changed_by": "ops"}"#,
        )
        .unwrap();
        assert_eq!(moved.region.as_deref(), Some("us-1"));
        assert_eq!(moved.epoch, 2);

        let paused: SingletonOwner = serde_json::from_str(
            r#"{"epoch": 3, "region": null, "changed_at": 1794855159, "changed_by": "ops"}"#,
        )
        .unwrap();
        assert_eq!(paused.region, None);
        assert_eq!(paused.epoch, 3);
    }
}
