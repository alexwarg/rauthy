//! Valkey cache backend (Valkey 9.2+, or Redis 8.4+, which is not tested). Uses the Redis protocol
//! and client, hence the name.
//!
//! # Multi-region
//!
//! In multi-region deployments, the regions use either a single Redis together, or a regional
//! Redis each, synced via Redis Enterprise Active-Active or via the experimental Valkey
//! active-replica multi-master replication (`active-replica yes` + `multi-master yes`, not part
//! of an official Valkey release yet). The rules below follow from the Valkey replication, which
//! is the most restrictive of these.
//!
//! The Valkey replication forwards (replays) only a subset of the commands to the other masters.
//! Skipped commands are executed locally only and logged on the server, either as explicitly
//! unsupported (`Skipping upstream RREPLAY forwarding for command '<CMD>': command is explicitly
//! unsupported in replay`) or because they name no key (`… command has no key metadata`).
//!
//! Tested with two masters of a Valkey development build on 2026-11-18:
//!
//! | Replicated                                                   | NOT replicated              |
//! |--------------------------------------------------------------|-----------------------------|
//! | `SET` incl. `EX` / `PX` / `PXAT` / `NX` / `KEEPTTL`          | `EXPIRE`, `PEXPIRE`,        |
//! | `GETDEL` (propagated as `DEL`), `DEL`                        | `EXPIREAT`, `PEXPIREAT`     |
//! | `INCR` / `INCRBY`                                            | `PERSIST`                   |
//! | `HSET`, `RPUSH`                                              | `XADD` (Streams)            |
//! | `ZADD`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`                | `PUBLISH` (Pub/Sub)         |
//! | `MULTI` / `EXEC` (all contained commands)                    | `FUNCTION`, `SCRIPT LOAD`   |
//! | `EVAL`: the writes it makes, e.g. `SET … PX`, `DEL`          | (no key: never forwarded)   |
//! | `SET … IFEQ`, `DELEX … IFEQ` (8.1+ / 9.2+), as `DEL`         |                             |
//!
//! Rules for code using Redis:
//! - Set a TTL only as part of the write (`SET … EX/PX/PXAT`). Never set or remove it afterward:
//!   Valkey propagates `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `GETEX … EX` as `PEXPIREAT`, which is
//!   not replicated, so other regions would keep the key forever.
//! - Lua scripts are replicated by their effects only, so each write inside a script follows the
//!   rules above (`PEXPIRE` in a script is not replicated either). Use `EVAL` or redis-rs' `Script`
//!   (falls back from `EVALSHA` to `EVAL`), never bare `EVALSHA` / `FCALL`: the script cache and
//!   functions exist only on the server where they were loaded.
//! - No Streams and no Pub/Sub for anything other regions must see. Use sorted sets (`ZADD`) and
//!   trim them with `ZREMRANGEBYRANK` / `ZREMRANGEBYSCORE` instead of a TTL.
//! - Atomicity is per region only. `SET NX`, `INCRBY` and `GETDEL` are atomic on the local master;
//!   two regions can both succeed within the replication lag. Concurrent writes to the same key
//!   converge to one value, but which one wins is not defined. Prefer keys written by a single
//!   region only, e.g. with the region in the key.
//!
//! # Events
//!
//! [`Backend::notify`] / [`Backend::listen`] replace hiqlite's notify / listen with a Redis
//! Stream (`{prefix}_events`). Every node appends with `XADD` and reads all entries, including its
//! own, with a blocking `XREAD` on a dedicated connection. After a connection loss, the reader
//! continues at the last ID it has seen, so nothing is lost as long as the stream (capped at
//! [`EVENTS_MAXLEN`] entries) still holds it.
//!
//! In multi-region deployments, whether other regions see the stream depends on the replication:
//! - Valkey active-replica multi-master does not replicate `XADD`. Each region keeps its own stream
//!   under the same key without conflicts, and the events stay in their region.
//! - Redis Enterprise Active-Active replicates streams and merges the entries of all regions. An
//!   `XREAD` from the last seen ID may skip entries that another region wrote concurrently, so the
//!   events of other regions arrive, but not reliably all of them.
//!
//! Either way, only the live event stream depends on this. Event notifications are sent by the
//! node that created the event, and the event history is read from the database.
//!
//! # Leader election
//!
//! [`Backend::is_leader`] replaces hiqlite's Raft leader with a lease on
//! `{prefix}_leader[:{region}]`, using only atomic single commands:
//!
//! - take every [`LEADER_RENEW`]: `SET key me NX PX ttl`
//! - renew every [`LEADER_RENEW`]: `SET key me IFEQ me PX ttl`, or re-create a missing lease (e.g.
//!   an evicted one) with `SET key me NX PX ttl`. Never overwrites the lease of another node.
//! - release on shutdown: `DELEX key IFEQ me`
//!
//! `SET … IFEQ` needs Valkey 8.1+, `DELEX … IFEQ` Valkey 9.2+. Redis has both since 8.4.
//! [`Backend::new`] checks that the server supports them.
//!
//! With `multi_region.region` set, each region has its own lease key, so the regions never
//! compete, even though the key is replicated.

use super::{
    BackendConfig, CacheClient, CacheKey, ClusterBus, DecodeValue, EncodeValue, KVCache, StartCtx,
};
use crate::cache::Cache;
use crate::rauthy_config::{Vars, check_table_empty, t_bool, t_str};
use crate::shutdown;
use futures_util::future::BoxFuture;
use rauthy_error::{ErrorResponse, ErrorResponseType};
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::streams::{StreamMaxlen, StreamRangeReply, StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, ErrorKind, RedisError, RedisResult, ServerErrorKind};
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

/// `cache.backend = "redis"`, also the name of its `[cache.redis]` section and its feature
/// `cache_be_redis`.
pub(crate) const NAME: &str = "redis";

/// `[cache.redis]`, see [`RedisConfig::parse`].
pub(crate) fn parse_config(section: toml::Table) -> Box<dyn BackendConfig> {
    Box::new(RedisConfig::parse(section))
}

/// `[cache.redis]`
pub struct RedisConfig {
    pub url: String,
    pub prefix: String,
    /// The nodes sharing a Valkey server do not know each other, so it is set explicitly.
    pub primary_node: bool,
}

/// Hides the credentials in the URL (`redis://user:password@host`).
impl std::fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let url = match (self.url.find("://"), self.url.rfind('@')) {
            (Some(scheme), Some(at)) if at > scheme => {
                format!("{}<redacted>{}", &self.url[..scheme + 3], &self.url[at..])
            }
            _ => self.url.clone(),
        };
        f.debug_struct("RedisConfig")
            .field("url", &url)
            .field("prefix", &self.prefix)
            .field("primary_node", &self.primary_node)
            .finish()
    }
}

impl RedisConfig {
    fn parse(mut section: toml::Table) -> Self {
        let p = "cache.redis";
        let url = t_str(&mut section, p, "url", "REDIS_URL")
            .unwrap_or_else(|| panic!("`cache.backend = redis` requires `{p}.url`"));
        let prefix = t_str(&mut section, p, "prefix", "REDIS_PREFIX").unwrap_or_default();
        let primary_node =
            t_bool(&mut section, p, "primary_node", "REDIS_PRIMARY_NODE").unwrap_or(false);
        check_table_empty(&section, p);
        Self {
            url,
            prefix,
            primary_node,
        }
    }
}

impl BackendConfig for RedisConfig {
    fn name(&self) -> &'static str {
        NAME
    }

    // `ha_cluster`: the default `true`, other nodes may share the server.

    /// `cache.redis.primary_node`
    fn primary_node(&self, _vars: &Vars) -> bool {
        self.primary_node
    }

    fn supports_multi_region(&self) -> bool {
        true
    }

    fn start<'a>(
        &'a self,
        ctx: &'a StartCtx<'a>,
    ) -> BoxFuture<'a, Result<CacheClient, ErrorResponse>> {
        Box::pin(async move {
            info!("Using the Valkey cache backend");
            let cache = Backend::new(&self.url, self.prefix.clone(), ctx.region).await?;
            let release = cache.release_leader();
            shutdown::register("the Valkey leader lease", move || release);
            Ok(CacheClient::Redis(cache))
        })
    }
}

/// Stream key for events, appended to the prefix. The `_` is not part of any cache code, so it can
/// never collide with a cache key or be matched by a `clear_cache` pattern.
const EVENTS_KEY: &str = "_events";
/// The field inside each stream entry holding the JSON payload.
const EVENTS_FIELD: &str = "d";
/// Approximate max length of the events stream. Covers bursts of frequent events (e.g.
/// `TokenIssued`) during a reconnect, at roughly 300 bytes per entry.
pub const EVENTS_MAXLEN: usize = 10_000;
/// `XREAD BLOCK` timeout. The reader connection's response timeout must be larger.
const EVENTS_BLOCK: Duration = Duration::from_secs(5);
const EVENTS_BACKOFF_MIN: Duration = Duration::from_millis(100);
const EVENTS_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Leader lease key, appended to the prefix, plus `:{region}` in multi-region mode.
const LEADER_KEY: &str = "_leader";
/// The lease expires this long after the last renewal.
pub const LEADER_TTL: Duration = Duration::from_secs(15);
/// How often the lease is taken or renewed. Must be well below [`LEADER_TTL`].
pub const LEADER_RENEW: Duration = Duration::from_secs(5);
/// After a successful renewal, this node considers itself leader for [`LEADER_TTL`] minus this
/// margin only, measured on the local monotonic clock from before the renewal was sent. A node that
/// stalls (VM pause, CPU starvation) stops acting as leader before its lease can expire.
const LEADER_SAFETY_MARGIN: Duration = Duration::from_secs(5);
/// How long a confirmed lease makes this node the leader, see [`LEADER_SAFETY_MARGIN`].
const LEADER_VALID_FOR: Duration = LEADER_TTL.saturating_sub(LEADER_SAFETY_MARGIN);

/// Escapes the glob characters of `s` for a `SCAN … MATCH` pattern, so that a prefix like
/// `app[1]:` or `a*:` only matches itself, and never the keys of other applications.
fn escape_glob(s: &str) -> String {
    let mut escaped = String::with_capacity(s.len());
    for c in s.chars() {
        if matches!(c, '*' | '?' | '[' | ']' | '\\') {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

/// Maps a Redis error by its cause: anything that may succeed once the server is reachable or
/// ready again is a `Connection` error, a broken reply or type mismatch is `Internal`, and
/// everything else the server rejected is `Database`.
#[expect(
    clippy::needless_pass_by_value,
    reason = "used as `.map_err(redis_err)`"
)]
fn redis_err(err: RedisError) -> ErrorResponse {
    debug!("redis::RedisError: {err:?}");

    let typ = if err.is_timeout()
        || err.is_connection_dropped()
        || err.is_connection_refusal()
        || err.is_io_error()
    {
        ErrorResponseType::Connection
    } else {
        match err.kind() {
            ErrorKind::Io
            | ErrorKind::AuthenticationFailed
            | ErrorKind::InvalidClientConfig
            | ErrorKind::ClusterConnectionNotFound
            | ErrorKind::MasterNameNotFoundBySentinel
            | ErrorKind::NoValidReplicasFoundBySentinel
            | ErrorKind::EmptySentinelList
            | ErrorKind::RESP3NotSupported
            | ErrorKind::Server(
                ServerErrorKind::BusyLoading
                | ServerErrorKind::TryAgain
                | ServerErrorKind::ClusterDown
                | ServerErrorKind::MasterDown
                | ServerErrorKind::ReadOnly
                | ServerErrorKind::Moved
                | ServerErrorKind::Ask,
            ) => ErrorResponseType::Connection,
            ErrorKind::Parse | ErrorKind::UnexpectedReturnType => ErrorResponseType::Internal,
            _ => ErrorResponseType::Database,
        }
    };

    ErrorResponse::new(typ, format!("Redis error: {err}"))
}

/// The Valkey cache backend, on a `ConnectionManager` that reconnects automatically. Requires
/// Valkey 9.2+ or Redis 8.4+ (`SET … IFEQ`, `DELEX … IFEQ`).
///
/// Key layout: `{prefix}{code}{type}:{key}`
/// - `code`: the 2-character `Cache::str_key()`
/// - `type`: `v` for values, `c` for counters
///
/// Because the code has a fixed length, `{prefix}{code}v:*` matches all values of exactly one
/// cache.
pub struct Backend {
    conn: ConnectionManager,
    /// Prefix for all Redis keys (e.g., "rauthy:")
    prefix: String,
    /// `prefix` with its glob characters escaped, for `SCAN … MATCH` patterns
    pattern_prefix: String,
    /// Payloads read from the events stream by the background reader
    events_rx: flume::Receiver<Vec<u8>>,
    /// Leadership state, updated by the lease task
    leader: Arc<LeaderState>,
    leader_key: String,
    leader_node_id: String,
    leader_task: tokio::task::AbortHandle,
}

impl Backend {
    /// Connects to `url` and starts the events reader and the leader lease task. Fails if the
    /// server lacks the conditional commands of Valkey 9.2+ / Redis 8.4+.
    ///
    /// `region` scopes the leader lease in multi-region deployments.
    pub async fn new(
        url: &str,
        prefix: String,
        region: Option<&str>,
    ) -> Result<Self, ErrorResponse> {
        info!("Connecting to Redis cache backend...");

        let client = redis::Client::open(url).map_err(|e| {
            ErrorResponse::new(
                ErrorResponseType::Connection,
                format!("Failed to create Redis client: {e}"),
            )
        })?;

        let config = redis::aio::ConnectionManagerConfig::new()
            .set_response_timeout(Some(Duration::from_secs(5)))
            .set_connection_timeout(Some(Duration::from_secs(3)))
            .set_min_delay(Duration::from_millis(100))
            .set_max_delay(Duration::from_secs(5))
            .set_exponent_base(2.0)
            .set_number_of_retries(5);

        let mut conn = ConnectionManager::new_with_config(client.clone(), config)
            .await
            .map_err(|e| {
                ErrorResponse::new(
                    ErrorResponseType::Connection,
                    format!("Failed to connect to Redis: {e}"),
                )
            })?;

        check_conditional_commands(&mut conn, &prefix).await?;

        // Start reading events right away from the current end of the stream, so every event
        // published after `new()` returns is delivered, even before the first `listen()`.
        let events_key = format!("{prefix}{EVENTS_KEY}");
        let last_id = events_last_id(&mut conn, &events_key).await?;
        let (tx, events_rx) = flume::unbounded();
        tokio::spawn(events_reader(client, events_key, last_id, tx));

        let leader_key = match region {
            Some(region) => format!("{prefix}{LEADER_KEY}:{region}"),
            None => format!("{prefix}{LEADER_KEY}"),
        };
        let leader_node_id = leader_node_id();
        let leader = Arc::new(LeaderState::default());
        let leader_task = tokio::spawn(leader_lease(
            conn.clone(),
            leader_key.clone(),
            leader_node_id.clone(),
            leader.clone(),
        ))
        .abort_handle();

        let cache = Self {
            conn,
            pattern_prefix: escape_glob(&prefix),
            prefix,
            events_rx,
            leader,
            leader_key,
            leader_node_id,
            leader_task,
        };

        info!("Redis cache backend initialized successfully");
        Ok(cache)
    }

    /// Build the Redis key for a value: `{prefix}{code}v:{key}`
    fn build_key(&self, cache: Cache, key: &(impl CacheKey + ?Sized)) -> String {
        self.join_key(cache, "v:", key)
    }

    /// Build the Redis key for a counter: `{prefix}{code}c:{key}`
    fn build_counter_key(&self, cache: Cache, key: &(impl CacheKey + ?Sized)) -> String {
        self.join_key(cache, "c:", key)
    }

    /// `{prefix}{code}{kind}{key}`, from the key's parts in one allocation.
    fn join_key(&self, cache: Cache, kind: &str, key: &(impl CacheKey + ?Sized)) -> String {
        let code = cache.str_key();
        let mut out =
            String::with_capacity(self.prefix.len() + code.len() + kind.len() + key.key_len());
        out.push_str(&self.prefix);
        out.push_str(code);
        out.push_str(kind);
        key.parts(&mut |p| out.push_str(p));
        out
    }

    /// `SCAN` pattern matching all values (not counters) of a cache: `{prefix}{code}v:*`
    fn build_cache_pattern(&self, cache: Cache) -> String {
        format!("{}{}v:*", self.pattern_prefix, cache.str_key())
    }

    /// `SCAN` pattern matching all values and counters of all caches:
    /// `{prefix}[a-z0-9][a-z0-9][vc]:*`. Does not match the `_events`, `_leader` and `_probe`
    /// keys, because `_` is not part of any cache code.
    fn build_cache_all_pattern(&self) -> String {
        format!("{}[a-z0-9][a-z0-9][vc]:*", self.pattern_prefix)
    }

    /// Deletes all keys matching `pattern`, using SCAN instead of KEYS to not block Redis
    async fn delete_matching(&self, pattern: &str) -> Result<(), ErrorResponse> {
        let mut conn = self.conn.clone();
        let mut cursor: u64 = 0;

        loop {
            let (new_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(1000)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;

            if !keys.is_empty() {
                let _: () = redis::cmd("DEL")
                    .arg(&keys)
                    .query_async(&mut conn)
                    .await
                    .map_err(redis_err)?;
            }

            cursor = new_cursor;
            if cursor == 0 {
                break;
            }
        }

        Ok(())
    }

    /// All values (not counters) of a cache, using SCAN. Entries that vanish during the scan or
    /// cannot be decoded are skipped.
    async fn scan_values<V: DeserializeOwned>(
        &self,
        cache: Cache,
    ) -> Result<BTreeMap<String, V>, ErrorResponse> {
        let prefix = self.build_key(cache, "");
        let pattern = self.build_cache_pattern(cache);
        let mut conn = self.conn.clone();
        let mut snapshot = BTreeMap::new();
        let mut cursor: u64 = 0;

        loop {
            let (new_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(1000)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;

            for key in keys {
                let original_key = key.strip_prefix(&prefix).unwrap_or(&key).to_string();
                if let Ok(Some(bytes)) = conn.get::<_, Option<Vec<u8>>>(&key).await
                    && let Ok(value) = super::decode(&bytes)
                {
                    snapshot.insert(original_key, value);
                }
            }

            cursor = new_cursor;
            if cursor == 0 {
                break;
            }
        }

        Ok(snapshot)
    }
}

impl KVCache for Backend {
    async fn raw_get<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<Option<bytes::Bytes>, ErrorResponse> {
        let mut conn = self.conn.clone();
        let v: Option<Vec<u8>> = conn
            .get(self.build_key(cache, &key))
            .await
            .map_err(redis_err)?;
        Ok(v.map(bytes::Bytes::from))
    }

    async fn raw_put<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
        value: Vec<u8>,
        ttl: Option<i64>,
    ) -> Result<(), ErrorResponse> {
        let mut conn = self.conn.clone();
        let key = self.build_key(cache, &key);
        let mut opts = redis::SetOptions::default();
        // The TTL is set in the same command, so the value never exists without it.
        if let Some(ttl_secs) = ttl {
            // Redis rejects `EX 0`. A value that expires right away is not stored at all, and an
            // older value under the same key must not survive the put either.
            if ttl_secs <= 0 {
                return conn.del(key).await.map_err(redis_err);
            }
            opts = opts.with_expiration(redis::SetExpiry::EX(
                ttl_secs.min(i64::from(i32::MAX)) as u64
            ));
        }
        conn.set_options(key, value, opts).await.map_err(redis_err)
    }

    /// `GETDEL`
    async fn raw_get_remove<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<Option<bytes::Bytes>, ErrorResponse> {
        let mut conn = self.conn.clone();
        let v: Option<Vec<u8>> = conn
            .get_del(self.build_key(cache, &key))
            .await
            .map_err(redis_err)?;
        Ok(v.map(bytes::Bytes::from))
    }

    async fn raw_delete<K: CacheKey>(&self, cache: Cache, key: K) -> Result<(), ErrorResponse> {
        let mut conn = self.conn.clone();
        conn.del(self.build_key(cache, &key))
            .await
            .map_err(redis_err)
    }

    async fn raw_counter_get<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<Option<i64>, ErrorResponse> {
        let mut conn = self.conn.clone();
        conn.get(self.build_counter_key(cache, &key))
            .await
            .map_err(redis_err)
    }

    /// `INCRBY`
    async fn raw_counter_add<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
        value: i64,
    ) -> Result<i64, ErrorResponse> {
        let mut conn = self.conn.clone();
        redis::cmd("INCRBY")
            .arg(self.build_counter_key(cache, &key))
            .arg(value)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn raw_counter_del<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<(), ErrorResponse> {
        let mut conn = self.conn.clone();
        conn.del(self.build_counter_key(cache, &key))
            .await
            .map_err(redis_err)
    }

    /// With SCAN, production-safe.
    async fn clear_cache(&self, cache: Cache) -> Result<(), ErrorResponse> {
        self.delete_matching(&self.build_cache_pattern(cache)).await
    }

    /// One SCAN over all caches. Leaves the events stream and the leader lease alone.
    async fn clear_cache_all(&self) -> Result<(), ErrorResponse> {
        self.delete_matching(&self.build_cache_all_pattern()).await
    }

    async fn is_healthy_cache(&self) -> Result<(), ErrorResponse> {
        let mut conn = self.conn.clone();
        let _: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    async fn get_snapshot<V: DecodeValue>(
        &self,
        cache: Cache,
    ) -> Result<BTreeMap<String, V>, ErrorResponse> {
        self.scan_values(cache).await
    }
}

/// Events are JSON in the stream, see the module docs.
impl ClusterBus for Backend {
    async fn notify<P: EncodeValue>(&self, payload: &P) -> Result<(), ErrorResponse> {
        let json = serde_json::to_vec(payload)?;
        let key = format!("{}{EVENTS_KEY}", self.prefix);
        let mut conn = self.conn.clone();

        let _: Option<String> = conn
            .xadd_maxlen(
                &key,
                StreamMaxlen::Approx(EVENTS_MAXLEN),
                "*",
                &[(EVENTS_FIELD, json)],
            )
            .await
            .map_err(redis_err)?;

        Ok(())
    }

    /// Entries that cannot be decoded are logged and skipped, so a single bad entry never stops
    /// the caller's listen loop.
    async fn listen<T: DecodeValue>(&self) -> Result<T, ErrorResponse> {
        loop {
            let bytes = self.events_rx.recv_async().await.map_err(|_| {
                ErrorResponse::new(
                    ErrorResponseType::Internal,
                    "The Redis events reader has stopped",
                )
            })?;
            if let Some(payload) = decode_event(&bytes) {
                return Ok(payload);
            }
        }
    }

    /// `true` while this node holds the leader lease and its last renewal is recent enough.
    fn is_leader(&self) -> bool {
        self.leader.is_valid()
    }

    // `wait_for_cluster_sync_timeout`: the default no-op, there is no local replica to sync.
}

impl Backend {
    /// Stops taking / renewing the leader lease and deletes it, if this node holds it. Another
    /// node takes over on its next tick instead of waiting for the lease to expire first.
    ///
    /// Returns the release as a future that owns what it needs, so it can be registered as the
    /// shutdown of this backend before the backend moves into the `CacheClient`. Nothing happens
    /// before it is awaited.
    fn release_leader(&self) -> impl Future<Output = Result<(), ErrorResponse>> + Send + 'static {
        let leader_task = self.leader_task.clone();
        let leader = self.leader.clone();
        let mut conn = self.conn.clone();
        let leader_key = self.leader_key.clone();
        let leader_node_id = self.leader_node_id.clone();
        async move {
            // A renewal that is already in flight was sent on the same multiplexed connection
            // before the `DELEX` below, so it cannot resurrect the lease afterward.
            leader_task.abort();
            leader.revoke();

            let deleted: i64 = redis::cmd("DELEX")
                .arg(&leader_key)
                .arg("IFEQ")
                .arg(&leader_node_id)
                .query_async(&mut conn)
                .await
                .map_err(redis_err)?;
            if deleted > 0 {
                info!(key = leader_key, "Released the leader lease");
            }
            Ok(())
        }
    }
}

/// Fails early with a clear message if the server lacks the conditional commands the leader lease
/// needs. Both probes target a key that does not exist and therefore never write anything.
async fn check_conditional_commands(
    conn: &mut ConnectionManager,
    prefix: &str,
) -> Result<(), ErrorResponse> {
    let probe = format!("{prefix}_probe");
    let set_ifeq: RedisResult<Option<String>> = redis::cmd("SET")
        .arg(&probe)
        .arg("x")
        .arg("IFEQ")
        .arg("x")
        .arg("PX")
        .arg(1000)
        .query_async(conn)
        .await;
    let delex_ifeq: RedisResult<i64> = redis::cmd("DELEX")
        .arg(&probe)
        .arg("IFEQ")
        .arg("x")
        .query_async(conn)
        .await;

    match (set_ifeq, delex_ifeq) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(err), _) | (_, Err(err)) => Err(ErrorResponse::new(
            ErrorResponseType::Connection,
            format!(
                "The Redis cache backend requires Valkey 9.2+ or Redis 8.4+ for `SET … IFEQ` and \
                `DELEX … IFEQ`: {err}"
            ),
        )),
    }
}

/// Leadership as seen by this node: valid until a deadline on the local monotonic clock.
struct LeaderState {
    base: Instant,
    /// Milliseconds since `base` until which this node is the leader. `0` means not leader.
    valid_until_ms: AtomicU64,
}

impl Default for LeaderState {
    fn default() -> Self {
        Self {
            base: Instant::now(),
            valid_until_ms: AtomicU64::new(0),
        }
    }
}

impl LeaderState {
    fn is_valid(&self) -> bool {
        let until = self.valid_until_ms.load(Ordering::Relaxed);
        until > 0 && (self.base.elapsed().as_millis() as u64) < until
    }

    /// Records a successful take / renewal that was sent at `sent`.
    fn confirm(&self, sent: Instant) {
        let until = (sent + LEADER_VALID_FOR)
            .duration_since(self.base)
            .as_millis() as u64;
        self.valid_until_ms.store(until.max(1), Ordering::Relaxed);
    }

    fn revoke(&self) {
        self.valid_until_ms.store(0, Ordering::Relaxed);
    }
}

/// Unique per process: the hostname (the Pod name in Kubernetes) helps when inspecting the lease,
/// the random suffix keeps restarted or co-located nodes apart.
fn leader_node_id() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "rauthy".to_string());
    format!("{host}-{}", rauthy_common::utils::get_rand(8))
}

/// `SET key node_id PX ttl` with an additional condition (`NX` or `IFEQ node_id`).
/// Returns `true` if the value was written.
async fn leader_set(
    conn: &mut ConnectionManager,
    key: &str,
    node_id: &str,
    condition: &[&str],
) -> RedisResult<bool> {
    let ok: Option<String> = redis::cmd("SET")
        .arg(key)
        .arg(node_id)
        .arg(condition)
        .arg("PX")
        .arg(LEADER_TTL.as_millis() as u64)
        .query_async(conn)
        .await?;
    Ok(ok.is_some())
}

/// Background task that takes and renews the leader lease, see the module docs.
///
/// On any Redis error, this node gives up leadership immediately instead of waiting for the lease
/// to expire. This may skip a scheduler run, but never keeps a node acting as leader without a
/// confirmed lease.
async fn leader_lease(
    mut conn: ConnectionManager,
    key: String,
    node_id: String,
    leader: Arc<LeaderState>,
) {
    let mut interval = tokio::time::interval(LEADER_RENEW);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut was_leader = false;
    debug!(key, node_id, "Redis leader lease task started");

    loop {
        interval.tick().await;
        let sent = Instant::now();

        let res: RedisResult<bool> = if was_leader {
            // renew, or re-create the lease if it vanished (e.g. evicted), so the leader stays
            match leader_set(&mut conn, &key, &node_id, &["IFEQ", &node_id]).await {
                Ok(true) => Ok(true),
                Ok(false) => leader_set(&mut conn, &key, &node_id, &["NX"]).await,
                Err(err) => Err(err),
            }
        } else {
            leader_set(&mut conn, &key, &node_id, &["NX"]).await
        };

        let now_leader = match res {
            Ok(leader) => leader,
            Err(err) => {
                error!(?err, "Taking / renewing the Redis leader lease");
                false
            }
        };
        if now_leader {
            leader.confirm(sent);
        } else {
            leader.revoke();
        }

        if now_leader != was_leader {
            if now_leader {
                info!(key, node_id, "This node is now the leader");
            } else {
                warn!(key, node_id, "This node is no longer the leader");
            }
        }
        was_leader = now_leader;
    }
}

fn decode_event<T: DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    match serde_json::from_slice(bytes) {
        Ok(value) => Some(value),
        Err(err) => {
            error!(
                ?err,
                "Skipping undecodable entry in the Redis events stream"
            );
            None
        }
    }
}

/// The ID of the newest entry in the stream, or `0-0` for an empty stream. Used as start position
/// instead of `$`, which would skip entries added between two `XREAD` calls.
async fn events_last_id(conn: &mut ConnectionManager, key: &str) -> Result<String, ErrorResponse> {
    let reply: StreamRangeReply = conn
        .xrevrange_count(key, "+", "-", 1)
        .await
        .map_err(redis_err)?;
    Ok(reply
        .ids
        .into_iter()
        .next()
        .map_or_else(|| "0-0".to_string(), |entry| entry.id))
}

/// Background task forwarding all new stream entries to `tx`. Uses its own connection, because a
/// blocking `XREAD` would hold up all other commands on the shared one.
async fn events_reader(
    client: redis::Client,
    key: String,
    mut last_id: String,
    tx: flume::Sender<Vec<u8>>,
) {
    let config = ConnectionManagerConfig::new()
        .set_response_timeout(Some(EVENTS_BLOCK * 2))
        .set_connection_timeout(Some(Duration::from_secs(3)))
        .set_min_delay(EVENTS_BACKOFF_MIN)
        .set_max_delay(EVENTS_BACKOFF_MAX)
        .set_exponent_base(2.0)
        .set_number_of_retries(5);
    let opts = StreamReadOptions::default()
        .block(EVENTS_BLOCK.as_millis() as usize)
        .count(100);
    let mut backoff = EVENTS_BACKOFF_MIN;

    let mut conn = loop {
        match ConnectionManager::new_with_config(client.clone(), config.clone()).await {
            Ok(conn) => break conn,
            Err(err) => {
                error!(?err, "Connecting the Redis events reader");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(EVENTS_BACKOFF_MAX);
            }
        }
    };
    debug!(key, last_id, "Redis events reader started");

    loop {
        let res: RedisResult<Option<StreamReadReply>> =
            conn.xread_options(&[&key], &[&last_id], &opts).await;

        match res {
            Ok(reply) => {
                backoff = EVENTS_BACKOFF_MIN;
                for entry in reply.into_iter().flat_map(|r| r.keys).flat_map(|k| k.ids) {
                    if let Some(bytes) = entry.get::<Vec<u8>>(EVENTS_FIELD) {
                        if tx.send(bytes).is_err() {
                            info!("Redis events receiver dropped - stopping the reader");
                            return;
                        }
                    } else {
                        warn!(id = entry.id, "Redis events entry without payload");
                    }
                    last_id = entry.id;
                }
            }
            Err(err) => {
                // continues at `last_id` once Redis is back, so nothing is lost
                error!(?err, "Reading the Redis events stream");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(EVENTS_BACKOFF_MAX);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BackendConfig, RedisConfig};
    use crate::cache::Cache;

    fn parse(section: &str) -> RedisConfig {
        RedisConfig::parse(toml::from_str(section).unwrap())
    }

    #[test]
    fn debug_hides_the_url_credentials() {
        let c = RedisConfig {
            url: "redis://user:secret@host:6379".to_string(),
            prefix: String::new(),
            primary_node: false,
        };
        let out = format!("{c:?}");
        assert!(out.contains("redis://<redacted>@host:6379"), "{out}");
        assert!(!out.contains("secret"), "{out}");
    }

    #[test]
    fn config_parses_with_defaults() {
        let config = parse("url = 'redis://localhost'");
        assert_eq!(config.url, "redis://localhost");
        assert_eq!(config.prefix, "");
        assert!(!config.primary_node);
        assert_eq!(config.name(), super::NAME);
        assert!(config.supports_multi_region());
    }

    #[test]
    fn config_parses_all_values() {
        let config = parse("url = 'redis://localhost'\nprefix = 'rauthy:'\nprimary_node = true");
        assert_eq!(config.prefix, "rauthy:");
        assert!(config.primary_node);
    }

    #[test]
    #[should_panic(expected = "requires `cache.redis.url`")]
    fn config_requires_url() {
        parse("");
    }

    /// Mirrors the key builders, which need a connection on `Backend` itself.
    fn key(code: &str, key: &str) -> String {
        format!("rauthy:{code}v:{key}")
    }
    fn counter_key(code: &str, key: &str) -> String {
        format!("rauthy:{code}c:{key}")
    }

    /// Minimal Redis glob match for the patterns we generate: `?` = one char, `[a-z0-9]` / `[vc]`
    /// classes with ranges, `\\x` = a literal `x`, trailing `*`.
    fn matches(pattern: &str, key: &str) -> bool {
        let pattern = pattern.strip_suffix('*').unwrap();
        let mut key = key.chars();
        let mut pat = pattern.chars();
        while let Some(p) = pat.next() {
            let Some(k) = key.next() else {
                return false;
            };
            let ok = match p {
                '\\' => pat.next() == Some(k),
                '?' => true,
                '[' => {
                    let class: Vec<char> = pat.by_ref().take_while(|c| *c != ']').collect();
                    let mut ok = false;
                    let mut i = 0;
                    while i < class.len() {
                        if i + 2 < class.len() && class[i + 1] == '-' {
                            ok |= (class[i]..=class[i + 2]).contains(&k);
                            i += 3;
                        } else {
                            ok |= class[i] == k;
                            i += 1;
                        }
                    }
                    ok
                }
                p => p == k,
            };
            if !ok {
                return false;
            }
        }
        true
    }

    #[test]
    fn clear_all_pattern_matches_all_caches_only() {
        let pattern = "rauthy:[a-z0-9][a-z0-9][vc]:*";
        for cache in super::super::tests::ALL {
            assert!(matches(pattern, &key(cache.str_key(), "x")));
            assert!(matches(pattern, &counter_key(cache.str_key(), "x")));
        }
        for internal in [super::EVENTS_KEY, super::LEADER_KEY, "_leader:eu", "_probe"] {
            assert!(!matches(pattern, &format!("rauthy:{internal}")));
        }
        assert!(!matches(pattern, "other:apv:x"));
    }

    #[test]
    fn clear_pattern_matches_values_of_one_cache_only() {
        let all = super::super::tests::ALL;
        for cache in all {
            let pattern = format!("rauthy:{}v:*", cache.str_key());
            assert!(matches(&pattern, &key(cache.str_key(), "x")));
            assert!(!matches(&pattern, &counter_key(cache.str_key(), "x")));
            for other in all.iter().filter(|c| **c != cache) {
                assert!(!matches(&pattern, &key(other.str_key(), "x")));
                assert!(!matches(&pattern, &counter_key(other.str_key(), "x")));
            }
        }
    }

    #[test]
    fn prefix_glob_characters_are_escaped() {
        let prefix = r"app[1]*?\:";
        let escaped = super::escape_glob(prefix);
        assert_eq!(escaped, r"app\[1\]\*\?\\:");

        let code = Cache::IpBlacklist.str_key();
        let own = format!("{prefix}{code}v:x");
        let pattern = format!("{escaped}{code}v:*");
        assert!(matches(&pattern, &own));
        // unescaped, `[1]` would match `1` and `*?` any characters, e.g. of another application
        assert!(!matches(&pattern, &format!("app1xy\\:{code}v:x")));
        let all = format!("{escaped}[a-z0-9][a-z0-9][vc]:*");
        assert!(matches(&all, &own));
        assert!(!matches(&all, &format!("app1:{code}v:x")));
    }

    #[test]
    fn values_and_counters_never_collide() {
        let code = Cache::IpBlacklist.str_key();
        assert_ne!(key(code, "c:foo"), counter_key(code, "foo"));
        assert_ne!(key(code, "foo"), counter_key(code, "foo"));
    }

    #[test]
    fn decode_event_skips_invalid_entries() {
        #[derive(Debug, PartialEq, serde::Deserialize)]
        struct Evt {
            id: String,
        }

        let ok: Option<Evt> = super::decode_event(br#"{"id":"e1"}"#);
        assert_eq!(
            ok,
            Some(Evt {
                id: "e1".to_string()
            })
        );

        let bad: Option<Evt> = super::decode_event(b"not json");
        assert_eq!(bad, None);
    }

    /// `clear_cache` keeps the counters of the cache, `clear_cache_all` clears them too, like
    /// hiqlite.
    #[tokio::test]
    #[ignore = "needs a Redis / Valkey via REDIS_TEST_URL"]
    async fn clear_cache_keeps_counters() {
        use super::Backend;
        use crate::cache::KVCache;

        let url = std::env::var("REDIS_TEST_URL").expect("REDIS_TEST_URL must be set");
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let redis = Backend::new(&url, format!("rauthy-test-{nanos}:"), None)
            .await
            .unwrap();
        let cache = Cache::IpBlacklist;

        redis
            .raw_put(cache, "ip", b"v".to_vec(), Some(60))
            .await
            .unwrap();
        redis.raw_counter_add(cache, "ip", 3).await.unwrap();

        redis.clear_cache(cache).await.unwrap();
        assert_eq!(redis.raw_get(cache, "ip").await.unwrap(), None);
        assert_eq!(
            redis.raw_counter_get(cache, "ip").await.unwrap(),
            Some(3),
            "the counter stays"
        );

        redis.clear_cache_all().await.unwrap();
        assert_eq!(redis.raw_counter_get(cache, "ip").await.unwrap(), None);
    }

    /// Run against a dedicated test Redis / Valkey (it kills blocked `XREAD` clients):
    /// `REDIS_TEST_URL=redis://localhost:6379 cargo test -p rauthy-data --features cache_be_redis
    /// -- --ignored`
    #[tokio::test]
    #[ignore = "needs a dedicated Redis / Valkey via REDIS_TEST_URL"]
    async fn events_roundtrip() {
        use super::Backend;
        use crate::cache::{ClusterBus, KVCache};
        use crate::events::event::{Event, EventLevel, EventType};
        use std::time::Duration;

        let url = std::env::var("REDIS_TEST_URL").expect("REDIS_TEST_URL must be set");
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let prefix = format!("rauthy-test-{nanos}:");
        let redis = Backend::new(&url, prefix.clone(), None).await.unwrap();

        // `Event::new` instead of a typed constructor, which would read the (uninitialized) config
        let evt = |id: i64| {
            Event::new(
                EventLevel::Info,
                EventType::Test,
                Some("192.0.2.1".to_string()),
                Some(id),
                None,
            )
        };

        let sent: Vec<Event> = (0..3).map(evt).collect();
        for event in &sent {
            redis.notify(event).await.unwrap();
        }
        for event in &sent {
            let got = tokio::time::timeout(Duration::from_secs(5), redis.listen::<Event>())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&got, event);
        }

        // clearing a cache must not touch the events stream
        redis.clear_cache(Cache::App).await.unwrap();
        let event = evt(9);
        redis.notify(&event).await.unwrap();
        assert_eq!(redis.listen::<Event>().await.unwrap(), event);

        // Kill the reader's blocking connection. Events published meanwhile must still arrive
        // once it has reconnected. Careful: kills every client currently blocked in `XREAD`.
        let mut conn = redis.conn.clone();
        let clients: String = redis::cmd("CLIENT")
            .arg("LIST")
            .query_async(&mut conn)
            .await
            .unwrap();
        let mut killed = 0;
        for line in clients.lines().filter(|l| l.contains("cmd=xread")) {
            let id = line
                .split(' ')
                .find_map(|kv| kv.strip_prefix("id="))
                .unwrap();
            let _: () = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("ID")
                .arg(id)
                .query_async(&mut conn)
                .await
                .unwrap();
            killed += 1;
        }
        assert!(killed > 0, "no blocked reader found");
        let event = evt(10);
        redis.notify(&event).await.unwrap();
        let got = tokio::time::timeout(Duration::from_secs(15), redis.listen::<Event>())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, event);

        let _: () = redis::AsyncCommands::del(&mut conn, format!("{prefix}_events"))
            .await
            .unwrap();
    }

    /// Run against a test Redis / Valkey:
    /// `REDIS_TEST_URL=redis://localhost:6379 cargo test -p rauthy-data --features cache_be_redis
    /// -- --ignored`
    #[tokio::test]
    #[ignore = "needs a Redis / Valkey via REDIS_TEST_URL"]
    async fn leader_lease_single_holder() {
        use super::{Backend, LEADER_RENEW};
        use crate::cache::ClusterBus;
        use std::time::Duration;

        let url = std::env::var("REDIS_TEST_URL").expect("REDIS_TEST_URL must be set");
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let prefix = format!("rauthy-test-{nanos}:");
        let a = Backend::new(&url, prefix.clone(), Some("r1"))
            .await
            .unwrap();
        let b = Backend::new(&url, prefix.clone(), Some("r1"))
            .await
            .unwrap();
        // another region competes for its own lease only
        let c = Backend::new(&url, prefix.clone(), Some("r2"))
            .await
            .unwrap();

        // a missing lease is taken on the next tick
        let takeover = LEADER_RENEW + Duration::from_millis(500);
        tokio::time::sleep(takeover).await;
        assert!(
            a.is_leader() ^ b.is_leader(),
            "exactly one leader per region"
        );
        assert!(c.is_leader(), "the other region has its own leader");

        // A vanished lease (e.g. evicted) is re-created by the holder or taken by the other
        // node, whichever ticks first, never by both.
        let mut conn = a.conn.clone();
        let key = format!("{prefix}_leader:r1");
        let _: () = redis::AsyncCommands::del(&mut conn, &key).await.unwrap();
        for _ in 0..4 {
            tokio::time::sleep(LEADER_RENEW / 2).await;
            assert!(!(a.is_leader() && b.is_leader()), "never two leaders");
        }
        assert!(
            a.is_leader() ^ b.is_leader(),
            "exactly one leader after the lease vanished"
        );
        let holder: Option<String> = redis::AsyncCommands::get(&mut conn, &key).await.unwrap();
        assert!(holder.is_some(), "the lease was re-created");

        // the lease of another node is never overwritten: the holder steps down
        let _: () = redis::cmd("SET")
            .arg(&key)
            .arg("foreign")
            .arg("PX")
            .arg(60_000)
            .query_async(&mut conn)
            .await
            .unwrap();
        tokio::time::sleep(LEADER_RENEW + Duration::from_millis(500)).await;
        assert!(
            !a.is_leader() && !b.is_leader(),
            "nobody leads on a foreign lease"
        );
        let holder: Option<String> = redis::AsyncCommands::get(&mut conn, &key).await.unwrap();
        assert_eq!(
            holder.as_deref(),
            Some("foreign"),
            "the foreign lease is untouched"
        );

        // once it is gone, one node takes over on its next tick
        let _: () = redis::AsyncCommands::del(&mut conn, &key).await.unwrap();
        tokio::time::sleep(takeover).await;
        assert!(a.is_leader() ^ b.is_leader(), "exactly one leader again");

        // a graceful release hands over on the next tick
        let (leader, other) = if a.is_leader() { (&a, &b) } else { (&b, &a) };
        leader.release_leader().await.unwrap();
        assert!(!leader.is_leader());
        tokio::time::sleep(takeover).await;
        assert!(
            other.is_leader(),
            "the other node took over after the release"
        );
        assert!(
            !leader.is_leader(),
            "a released node never takes the lease again"
        );

        for key in [
            key,
            format!("{prefix}_leader:r2"),
            format!("{prefix}_events"),
        ] {
            let _: () = redis::AsyncCommands::del(&mut conn, key).await.unwrap();
        }
    }
}
