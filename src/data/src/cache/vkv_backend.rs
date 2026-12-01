//! The embedded vkv cache backend: an in-process keyspace, optionally with Raft inside the
//! region (strict consistency, like one Valkey per region) and multi-master between regions
//! (eventual, like the Valkey multi-master replication).
//!
//! Keys use the Redis backend's layout without a prefix: `{code}v:{key}` for values and
//! `{code}c:{key}` for counters. Each cache code gets a data scope:
//!
//! - `Node` (never replicated): rendered HTML, remote JWKS, theme timestamps
//! - `Cluster` (this region only): single-use and short-lived values (auth codes, device codes,
//!   PoW, DPoP nonces, OTPs, provider callbacks, IP rate limits)
//! - `Global` (all regions): everything else, e.g. sessions, users, clients, the IP blacklist
//!
//! Events go through Raft as `Cluster` events, so every node of the region gets them in the
//! same order. The leader is the Raft leader (by quorum lease); without Raft, every node leads.

use super::{BackendConfig, StartCtx};
use super::{CacheClient, ClusterBus, DecodeValue, EncodeValue, KVCache, LeaderInfo};
use crate::database::Cache;
use crate::rauthy_config::{Vars, check_table_empty, t_bool, t_i64, t_str, t_str_vec};
use futures_util::future::BoxFuture;
use rauthy_error::{ErrorResponse, ErrorResponseType};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};
use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey, Psk, PublicKey};
use vkv::raft::{RaftConfig, WalSync};
use vkv::{
    Eviction, Member, MmSetup, Node, PersistConfig, RaftSetup, RaftTransport, Scope, SetOpts,
};

#[expect(clippy::needless_pass_by_value, reason = "used as `.map_err(vkv_err)`")]
fn vkv_err(err: vkv::Error) -> ErrorResponse {
    let typ = match err {
        vkv::Error::NoQuorum | vkv::Error::Timeout => ErrorResponseType::Connection,
        vkv::Error::Unsupported(_) => ErrorResponseType::Internal,
        vkv::Error::Value(_) => ErrorResponseType::Database,
    };
    ErrorResponse::new(typ, format!("vkv error: {err}"))
}

fn config_err(msg: impl std::fmt::Display) -> ErrorResponse {
    ErrorResponse::new(ErrorResponseType::Internal, format!("vkv config: {msg}"))
}

/// `[cluster.vkv]`, see the HA docs.
#[derive(Default)]
pub struct VkvConfig {
    /// This node's name, unique across all regions. Default: the hostname.
    pub node_id: Option<String>,
    /// This node's Noise private key (base64, `vkv-cli genkey`). Needed with Raft or
    /// multi-master.
    pub private_key: Option<String>,
    /// Optional pre-shared key (base64, `vkv-cli genpsk`), the same on all nodes.
    pub psk: Option<String>,
    /// This node's Raft id; enables Raft inside the region together with `raft_members`.
    pub raft_id: Option<u64>,
    /// Where this node listens for the other members, e.g. `0.0.0.0:8210`.
    pub raft_listen: Option<String>,
    /// All members of the region, this one included: `"<id> <name> <host:port> <public key>"`.
    pub raft_members: Vec<String>,
    /// Where the region's multi-master node listens for other regions, e.g. `0.0.0.0:8220`.
    pub mm_listen: Option<String>,
    /// Every node of the other regions: `"<region> <name> <host:port> <public key>"`.
    pub mm_peers: Vec<String>,
    /// Snapshots and the Raft WAL in `<cluster.data_dir>/vkv`.
    pub persist: bool,
    /// With `persist` and Raft: fsync the WAL every this many ms instead of on every append,
    /// `0` = on every append.
    pub wal_sync_ms: u64,
    /// Memory limit in bytes, `0` = unlimited (evicting least recently used keys above it).
    pub max_memory: u64,
}

/// Hides `private_key` and `psk`.
impl std::fmt::Debug for VkvConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("VkvConfig")
            .field("node_id", &self.node_id)
            .field("private_key", &redact(&self.private_key))
            .field("psk", &redact(&self.psk))
            .field("raft_id", &self.raft_id)
            .field("raft_listen", &self.raft_listen)
            .field("raft_members", &self.raft_members)
            .field("mm_listen", &self.mm_listen)
            .field("mm_peers", &self.mm_peers)
            .field("persist", &self.persist)
            .field("wal_sync_ms", &self.wal_sync_ms)
            .field("max_memory", &self.max_memory)
            .finish()
    }
}

/// Creates `dir` readable for the rauthy user only: snapshots and the WAL hold sessions, auth
/// codes and cached secrets. An existing directory is restricted as well.
fn private_dir(dir: &std::path::Path) -> Result<(), ErrorResponse> {
    let err = |e: std::io::Error| config_err(format!("`{}`: {e}", dir.display()));
    std::fs::create_dir_all(dir).map_err(err)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(err)?;
    }
    Ok(())
}

/// `[cluster.vkv]`, see [`VkvConfig::parse`].
pub(crate) fn parse_config(section: toml::Table) -> Box<dyn BackendConfig> {
    Box::new(VkvConfig::parse(section))
}

impl VkvConfig {
    fn parse(mut t: toml::Table) -> Self {
        let p = "cluster.vkv";
        let v = Self {
            node_id: t_str(&mut t, p, "node_id", "VKV_NODE_ID"),
            private_key: t_str(&mut t, p, "private_key", "VKV_PRIVATE_KEY"),
            psk: t_str(&mut t, p, "psk", "VKV_PSK"),
            raft_id: t_i64(&mut t, p, "raft_id", "VKV_RAFT_ID").map(|id| {
                u64::try_from(id).unwrap_or_else(|_| panic!("`{p}.raft_id` must be positive"))
            }),
            raft_listen: t_str(&mut t, p, "raft_listen", "VKV_RAFT_LISTEN"),
            raft_members: t_str_vec(&mut t, p, "raft_members", "VKV_RAFT_MEMBERS")
                .unwrap_or_default(),
            mm_listen: t_str(&mut t, p, "mm_listen", "VKV_MM_LISTEN"),
            mm_peers: t_str_vec(&mut t, p, "mm_peers", "VKV_MM_PEERS").unwrap_or_default(),
            persist: t_bool(&mut t, p, "persist", "VKV_PERSIST").unwrap_or(false),
            wal_sync_ms: t_i64(&mut t, p, "wal_sync_ms", "VKV_WAL_SYNC_MS").map_or(200, |ms| {
                u64::try_from(ms)
                    .unwrap_or_else(|_| panic!("`{p}.wal_sync_ms` must not be negative"))
            }),
            max_memory: t_i64(&mut t, p, "max_memory", "VKV_MAX_MEMORY")
                .map_or(0, |m| u64::try_from(m).unwrap_or(0)),
        };
        check_table_empty(&t, p);
        if v.raft_id.is_some() == v.raft_members.is_empty() {
            panic!("`{p}.raft_id` and `{p}.raft_members` must be set together");
        }
        if v.mm_listen.is_some() == v.mm_peers.is_empty() {
            panic!("`{p}.mm_listen` and `{p}.mm_peers` must be set together");
        }
        if (v.raft_id.is_some() || v.mm_listen.is_some()) && v.private_key.is_none() {
            panic!("`{p}.private_key` is required with Raft or multi-master");
        }
        if v.raft_id.is_some() && v.raft_listen.is_none() {
            panic!("`{p}.raft_listen` is required with `{p}.raft_id`");
        }
        v
    }
}

impl BackendConfig for VkvConfig {
    fn name(&self) -> &'static str {
        "vkv"
    }

    fn supports_multi_region(&self) -> bool {
        true
    }

    fn validate(&self, vars: &Vars) {
        if vars.database.hiqlite {
            panic!(
                "`database.cache_backend = vkv` is only supported with Postgres \
                (`database.hiqlite = false`)"
            );
        }
        if self.mm_listen.is_some() && vars.multi_region.region.is_none() {
            panic!(
                "`cluster.vkv.mm_listen` (multi-master between regions) requires \
                `multi_region.region` as this region's name"
            );
        }
    }

    fn start<'a>(
        &'a self,
        ctx: &'a StartCtx<'a>,
    ) -> BoxFuture<'a, Result<CacheClient, ErrorResponse>> {
        Box::pin(async move {
            info!("Using the embedded vkv cache backend");
            let cluster_id = ctx.region.unwrap_or("rauthy");
            let cache = VkvCache::new(self, cluster_id, ctx.data_dir).await?;
            Ok(CacheClient::Vkv(Box::new(cache)))
        })
    }
}

/// The data scope of a cache (see the module docs).
fn scope_of(cache: Cache) -> Scope {
    match cache {
        Cache::Html | Cache::JwksRemote | Cache::ThemeTs => Scope::Node,
        Cache::IpRateLimit | Cache::DPoPNonce | Cache::PoW => Scope::Cluster,
        _ => Scope::Global,
    }
}

/// `"<id|region> <name> <host:port> <public key>"`
fn parse_line(
    line: &str,
    what: &str,
) -> Result<(String, String, SocketAddr, PublicKey), ErrorResponse> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let [first, name, addr, key] = parts[..] else {
        return Err(config_err(format!(
            "`{what}` entries are `<{}> <name> <host:port> <public key>`, got `{line}`",
            if what == "raft_members" {
                "id"
            } else {
                "region"
            }
        )));
    };
    let addr = std::net::ToSocketAddrs::to_socket_addrs(addr)
        .map_err(|e| config_err(format!("`{addr}`: {e}")))?
        .next()
        .ok_or_else(|| config_err(format!("`{addr}` does not resolve")))?;
    let key = PublicKey::from_base64(key).map_err(|e| config_err(format!("`{name}` key: {e}")))?;
    Ok((first.to_string(), name.to_string(), addr, key))
}

fn parse_addr(addr: &str) -> Result<SocketAddr, ErrorResponse> {
    addr.parse()
        .map_err(|e| config_err(format!("`{addr}`: {e}")))
}

pub struct VkvCache {
    node: Arc<Node>,
    events_rx: flume::Receiver<Vec<u8>>,
    raft: bool,
}

impl VkvCache {
    /// Starts the node. `cluster_id` is the region (`multi_region.region`) or `rauthy`.
    pub async fn new(
        vars: &VkvConfig,
        cluster_id: &str,
        data_dir: &str,
    ) -> Result<Self, ErrorResponse> {
        let node_id = vars
            .node_id
            .clone()
            .unwrap_or_else(|| std::env::var("HOSTNAME").unwrap_or_else(|_| "rauthy".to_string()));
        let mut builder = Node::builder()
            .node_id(node_id.clone())
            .cluster_id(cluster_id);
        if vars.max_memory > 0 {
            builder = builder
                .max_memory(vars.max_memory as usize)
                .eviction(Eviction::AllKeysLru);
        }
        if vars.persist {
            let dir = std::path::Path::new(data_dir).join("vkv");
            private_dir(&dir)?;
            builder = builder.persist(PersistConfig::new(dir));
        }

        // the transport: everyone it may talk to, with their public keys
        let members = vars
            .raft_members
            .iter()
            .map(|l| parse_line(l, "raft_members"))
            .collect::<Result<Vec<_>, _>>()?;
        let peers = vars
            .mm_peers
            .iter()
            .map(|l| parse_line(l, "mm_peers"))
            .collect::<Result<Vec<_>, _>>()?;
        let endpoint = match &vars.private_key {
            Some(key) => {
                let key = PrivateKey::from_base64(key)
                    .map_err(|e| config_err(format!("private_key: {e}")))?;
                let psk = vars
                    .psk
                    .as_deref()
                    .map(Psk::from_base64)
                    .transpose()
                    .map_err(|e| config_err(format!("psk: {e}")))?;
                let allow = members
                    .iter()
                    .chain(&peers)
                    .filter(|(_, name, _, _)| *name != node_id)
                    .map(|(_, name, _, k)| PeerConfig::new(name.clone(), *k))
                    .collect();
                Some(Endpoint::new(
                    node_id.clone(),
                    key,
                    psk,
                    allow,
                    NetConfig::default(),
                ))
            }
            None => None,
        };

        let raft = vars.raft_id.is_some();
        if let Some(id) = vars.raft_id {
            let endpoint = endpoint.clone().expect("checked by the config");
            let listen = parse_addr(vars.raft_listen.as_deref().expect("checked by the config"))?;
            let mut map = BTreeMap::new();
            for (mid, name, addr, _) in &members {
                let mid: u64 = mid
                    .parse()
                    .map_err(|_| config_err(format!("raft member id `{mid}`")))?;
                map.insert(
                    mid,
                    Member {
                        name: name.clone(),
                        addr: addr.to_string(),
                    },
                );
            }
            if !map.contains_key(&id) {
                return Err(config_err(format!(
                    "`raft_members` does not contain raft_id {id}"
                )));
            }
            // the lowest id bootstraps; a member that is already initialized ignores it
            let initialize = map.keys().next() == Some(&id);
            builder = builder.raft(RaftSetup {
                id,
                config: RaftConfig {
                    // used with `persist`; `dir` is filled in by vkv
                    wal_sync: match vars.wal_sync_ms {
                        0 => WalSync::Always,
                        ms => WalSync::Interval(Duration::from_millis(ms)),
                    },
                    ..RaftConfig::default()
                },
                members: map,
                initialize,
                transport: RaftTransport::Net { endpoint, listen },
            });
        }
        if let Some(listen) = &vars.mm_listen {
            let mut by_region: BTreeMap<String, Vec<(String, SocketAddr)>> = BTreeMap::new();
            for (region, name, addr, _) in &peers {
                by_region
                    .entry(region.clone())
                    .or_default()
                    .push((name.clone(), *addr));
            }
            builder = builder.keep_deleted(true).mm(MmSetup {
                // The peers know this region by its name (the first field of their `mm_peers`).
                // Without Raft, vkv would otherwise announce the `node_id`, and the peers close
                // the link with "peer name mismatch". With Raft, vkv uses the region anyway.
                config: MmConfig {
                    node: cluster_id.to_string(),
                    ..MmConfig::default()
                },
                endpoint: endpoint.clone().expect("checked by the config"),
                listen: parse_addr(listen)?,
                peers: by_region
                    .into_iter()
                    .map(|(name, members)| PeerAddr { name, members })
                    .collect(),
            });
        }

        let node = builder.start().await.map_err(|e| {
            ErrorResponse::new(ErrorResponseType::Connection, format!("vkv start: {e}"))
        })?;
        for cache in super::ALL_CACHES {
            node.namespace(cache.str_key(), scope_of(cache));
        }

        let (tx, events_rx) = flume::unbounded();
        let mut sub = node.subscribe();
        tokio::spawn(async move {
            loop {
                match sub.recv().await {
                    Ok(ev) => {
                        if tx.send(ev.payload.to_vec()).is_err() {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        warn!(skipped = n, "vkv events listener lagged");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });

        info!(
            node = node_id,
            cluster = cluster_id,
            raft,
            "vkv cache backend started"
        );
        Ok(Self {
            node,
            events_rx,
            raft,
        })
    }

    /// The node, e.g. for its status and health.
    pub fn node(&self) -> &Arc<Node> {
        &self.node
    }

    fn value_key(cache: Cache, key: &str) -> String {
        format!("{}v:{key}", cache.str_key())
    }

    fn counter_key(cache: Cache, key: &str) -> String {
        format!("{}c:{key}", cache.str_key())
    }
}

impl KVCache for VkvCache {
    async fn raw_get(&self, cache: Cache, key: String) -> Result<Option<Vec<u8>>, ErrorResponse> {
        Ok(self
            .node
            .get(Self::value_key(cache, &key).as_bytes())
            .await
            .map_err(vkv_err)?
            .map(|b| b.to_vec()))
    }

    async fn raw_put(
        &self,
        cache: Cache,
        key: Cow<'static, str>,
        value: Vec<u8>,
        ttl: Option<i64>,
    ) -> Result<(), ErrorResponse> {
        let key = Self::value_key(cache, &key);
        let opts = match ttl {
            // a value that expires right away is not stored, and no older one may survive
            Some(t) if t <= 0 => {
                self.node.del(&[key]).await.map_err(vkv_err)?;
                return Ok(());
            }
            // vkv rejects `EX` values that overflow in milliseconds, e.g. the `i64::MAX` the
            // login delay uses for "forever"; cap like the Redis backend (~68 years)
            Some(t) => SetOpts::new().ex(t.min(i64::from(i32::MAX))),
            None => SetOpts::new(),
        };
        self.node.set(key, value, opts).await.map_err(vkv_err)?;
        Ok(())
    }

    async fn raw_get_remove(
        &self,
        cache: Cache,
        key: Cow<'static, str>,
    ) -> Result<Option<Vec<u8>>, ErrorResponse> {
        Ok(self
            .node
            .get_del(Self::value_key(cache, &key))
            .await
            .map_err(vkv_err)?
            .map(|b| b.to_vec()))
    }

    async fn raw_delete(&self, cache: Cache, key: Cow<'static, str>) -> Result<(), ErrorResponse> {
        self.node
            .del(&[Self::value_key(cache, &key)])
            .await
            .map_err(vkv_err)?;
        Ok(())
    }

    async fn raw_counter_get(
        &self,
        cache: Cache,
        key: Cow<'static, str>,
    ) -> Result<Option<i64>, ErrorResponse> {
        let Some(v) = self
            .node
            .get(Self::counter_key(cache, &key).as_bytes())
            .await
            .map_err(vkv_err)?
        else {
            return Ok(None);
        };
        std::str::from_utf8(&v)
            .ok()
            .and_then(|s| s.parse().ok())
            .map(Some)
            .ok_or_else(|| {
                ErrorResponse::new(
                    ErrorResponseType::Database,
                    "vkv: counter is not an integer",
                )
            })
    }

    async fn raw_counter_add(
        &self,
        cache: Cache,
        key: Cow<'static, str>,
        value: i64,
    ) -> Result<i64, ErrorResponse> {
        self.node
            .incr_by(Self::counter_key(cache, &key), value)
            .await
            .map_err(vkv_err)
    }

    async fn raw_counter_del(
        &self,
        cache: Cache,
        key: Cow<'static, str>,
    ) -> Result<(), ErrorResponse> {
        self.node
            .del(&[Self::counter_key(cache, &key)])
            .await
            .map_err(vkv_err)?;
        Ok(())
    }

    async fn clear_cache(&self, cache: Cache) -> Result<(), ErrorResponse> {
        self.node
            .del_prefix(format!("{}v:", cache.str_key()))
            .await
            .map_err(vkv_err)?;
        Ok(())
    }

    async fn clear_cache_all(&self) -> Result<(), ErrorResponse> {
        for cache in super::ALL_CACHES {
            self.node
                .del_prefix(cache.str_key().to_string())
                .await
                .map_err(vkv_err)?;
        }
        Ok(())
    }

    /// `Unhealthy` (e.g. no Raft quorum) is an error, `Degraded` only a warning.
    async fn is_healthy_cache(&self) -> Result<(), ErrorResponse> {
        let health = self.node.health();
        match health.status {
            vkv::Status::Healthy => Ok(()),
            vkv::Status::Degraded => {
                let bad: Vec<_> = health
                    .checks
                    .iter()
                    .filter(|c| c.status != vkv::Status::Healthy)
                    .map(|c| format!("{}: {}", c.name, c.detail))
                    .collect();
                warn!(?bad, "vkv cache degraded");
                Ok(())
            }
            vkv::Status::Unhealthy => {
                let bad: Vec<_> = health
                    .checks
                    .iter()
                    .filter(|c| c.status == vkv::Status::Unhealthy)
                    .map(|c| format!("{}: {}", c.name, c.detail))
                    .collect();
                Err(ErrorResponse::new(
                    ErrorResponseType::Connection,
                    format!("vkv cache unhealthy: {}", bad.join(", ")),
                ))
            }
        }
    }

    async fn get_snapshot<V: DecodeValue>(
        &self,
        cache: Cache,
    ) -> Result<BTreeMap<String, V>, ErrorResponse> {
        let prefix = Self::value_key(cache, "");
        let mut out = BTreeMap::new();
        for (k, v) in self.node.scan_prefix(prefix.as_bytes()) {
            let Ok(k) = std::str::from_utf8(&k[prefix.len()..]) else {
                continue;
            };
            if let Ok(v) = super::decode(&v) {
                out.insert(k.to_string(), v);
            }
        }
        Ok(out)
    }
}

/// Events are JSON, like with the Redis backend.
impl ClusterBus for VkvCache {
    async fn notify<P: EncodeValue>(&self, payload: &P) -> Result<(), ErrorResponse> {
        let json = serde_json::to_vec(payload)?;
        self.node
            .publish(Scope::Cluster, json)
            .await
            .map_err(vkv_err)?;
        Ok(())
    }

    async fn listen<T: DecodeValue>(&self) -> Result<T, ErrorResponse> {
        loop {
            let bytes = self.events_rx.recv_async().await.map_err(|_| {
                ErrorResponse::new(
                    ErrorResponseType::Internal,
                    "The vkv events listener stopped",
                )
            })?;
            match serde_json::from_slice(&bytes) {
                Ok(v) => return Ok(v),
                Err(err) => error!(?err, "Skipping an undecodable vkv event"),
            }
        }
    }

    fn is_leader(&self) -> impl Future<Output = bool> + Send {
        std::future::ready(self.node.is_leader())
    }

    async fn leader_info(&self) -> Result<LeaderInfo, ErrorResponse> {
        let info = self.node.leader_info();
        Ok(LeaderInfo {
            this_node: info.this_node,
            leader: info.leader,
        })
    }

    // `release_leader`: the default no-op, the node hands over the Raft leadership when it stops
    // in `shutdown`, which follows right after.

    /// Stops the node: Raft hands over the leadership, and a snapshot is saved if configured.
    async fn shutdown(&self) -> Result<(), ErrorResponse> {
        self.node.shutdown();
        Ok(())
    }

    /// The aggregated status: every member of the region, and the peer regions.
    async fn cache_status(&self) -> Option<serde_json::Value> {
        serde_json::to_value(self.node.cluster_status().await).ok()
    }

    /// With Raft: waits until this member has applied everything the leader committed.
    async fn wait_for_cluster_sync_timeout(&self, timeout: Duration) -> Result<(), ErrorResponse> {
        if !self.raft {
            return Ok(());
        }
        let deadline = Instant::now() + timeout;
        loop {
            match self.node.read_barrier().await {
                Ok(()) => return Ok(()),
                Err(e) if Instant::now() >= deadline => return Err(vkv_err(e)),
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    fn parse(section: &str) -> VkvConfig {
        VkvConfig::parse(toml::from_str(section).unwrap())
    }

    #[test]
    fn debug_hides_the_keys() {
        let c = parse("private_key = 'secret-key'\npsk = 'secret-psk'");
        let out = format!("{c:?}");
        assert!(!out.contains("secret"), "{out}");
        assert!(out.contains("<redacted>"), "{out}");
    }

    #[cfg(unix)]
    #[test]
    fn private_dir_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let base = std::env::temp_dir().join(format!("rauthy-vkv-dir-{}", std::process::id()));
        let dir = base.join("vkv");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        private_dir(&dir).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        std::fs::remove_dir_all(&base).unwrap();
        assert_eq!(mode, 0o700);
    }

    #[test]
    fn config_parses_with_defaults() {
        let c = parse("");
        assert_eq!(c.node_id, None);
        assert!(c.raft_id.is_none() && c.mm_listen.is_none());
        assert!(!c.persist);
        assert_eq!(c.wal_sync_ms, 200);
        assert_eq!(c.max_memory, 0);
        assert_eq!(c.name(), "vkv");
        assert!(c.supports_multi_region());
    }

    #[test]
    fn config_parses_raft() {
        let c = parse(
            r"
node_id = 'r1-0'
private_key = 'k'
raft_id = 1
raft_listen = '0.0.0.0:8210'
raft_members = ['1 r1-0 127.0.0.1:8210 pk']
persist = true
wal_sync_ms = 0
",
        );
        assert_eq!(c.raft_id, Some(1));
        assert!(c.persist);
        assert_eq!(c.wal_sync_ms, 0);
    }

    /// The node role is generic now, in `[cluster]`.
    #[test]
    #[should_panic(expected = "Unknown data in section: 'cluster.vkv'")]
    fn config_rejects_the_node_role() {
        parse("primary_node = true");
    }

    #[test]
    #[should_panic(expected = "`cluster.vkv.raft_id` and `cluster.vkv.raft_members` must be set")]
    fn config_raft_id_needs_members() {
        parse("private_key = 'k'\nraft_id = 1\nraft_listen = '0.0.0.0:8210'");
    }

    #[test]
    #[should_panic(expected = "`cluster.vkv.private_key` is required")]
    fn config_mm_needs_private_key() {
        parse("mm_listen = '0.0.0.0:8220'\nmm_peers = ['r2 r2-0 127.0.0.1:8220 pk']");
    }

    #[test]
    #[should_panic(expected = "Unknown data in section: 'cluster.vkv'")]
    fn config_rejects_unknown_keys() {
        parse("raft_port = 8210");
    }

    #[test]
    #[should_panic(expected = "requires `multi_region.region`")]
    fn config_mm_needs_region() {
        let c = parse(
            "private_key = 'k'\nmm_listen = '0.0.0.0:8220'\nmm_peers = ['r2 r2-0 127.0.0.1:8220 pk']",
        );
        let mut vars = Vars::default();
        vars.database.hiqlite = false;
        c.validate(&vars);
    }

    #[test]
    #[should_panic(expected = "only supported with Postgres")]
    fn config_needs_postgres() {
        parse("").validate(&Vars::default());
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Event {
        n: u32,
    }

    fn free_addr() -> String {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string()
    }

    async fn standalone() -> VkvCache {
        VkvCache::new(&VkvConfig::default(), "rauthy", "/nonexistent")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn kv_counters_snapshot_and_clear() {
        let c = standalone().await;
        c.raw_put(Cache::Session, "s1".into(), b"one".to_vec(), None)
            .await
            .unwrap();
        c.raw_put(Cache::Session, "s2".into(), b"two".to_vec(), Some(60))
            .await
            .unwrap();
        assert_eq!(
            c.raw_get(Cache::Session, "s1".into()).await.unwrap(),
            Some(b"one".to_vec())
        );
        // an expired put removes an older value
        c.raw_put(Cache::Session, "s1".into(), b"x".to_vec(), Some(0))
            .await
            .unwrap();
        assert_eq!(c.raw_get(Cache::Session, "s1".into()).await.unwrap(), None);
        // a TTL beyond what vkv accepts is capped, not rejected
        c.raw_put(Cache::App, "forever".into(), b"f".to_vec(), Some(i64::MAX))
            .await
            .unwrap();
        assert_eq!(
            c.raw_get(Cache::App, "forever".into()).await.unwrap(),
            Some(b"f".to_vec())
        );
        // single use
        c.raw_put(Cache::AuthCode, "code".into(), b"c".to_vec(), Some(60))
            .await
            .unwrap();
        assert_eq!(
            c.raw_get_remove(Cache::AuthCode, "code".into())
                .await
                .unwrap(),
            Some(b"c".to_vec())
        );
        assert_eq!(
            c.raw_get_remove(Cache::AuthCode, "code".into())
                .await
                .unwrap(),
            None
        );
        // counters
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip".into())
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            c.raw_counter_add(Cache::IpBlacklist, "ip".into(), 3)
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            c.raw_counter_add(Cache::IpBlacklist, "ip".into(), -1)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip".into())
                .await
                .unwrap(),
            Some(2)
        );
        // snapshot decodes the typed values
        let v = super::super::encode(&("typed", 7u32)).unwrap();
        c.raw_put(Cache::User, "u1".into(), v, None).await.unwrap();
        let snap: BTreeMap<String, (String, u32)> = c.get_snapshot(Cache::User).await.unwrap();
        assert_eq!(snap.get("u1"), Some(&("typed".to_string(), 7)));
        // clear_cache keeps the counters, clear_cache_all removes everything
        c.raw_put(Cache::IpBlacklist, "v".into(), b"1".to_vec(), None)
            .await
            .unwrap();
        c.clear_cache(Cache::IpBlacklist).await.unwrap();
        assert_eq!(
            c.raw_get(Cache::IpBlacklist, "v".into()).await.unwrap(),
            None
        );
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip".into())
                .await
                .unwrap(),
            Some(2)
        );
        c.clear_cache_all().await.unwrap();
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip".into())
                .await
                .unwrap(),
            None
        );
        assert_eq!(c.raw_get(Cache::Session, "s2".into()).await.unwrap(), None);
        c.is_healthy_cache().await.unwrap();
        assert!(c.is_leader().await);
    }

    #[tokio::test]
    async fn scopes_per_cache() {
        let c = standalone().await;
        for cache in super::super::ALL_CACHES {
            assert_eq!(
                c.node.scope_of(VkvCache::value_key(cache, "k").as_bytes()),
                scope_of(cache),
                "{cache:?}"
            );
        }
        assert_eq!(scope_of(Cache::Html), Scope::Node);
        assert_eq!(scope_of(Cache::AuthCode), Scope::Cluster);
        assert_eq!(scope_of(Cache::Session), Scope::Global);
    }

    #[tokio::test]
    async fn events_roundtrip() {
        let c = standalone().await;
        for n in 0..5 {
            c.notify(&Event { n }).await.unwrap();
        }
        for n in 0..5 {
            assert_eq!(c.listen::<Event>().await.unwrap(), Event { n });
        }
    }

    /// Two regions with multi-master and without Raft, where `node_id` differs from the region,
    /// like `r1-0` in `r1`: the link comes up and global values replicate both ways.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mm_two_regions_without_raft() {
        let keys: Vec<PrivateKey> = (0..2).map(|_| PrivateKey::generate()).collect();
        let addrs: Vec<String> = (0..2).map(|_| free_addr()).collect();
        let mut nodes = Vec::new();
        for i in 0..2 {
            let j = 1 - i;
            let vars = VkvConfig {
                node_id: Some(format!("r{i}-0")),
                private_key: Some(keys[i].to_base64()),
                mm_listen: Some(addrs[i].clone()),
                mm_peers: vec![format!(
                    "r{j} r{j}-0 {} {}",
                    addrs[j],
                    keys[j].public_key().to_base64()
                )],
                ..VkvConfig::default()
            };
            let region = format!("r{i}");
            nodes.push(VkvCache::new(&vars, &region, "/nonexistent").await.unwrap());
        }

        nodes[0]
            .raw_put(Cache::Session, "from-r0".into(), b"a".to_vec(), None)
            .await
            .unwrap();
        nodes[1]
            .raw_put(Cache::Session, "from-r1".into(), b"b".to_vec(), None)
            .await
            .unwrap();
        let replicated = || async {
            nodes[1]
                .raw_get(Cache::Session, "from-r0".into())
                .await
                .unwrap()
                .is_some()
                && nodes[0]
                    .raw_get(Cache::Session, "from-r1".into())
                    .await
                    .unwrap()
                    .is_some()
        };
        for _ in 0..100 {
            if replicated().await {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(replicated().await, "values replicate between the regions");
    }

    /// Three nodes of one region with Raft over the Noise transport: one leader, data and events
    /// reach every node, and the leader moves when it stops.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn raft_region_of_three() {
        let keys: Vec<PrivateKey> = (0..3).map(|_| PrivateKey::generate()).collect();
        let addrs: Vec<String> = (0..3).map(|_| free_addr()).collect();
        let members: Vec<String> = (0..3)
            .map(|i| {
                format!(
                    "{} rauthy-{i} {} {}",
                    i + 1,
                    addrs[i],
                    keys[i].public_key().to_base64()
                )
            })
            .collect();
        let mut nodes = Vec::new();
        for i in 0..3 {
            let vars = VkvConfig {
                node_id: Some(format!("rauthy-{i}")),
                private_key: Some(keys[i].to_base64()),
                raft_id: Some(i as u64 + 1),
                raft_listen: Some(addrs[i].clone()),
                raft_members: members.clone(),
                ..VkvConfig::default()
            };
            nodes.push(VkvCache::new(&vars, "eu", "/nonexistent").await.unwrap());
        }
        let leaders = || async {
            let mut n = 0;
            for c in &nodes {
                n += usize::from(c.is_leader().await);
            }
            n
        };
        for _ in 0..200 {
            if leaders().await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(leaders().await, 1, "exactly one leader");

        // writes on any node, strictly consistent reads on every node
        nodes[2]
            .raw_put(Cache::Session, "s".into(), b"v".to_vec(), None)
            .await
            .unwrap();
        nodes[1]
            .raw_counter_add(Cache::IpRateLimit, "ip".into(), 5)
            .await
            .unwrap();
        for c in &nodes {
            c.wait_for_cluster_sync_timeout(Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(
                c.raw_get(Cache::Session, "s".into()).await.unwrap(),
                Some(b"v".to_vec())
            );
            assert_eq!(
                c.raw_counter_get(Cache::IpRateLimit, "ip".into())
                    .await
                    .unwrap(),
                Some(5)
            );
        }
        // a single-use value can be redeemed only once in the region
        nodes[0]
            .raw_put(Cache::AuthCode, "code".into(), b"c".to_vec(), Some(60))
            .await
            .unwrap();
        let mut redeemed = 0;
        for c in &nodes {
            redeemed += usize::from(
                c.raw_get_remove(Cache::AuthCode, "code".into())
                    .await
                    .unwrap()
                    .is_some(),
            );
        }
        assert_eq!(redeemed, 1);

        // events from one node reach all, in order
        nodes[0].notify(&Event { n: 1 }).await.unwrap();
        nodes[2].notify(&Event { n: 2 }).await.unwrap();
        for c in &nodes {
            assert_eq!(c.listen::<Event>().await.unwrap(), Event { n: 1 });
            assert_eq!(c.listen::<Event>().await.unwrap(), Event { n: 2 });
            c.is_healthy_cache().await.unwrap();
            let info = c.leader_info().await.unwrap();
            assert!(info.leader.is_some());
        }

        // the leader goes away: another node takes over
        let mut old = None;
        for (i, c) in nodes.iter().enumerate() {
            if c.is_leader().await {
                old = Some(i);
            }
        }
        let old = old.unwrap();
        nodes[old].shutdown().await.unwrap();
        let mut moved = false;
        for _ in 0..200 {
            let mut n = 0;
            for (i, c) in nodes.iter().enumerate() {
                if i != old && c.is_leader().await {
                    n += 1;
                }
            }
            if n == 1 {
                moved = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(moved, "a new leader took over");
        let other = (old + 1) % 3;
        nodes[other]
            .raw_put(Cache::Session, "after".into(), b"x".to_vec(), None)
            .await
            .unwrap();
    }
}
