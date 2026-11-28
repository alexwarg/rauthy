//! The embedded vkv cache backend: an in-process keyspace, optionally with Raft inside the
//! region (strict consistency, like one Valkey per region) and multi-master between regions
//! (eventual, like the Valkey multi-master replication).
//!
//! Keys are `{code}v:{key}` for values and
//! `{code}c:{key}` for counters. Each cache is two vkv-typed tables under these prefixes: a
//! value table with UTF-8 keys and opaque values (the bincode bytes of `CacheClient`), and a
//! counter table. Each cache code gets a data scope:
//!
//! - `Node` (never replicated): rendered HTML, remote JWKS, theme timestamps
//! - `Cluster` (this region only): short-lived values only checked where they were issued (PoW,
//!   DPoP nonces, IP rate limits)
//! - `Global` (all regions): everything else, e.g. sessions, users, clients, auth codes, the IP
//!   blacklist
//!
//! Events go through Raft as `Cluster` events, so every node of the region gets them in the
//! same order. The leader is the Raft leader (by quorum lease); without Raft, every node leads.

use super::{
    BackendConfig, CacheClient, CacheKey, ClusterBus, DecodeValue, EncodeValue, KVCache, StartCtx,
};
use crate::cache::Cache;
use crate::rauthy_config::{Vars, check_table_empty, t_bool, t_i64, t_str, t_str_vec};
use crate::shutdown;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use rauthy_error::{ErrorResponse, ErrorResponseType};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};
use vkv::mm::{MmConfig, PeerAddr};
use vkv::net::{Endpoint, NetConfig, PeerConfig, PrivateKey, Psk, PublicKey};
#[cfg(feature = "cache_be_vkv_raft")]
use vkv::raft::{RaftConfig, WalSync};
use vkv::{Eviction, MmSetup, Node, PersistConfig, ReadConsistency, Scope, SetOpts};
#[cfg(feature = "cache_be_vkv_raft")]
use vkv::{Member, RaftSetup, RaftTransport};
use vkv_typed::{Checked, NodeCounters, NodeTable, Opaque, TypedExt, Utf8};

#[expect(clippy::needless_pass_by_value, reason = "used as `.map_err(vkv_err)`")]
fn vkv_err(err: vkv::Error) -> ErrorResponse {
    let typ = match err {
        vkv::Error::NoQuorum | vkv::Error::Timeout => ErrorResponseType::Connection,
        vkv::Error::Unsupported(_) => ErrorResponseType::Internal,
        vkv::Error::Value(_) => ErrorResponseType::Database,
    };
    ErrorResponse::new(typ, format!("vkv error: {err}"))
}

fn typed_err(err: vkv_typed::Error) -> ErrorResponse {
    match err {
        vkv_typed::Error::Node(e) => vkv_err(e),
        e => ErrorResponse::new(ErrorResponseType::Database, format!("vkv error: {e}")),
    }
}

fn config_err(msg: impl std::fmt::Display) -> ErrorResponse {
    ErrorResponse::new(ErrorResponseType::Internal, format!("vkv config: {msg}"))
}

/// `[cache.vkv]`, see the HA docs.
#[derive(Default)]
pub struct VkvConfig {
    /// This node's name, unique across all regions. Default: the hostname.
    pub node_id: Option<String>,
    /// This node's Noise private key (base64, `vkv-cli genkey`). Needed with more than one node.
    pub private_key: Option<String>,
    /// Optional pre-shared key (base64, `vkv-cli genpsk`), the same on all nodes.
    pub psk: Option<String>,
    /// Every node of all regions, each once, the same list on every node. Empty: a single node.
    pub nodes: Vec<NodeEntry>,
    /// Where this node listens for the other members of its region (Raft). Default:
    /// `0.0.0.0:<its raft port>`.
    pub raft_listen: Option<String>,
    /// Where this node listens for the other regions (multi-master). Default:
    /// `0.0.0.0:<its mm port>`.
    pub mm_listen: Option<String>,
    /// Snapshots and the Raft WAL in `<cache.data_dir>/vkv`.
    pub persist: bool,
    /// With `persist` and Raft: fsync the WAL every this many ms instead of on every append,
    /// `0` = on every append.
    pub wal_sync_ms: u64,
    /// Memory limit in bytes, `0` = unlimited (evicting least recently used keys above it).
    pub max_memory: u64,
}

/// One entry of `nodes`: `"<region> <raft id> <name> <host>[:<raft port>[/<mm port>]] <public
/// key>"`. The ports default to `raft_port` and `mm_port`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeEntry {
    pub region: String,
    /// Unique inside the region.
    pub raft_id: u64,
    /// Unique across all regions, `node_id` of that node.
    pub name: String,
    pub host: String,
    pub raft_port: u16,
    pub mm_port: u16,
    /// base64, decoded at startup
    pub public_key: String,
}

impl NodeEntry {
    /// Panics on an invalid entry, like the rest of the config.
    fn parse(line: &str, raft_port: u16, mm_port: u16) -> Self {
        let p = "cache.vkv.nodes";
        let parts: Vec<&str> = line.split_whitespace().collect();
        let [region, raft_id, name, addr, public_key] = parts[..] else {
            panic!(
                "`{p}` entries are `<region> <raft id> <name> <host>[:<raft port>[/<mm port>]] \
                <public key>`, got `{line}`"
            );
        };
        let raft_id = raft_id
            .parse::<u64>()
            .ok()
            .filter(|id| *id > 0)
            .unwrap_or_else(|| panic!("`{p}`: the raft id of `{name}` must be a positive number"));
        let port = |s: &str| {
            s.parse::<u16>()
                .unwrap_or_else(|_| panic!("`{p}`: invalid port `{s}` for `{name}`"))
        };
        let (addr, mm) = match addr.rsplit_once('/') {
            Some((a, m)) => (a, Some(port(m))),
            None => (addr, None),
        };
        let (host, raft) = if let Some(rest) = addr.strip_prefix('[') {
            // `[<ipv6>]` or `[<ipv6>]:<port>`
            let (host, after) = rest
                .split_once(']')
                .unwrap_or_else(|| panic!("`{p}`: invalid host `{addr}` for `{name}`"));
            (host, after.strip_prefix(':').map(port))
        } else {
            match addr.split_once(':') {
                Some((host, raft)) if !raft.contains(':') => (host, Some(port(raft))),
                // a bare IPv6 address
                _ => (addr, None),
            }
        };
        Self {
            region: region.to_string(),
            raft_id,
            name: name.to_string(),
            host: host.to_string(),
            raft_port: raft.unwrap_or(raft_port),
            mm_port: mm.unwrap_or(mm_port),
            public_key: public_key.to_string(),
        }
    }

    fn key(&self) -> Result<PublicKey, ErrorResponse> {
        PublicKey::from_base64(&self.public_key)
            .map_err(|e| config_err(format!("the public key of `{}`: {e}", self.name)))
    }
}

/// Hides `private_key` and `psk`.
impl std::fmt::Debug for VkvConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("VkvConfig")
            .field("node_id", &self.node_id)
            .field("private_key", &redact(&self.private_key))
            .field("psk", &redact(&self.psk))
            .field("nodes", &self.nodes)
            .field("raft_listen", &self.raft_listen)
            .field("mm_listen", &self.mm_listen)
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

/// `cache.backend = "vkv"`, also the name of its `[cache.vkv]` section and its feature
/// `cache_be_vkv`.
pub(crate) const NAME: &str = "vkv";

/// `[cache.vkv]`, see [`VkvConfig::parse`].
pub(crate) fn parse_config(section: toml::Table) -> Box<dyn BackendConfig> {
    Box::new(VkvConfig::parse(section))
}

impl VkvConfig {
    fn parse(mut t: toml::Table) -> Self {
        let p = "cache.vkv";
        let port = |t: &mut toml::Table, key: &str, env: &str, default: u16| {
            t_i64(t, p, key, env).map_or(default, |v| {
                u16::try_from(v).unwrap_or_else(|_| panic!("`{p}.{key}` must be a port"))
            })
        };
        let raft_port = port(&mut t, "raft_port", "VKV_RAFT_PORT", 8210);
        let mm_port = port(&mut t, "mm_port", "VKV_MM_PORT", 8220);
        let v = Self {
            node_id: t_str(&mut t, p, "node_id", "VKV_NODE_ID"),
            private_key: t_str(&mut t, p, "private_key", "VKV_PRIVATE_KEY"),
            psk: t_str(&mut t, p, "psk", "VKV_PSK"),
            nodes: t_str_vec(&mut t, p, "nodes", "VKV_NODES")
                .unwrap_or_default()
                .iter()
                .map(|l| NodeEntry::parse(l, raft_port, mm_port))
                .collect(),
            raft_listen: t_str(&mut t, p, "raft_listen", "VKV_RAFT_LISTEN"),
            mm_listen: t_str(&mut t, p, "mm_listen", "VKV_MM_LISTEN"),
            persist: t_bool(&mut t, p, "persist", "VKV_PERSIST").unwrap_or(false),
            wal_sync_ms: t_i64(&mut t, p, "wal_sync_ms", "VKV_WAL_SYNC_MS").map_or(200, |ms| {
                u64::try_from(ms)
                    .unwrap_or_else(|_| panic!("`{p}.wal_sync_ms` must not be negative"))
            }),
            max_memory: t_i64(&mut t, p, "max_memory", "VKV_MAX_MEMORY")
                .map_or(0, |m| u64::try_from(m).unwrap_or(0)),
        };
        check_table_empty(&t, p);

        for (i, n) in v.nodes.iter().enumerate() {
            for o in &v.nodes[..i] {
                if o.name == n.name {
                    panic!("`{p}.nodes`: `{}` is listed twice", n.name);
                }
                if o.region == n.region && o.raft_id == n.raft_id {
                    panic!(
                        "`{p}.nodes`: `{}` and `{}` have the same raft id in region `{}`",
                        o.name, n.name, n.region
                    );
                }
            }
        }
        if !v.nodes.is_empty() && v.me().is_none() {
            let names = v.nodes.iter().map(|n| n.name.as_str()).collect::<Vec<_>>();
            panic!(
                "this node (`{p}.node_id` = `{}`) is not in `{p}.nodes`: {}",
                v.node_name(),
                names.join(", ")
            );
        }
        if v.nodes.len() > 1 && v.private_key.is_none() {
            panic!("`{p}.private_key` is required with more than one node in `{p}.nodes`");
        }
        v
    }

    /// `node_id`, or the hostname, or `rauthy`.
    fn node_name(&self) -> String {
        self.node_id
            .clone()
            .unwrap_or_else(|| std::env::var("HOSTNAME").unwrap_or_else(|_| "rauthy".to_string()))
    }

    /// This node's entry in `nodes`, `None` for a single node without `nodes`.
    fn me(&self) -> Option<&NodeEntry> {
        let name = self.node_name();
        self.nodes.iter().find(|n| n.name == name)
    }

    /// The nodes of this node's region, this one included.
    fn region_members(&self) -> impl Iterator<Item = &NodeEntry> {
        let region = self.me().map(|me| me.region.clone());
        self.nodes
            .iter()
            .filter(move |n| Some(&n.region) == region.as_ref())
    }

    /// The nodes of the other regions.
    fn peers(&self) -> impl Iterator<Item = &NodeEntry> {
        let region = self.me().map(|me| me.region.clone());
        self.nodes
            .iter()
            .filter(move |n| Some(&n.region) != region.as_ref())
    }

    /// Raft inside the region: it has more than one node.
    fn raft(&self) -> bool {
        self.region_members().nth(1).is_some()
    }

    /// Multi-master between regions: `nodes` has more than one region.
    fn mm(&self) -> bool {
        self.peers().next().is_some()
    }
}

impl BackendConfig for VkvConfig {
    fn name(&self) -> &'static str {
        NAME
    }

    /// More than one node in `nodes`.
    fn ha_cluster(&self) -> bool {
        self.nodes.len() > 1
    }

    /// In the region whose name sorts first, the node with the lowest raft id. A single node
    /// without `nodes` is always the primary node.
    fn primary_node(&self, _vars: &Vars) -> bool {
        let Some(me) = self.me() else {
            return true;
        };
        let first_region = self.nodes.iter().map(|n| n.region.as_str()).min();
        first_region == Some(me.region.as_str())
            && self.region_members().map(|n| n.raft_id).min() == Some(me.raft_id)
    }

    fn supports_multi_region(&self) -> bool {
        true
    }

    fn validate(&self, vars: &Vars) {
        if vars.database.hiqlite {
            panic!(
                "`cache.backend = vkv` is only supported with Postgres \
                (`database.hiqlite = false`)"
            );
        }
        #[cfg(not(feature = "cache_be_vkv_raft"))]
        if self.raft() {
            panic!(
                "more than one node of a region in `cache.vkv.nodes` (Raft inside the region) \
                needs a Rauthy build with the `cache_be_vkv_raft` feature"
            );
        }
        if self.mm() {
            let region = self.me().map(|me| me.region.as_str());
            if vars.multi_region.region.as_deref() != region {
                panic!(
                    "more than one region in `cache.vkv.nodes` (multi-master between regions) \
                    requires `multi_region.region` = `{}`, the region of this node's entry",
                    region.unwrap_or_default()
                );
            }
        }
    }

    fn start<'a>(
        &'a self,
        ctx: &'a StartCtx<'a>,
    ) -> BoxFuture<'a, Result<CacheClient, ErrorResponse>> {
        Box::pin(async move {
            info!("Using the embedded vkv cache backend");
            let cluster_id = ctx.region.unwrap_or("rauthy");
            let cache = Backend::new(self, cluster_id, ctx.data_dir).await?;
            let node = cache.node().clone();
            // Raft hands over the leadership, and a snapshot is saved if configured
            shutdown::register(NAME, move || async move {
                node.shutdown();
                Ok(())
            });
            Ok(CacheClient::Vkv(cache))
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

/// Resolves `host:port` of another node.
fn resolve(host: &str, port: u16) -> Result<SocketAddr, ErrorResponse> {
    std::net::ToSocketAddrs::to_socket_addrs(&(host, port))
        .map_err(|e| config_err(format!("`{host}:{port}`: {e}")))?
        .next()
        .ok_or_else(|| config_err(format!("`{host}:{port}` does not resolve")))
}
fn parse_addr(addr: &str) -> Result<SocketAddr, ErrorResponse> {
    addr.parse()
        .map_err(|e| config_err(format!("`{addr}`: {e}")))
}

/// The table prefix of a cache, `{code}{kind}:`: 4 bytes, since every code has 2 characters
/// (no prefix is a prefix of another, see [`Cache::str_key`]). Kept on the stack.
fn prefix(cache: Cache, kind: u8) -> [u8; 4] {
    let code = cache.str_key().as_bytes();
    [code[0], code[1], kind, b':']
}

const VALUES: u8 = b'v';
const COUNTERS: u8 = b'c';

/// The bytes of a value a write gave back. `Opaque` accepts any bytes, so there is no mismatch,
/// and if there were one, it keeps the bytes.
fn checked_bytes(c: Checked<Opaque>) -> Bytes {
    match c {
        Ok(t) => Bytes::from(t.into_val()),
        Err(m) => Bytes::from(m.val),
    }
}

pub struct Backend {
    node: Arc<Node>,
    events_rx: flume::Receiver<Bytes>,
    raft: bool,
}

impl Backend {
    /// Starts the node. `cluster_id` is the region (`multi_region.region`) or `rauthy`.
    pub async fn new(
        vars: &VkvConfig,
        cluster_id: &str,
        data_dir: &str,
    ) -> Result<Self, ErrorResponse> {
        let node_id = vars.node_name();
        // Reads use this node's own copy, like Hiqlite's cache: a cache hit never waits for a
        // quorum, a value written on another node is seen once it is replicated (milliseconds),
        // and a miss falls back to the database. `GETDEL` and counter increments are writes, so
        // they stay atomic in the region.
        let mut builder = Node::builder()
            .node_id(node_id.clone())
            .cluster_id(cluster_id)
            .read_consistency(ReadConsistency::Local);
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
        let endpoint = match &vars.private_key {
            Some(key) => {
                let key = PrivateKey::from_base64(key)
                    .map_err(|e| config_err(format!("private_key: {e}")))?;
                if let Some(me) = vars.me()
                    && me.key()? != key.public_key()
                {
                    return Err(config_err(format!(
                        "`private_key` does not match the public key of `{}` in `nodes`",
                        me.name
                    )));
                }
                let psk = vars
                    .psk
                    .as_deref()
                    .map(Psk::from_base64)
                    .transpose()
                    .map_err(|e| config_err(format!("psk: {e}")))?;
                let allow = vars
                    .nodes
                    .iter()
                    .filter(|n| n.name != node_id)
                    .map(|n| Ok(PeerConfig::new(n.name.clone(), n.key()?)))
                    .collect::<Result<Vec<_>, ErrorResponse>>()?;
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

        let raft = vars.raft();
        #[cfg(not(feature = "cache_be_vkv_raft"))]
        if raft {
            return Err(config_err(
                "more than one node of a region (Raft inside the region) needs the \
                `cache_be_vkv_raft` feature",
            ));
        }
        #[cfg(feature = "cache_be_vkv_raft")]
        if raft {
            let me = vars.me().expect("checked by the config");
            let id = me.raft_id;
            let endpoint = endpoint.clone().expect("checked by the config");
            let listen = match &vars.raft_listen {
                Some(addr) => parse_addr(addr)?,
                None => SocketAddr::from(([0, 0, 0, 0], me.raft_port)),
            };
            let mut map = BTreeMap::new();
            for n in vars.region_members() {
                map.insert(
                    n.raft_id,
                    Member {
                        name: n.name.clone(),
                        addr: resolve(&n.host, n.raft_port)?.to_string(),
                    },
                );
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
        if vars.mm() {
            let me = vars.me().expect("checked by the config");
            let listen = match &vars.mm_listen {
                Some(addr) => parse_addr(addr)?,
                None => SocketAddr::from(([0, 0, 0, 0], me.mm_port)),
            };
            let mut by_region: BTreeMap<String, Vec<(String, SocketAddr)>> = BTreeMap::new();
            for n in vars.peers() {
                by_region
                    .entry(n.region.clone())
                    .or_default()
                    .push((n.name.clone(), resolve(&n.host, n.mm_port)?));
            }
            builder = builder.keep_deleted(true).mm(MmSetup {
                // The peers know this region by its name (the first field of its `nodes`).
                // Without Raft, vkv would otherwise announce the `node_id`, and the peers close
                // the link with "peer name mismatch". With Raft, vkv uses the region anyway.
                config: MmConfig {
                    node: cluster_id.to_string(),
                    ..MmConfig::default()
                },
                endpoint: endpoint.clone().expect("checked by the config"),
                listen,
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
                        if tx.send(ev.payload).is_err() {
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
    #[must_use]
    pub fn node(&self) -> &Arc<Node> {
        &self.node
    }

    /// The value table of a cache under `prefix` (from [`prefix`]).
    fn values<'a>(&'a self, prefix: &'a [u8; 4]) -> NodeTable<'a, Utf8, Opaque> {
        self.node.table(prefix)
    }

    /// The counter table of a cache under `prefix` (from [`prefix`]).
    fn counters<'a>(&'a self, prefix: &'a [u8; 4]) -> NodeCounters<'a, Utf8> {
        self.node.counters(prefix)
    }
}

impl KVCache for Backend {
    /// The stored value as `Bytes`, not copied.
    async fn raw_get<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<Option<Bytes>, ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, VALUES);
        Ok(self
            .values(&p)
            .get(key.as_str())
            .await
            .map_err(typed_err)?
            .map(|t| Bytes::from(t.into_val())))
    }

    async fn raw_put<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
        value: Vec<u8>,
        ttl: Option<i64>,
    ) -> Result<(), ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, VALUES);
        let values = self.values(&p);
        let opts = match ttl {
            // a value that expires right away is not stored, and no older one may survive
            Some(t) if t <= 0 => {
                values.del(key.as_str()).await.map_err(typed_err)?;
                return Ok(());
            }
            // vkv rejects `EX` values that overflow in milliseconds, e.g. the `i64::MAX` the
            // login delay uses for "forever"; cap at `i32::MAX` seconds (~68 years)
            Some(t) => SetOpts::new().ex(t.min(i64::from(i32::MAX))),
            None => SetOpts::new(),
        };
        // handed over: a large value (e.g. rendered HTML) is kept as it is, not copied
        values
            .set(key.as_str(), value, opts)
            .await
            .map_err(typed_err)?;
        Ok(())
    }

    async fn raw_get_remove<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<Option<Bytes>, ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, VALUES);
        Ok(self
            .values(&p)
            .get_del(key.as_str())
            .await
            .map_err(typed_err)?
            .map(checked_bytes))
    }

    async fn raw_delete<K: CacheKey>(&self, cache: Cache, key: K) -> Result<(), ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, VALUES);
        self.values(&p).del(key.as_str()).await.map_err(typed_err)?;
        Ok(())
    }

    async fn raw_counter_get<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<Option<i64>, ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, COUNTERS);
        self.counters(&p).get(key.as_str()).await.map_err(typed_err)
    }

    async fn raw_counter_add<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
        value: i64,
    ) -> Result<i64, ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, COUNTERS);
        self.counters(&p)
            .incr_by(key.as_str(), value)
            .await
            .map_err(typed_err)
    }

    async fn raw_counter_del<K: CacheKey>(
        &self,
        cache: Cache,
        key: K,
    ) -> Result<(), ErrorResponse> {
        let key = key.key_str();
        let p = prefix(cache, COUNTERS);
        self.counters(&p)
            .del(key.as_str())
            .await
            .map_err(typed_err)?;
        Ok(())
    }

    async fn clear_cache(&self, cache: Cache) -> Result<(), ErrorResponse> {
        let p = prefix(cache, VALUES);
        self.values(&p).clear().await.map_err(typed_err)?;
        Ok(())
    }

    /// Every key is a cache's: one pass over each keyspace (a prefix delete visits every key),
    /// not one per cache.
    async fn clear_cache_all(&self) -> Result<(), ErrorResponse> {
        self.node.del_prefix("").await.map_err(vkv_err)?;
        Ok(())
    }

    /// `Unhealthy` (e.g. no Raft quorum) is an error, `Degraded` only a warning.
    fn is_healthy_cache(&self) -> impl Future<Output = Result<(), ErrorResponse>> + Send {
        let health = self.node.health();
        std::future::ready(match health.status {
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
        })
    }

    async fn get_snapshot<V: DecodeValue>(
        &self,
        cache: Cache,
    ) -> Result<BTreeMap<String, V>, ErrorResponse> {
        let p = prefix(cache, VALUES);
        // Local reads: a snapshot may be slightly stale, but never waits for a quorum.
        let rows = self
            .values(&p)
            .scan(ReadConsistency::Local)
            .await
            .map_err(typed_err)?;
        // a key that is not UTF-8 or a value that does not decode is skipped
        Ok(rows
            .into_iter()
            .filter_map(Result::ok)
            .filter_map(|(k, v)| Some((k, super::decode(v.view()).ok()?)))
            .collect())
    }
}

/// Events are JSON.
impl ClusterBus for Backend {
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

    fn is_leader(&self) -> bool {
        self.node.is_leader()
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
        assert!(c.nodes.is_empty() && c.raft_listen.is_none() && c.mm_listen.is_none());
        assert!(!c.persist);
        assert_eq!(c.wal_sync_ms, 200);
        assert_eq!(c.max_memory, 0);
        assert_eq!(c.name(), NAME);
        assert!(!c.ha_cluster() && !c.raft() && !c.mm());
        assert!(c.primary_node(&Vars::default()));
        assert!(c.supports_multi_region());
    }

    #[test]
    fn config_parses_a_single_listed_node() {
        let c = parse(
            r"
node_id = 'r1-0'
nodes = ['eu 1 r1-0 rauthy-0.rauthy pk']
persist = true
wal_sync_ms = 0
",
        );
        assert!(c.persist);
        assert_eq!(c.wal_sync_ms, 0);
        // only this node: no Raft, no other regions
        assert!(!c.ha_cluster() && !c.raft() && !c.mm());
        assert!(c.primary_node(&Vars::default()));
    }

    #[test]
    fn config_parses_node_entries() {
        let entry = |l: &str| NodeEntry::parse(l, 8210, 8220);
        let n = entry("eu 1 n0 rauthy-0.rauthy pk");
        assert_eq!(
            n,
            NodeEntry {
                region: "eu".to_string(),
                raft_id: 1,
                name: "n0".to_string(),
                host: "rauthy-0.rauthy".to_string(),
                raft_port: 8210,
                mm_port: 8220,
                public_key: "pk".to_string(),
            }
        );
        let n = entry("eu 2 n1 10.0.0.1:9000 pk");
        assert_eq!(
            (n.host.as_str(), n.raft_port, n.mm_port),
            ("10.0.0.1", 9000, 8220)
        );
        let n = entry("eu 3 n2 10.0.0.2:9000/9100 pk");
        assert_eq!(
            (n.host.as_str(), n.raft_port, n.mm_port),
            ("10.0.0.2", 9000, 9100)
        );
        let n = entry("eu 4 n3 [::1]:9000/9100 pk");
        assert_eq!(
            (n.host.as_str(), n.raft_port, n.mm_port),
            ("::1", 9000, 9100)
        );
        let n = entry("eu 5 n4 ::1 pk");
        assert_eq!((n.host.as_str(), n.raft_port), ("::1", 8210));
    }

    #[test]
    fn config_ports_default_for_all_nodes() {
        let c = parse("node_id = 'n0'\nraft_port = 9000\nmm_port = 9100\nnodes = ['eu 1 n0 h pk']");
        assert_eq!((c.nodes[0].raft_port, c.nodes[0].mm_port), (9000, 9100));
    }

    const REGION: &str = r"
private_key = 'k'
nodes = [
    'eu 1 n0 h0 pk',
    'eu 2 n1 h1 pk',
]
";

    #[test]
    fn config_node_role_with_more_nodes_in_the_region() {
        let c = parse(&format!("node_id = 'n0'\n{REGION}"));
        assert!(c.ha_cluster() && c.raft() && !c.mm());
        assert!(c.primary_node(&Vars::default()));
        let c = parse(&format!("node_id = 'n1'\n{REGION}"));
        assert!(!c.primary_node(&Vars::default()));
    }

    #[test]
    fn config_primary_node_only_in_the_first_region() {
        let nodes = r"
private_key = 'k'
nodes = [
    'us-1 1 r-us-0 h0 pk',
    'eu-1 1 r-eu-0 h1 pk',
]
";
        let c = parse(&format!("node_id = 'r-us-0'\n{nodes}"));
        assert!(c.ha_cluster() && !c.raft() && c.mm());
        assert!(!c.primary_node(&Vars::default()));
        let c = parse(&format!("node_id = 'r-eu-0'\n{nodes}"));
        assert!(c.primary_node(&Vars::default()));
    }

    /// The node role follows from `nodes`.
    #[test]
    #[should_panic(expected = "Unknown data in section: 'cache.vkv'")]
    fn config_rejects_the_node_role() {
        parse("primary_node = true");
    }

    #[test]
    #[should_panic(expected = "is not in `cache.vkv.nodes`: n0, n1")]
    fn config_node_must_be_in_nodes() {
        parse(&format!("node_id = 'n2'\n{REGION}"));
    }

    #[test]
    #[should_panic(expected = "`n0` is listed twice")]
    fn config_rejects_a_node_listed_twice() {
        parse("node_id = 'n0'\nprivate_key = 'k'\nnodes = ['eu 1 n0 h pk', 'us 1 n0 h pk']");
    }

    #[test]
    #[should_panic(expected = "the same raft id in region `eu`")]
    fn config_rejects_a_raft_id_twice_in_a_region() {
        parse("node_id = 'n0'\nprivate_key = 'k'\nnodes = ['eu 1 n0 h pk', 'eu 1 n1 h pk']");
    }

    #[test]
    #[should_panic(expected = "`cache.vkv.private_key` is required")]
    fn config_more_nodes_need_private_key() {
        parse("node_id = 'n0'\nnodes = ['eu 1 n0 h0 pk', 'eu 2 n1 h1 pk']");
    }

    #[test]
    #[should_panic(expected = "entries are `<region> <raft id> <name>")]
    fn config_rejects_a_short_entry() {
        parse("node_id = 'n0'\nnodes = ['1 n0 h0:8210 pk']");
    }

    /// The old per-node Raft and multi-master keys are replaced by `nodes`.
    #[test]
    #[should_panic(expected = "Unknown data in section: 'cache.vkv'")]
    fn config_rejects_unknown_keys() {
        parse("raft_members = []");
    }

    #[test]
    #[should_panic(expected = "requires `multi_region.region` = `eu`")]
    fn config_mm_needs_region() {
        let c =
            parse("node_id = 'n0'\nprivate_key = 'k'\nnodes = ['eu 1 n0 h0 pk', 'us 1 n1 h1 pk']");
        let mut vars = Vars::default();
        vars.database.hiqlite = false;
        c.validate(&vars);
    }

    #[test]
    #[should_panic(expected = "requires `multi_region.region` = `eu`")]
    fn config_mm_needs_its_own_region() {
        let c =
            parse("node_id = 'n0'\nprivate_key = 'k'\nnodes = ['eu 1 n0 h0 pk', 'us 1 n1 h1 pk']");
        let mut vars = Vars::default();
        vars.database.hiqlite = false;
        vars.multi_region.region = Some("us".to_string());
        c.validate(&vars);
    }

    #[cfg(not(feature = "cache_be_vkv_raft"))]
    #[test]
    #[should_panic(expected = "needs a Rauthy build with the `cache_be_vkv_raft` feature")]
    fn config_raft_needs_the_raft_feature() {
        let c = parse(&format!("node_id = 'n0'\n{REGION}"));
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

    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    /// The config of node `name`, with all nodes as `(region, raft id, name, key)` on
    /// `127.0.0.1` with free ports.
    fn cluster_config(nodes: &[(String, u64, String, PrivateKey)]) -> Vec<VkvConfig> {
        let entries: Vec<String> = nodes
            .iter()
            .map(|(region, id, name, key)| {
                format!(
                    "'{region} {id} {name} 127.0.0.1:{}/{} {}'",
                    free_port(),
                    free_port(),
                    key.public_key().to_base64()
                )
            })
            .collect();
        nodes
            .iter()
            .map(|(_, _, name, key)| {
                parse(&format!(
                    "node_id = '{name}'\nprivate_key = '{}'\nnodes = [{}]",
                    key.to_base64(),
                    entries.join(", ")
                ))
            })
            .collect()
    }

    async fn standalone() -> Backend {
        Backend::new(&VkvConfig::default(), "rauthy", "/nonexistent")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn kv_counters_snapshot_and_clear() {
        let c = standalone().await;
        c.raw_put(Cache::Session, "s1", b"one".to_vec(), None)
            .await
            .unwrap();
        c.raw_put(Cache::Session, "s2", b"two".to_vec(), Some(60))
            .await
            .unwrap();
        assert_eq!(
            c.raw_get(Cache::Session, "s1").await.unwrap(),
            Some(Bytes::from_static(b"one"))
        );
        // an expired put removes an older value
        c.raw_put(Cache::Session, "s1", b"x".to_vec(), Some(0))
            .await
            .unwrap();
        assert_eq!(c.raw_get(Cache::Session, "s1").await.unwrap(), None);
        // a TTL beyond what vkv accepts is capped, not rejected
        c.raw_put(Cache::App, "forever", b"f".to_vec(), Some(i64::MAX))
            .await
            .unwrap();
        assert_eq!(
            c.raw_get(Cache::App, "forever").await.unwrap(),
            Some(Bytes::from_static(b"f"))
        );
        // single use
        c.raw_put(Cache::AuthCode, "code", b"c".to_vec(), Some(60))
            .await
            .unwrap();
        assert_eq!(
            c.raw_get_remove(Cache::AuthCode, "code").await.unwrap(),
            Some(Bytes::from_static(b"c"))
        );
        assert_eq!(
            c.raw_get_remove(Cache::AuthCode, "code").await.unwrap(),
            None
        );
        // counters
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip").await.unwrap(),
            None
        );
        assert_eq!(
            c.raw_counter_add(Cache::IpBlacklist, "ip", 3)
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            c.raw_counter_add(Cache::IpBlacklist, "ip", -1)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip").await.unwrap(),
            Some(2)
        );
        // snapshot decodes the typed values
        let v = super::super::encode(&("typed", 7u32)).unwrap();
        c.raw_put(Cache::User, "u1", v, None).await.unwrap();
        let snap: BTreeMap<String, (String, u32)> = c.get_snapshot(Cache::User).await.unwrap();
        assert_eq!(snap.get("u1"), Some(&("typed".to_string(), 7)));
        // clear_cache keeps the counters, clear_cache_all removes everything
        c.raw_put(Cache::IpBlacklist, "v", b"1".to_vec(), None)
            .await
            .unwrap();
        c.clear_cache(Cache::IpBlacklist).await.unwrap();
        assert_eq!(c.raw_get(Cache::IpBlacklist, "v").await.unwrap(), None);
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip").await.unwrap(),
            Some(2)
        );
        c.clear_cache_all().await.unwrap();
        assert_eq!(
            c.raw_counter_get(Cache::IpBlacklist, "ip").await.unwrap(),
            None
        );
        assert_eq!(c.raw_get(Cache::Session, "s2").await.unwrap(), None);
        c.is_healthy_cache().await.unwrap();
        assert!(c.is_leader());
    }

    #[tokio::test]
    async fn scopes_per_cache() {
        let c = standalone().await;
        for cache in super::super::ALL_CACHES {
            assert_eq!(
                c.node.scope_of(c.values(&prefix(cache, VALUES)).key("k")),
                scope_of(cache),
                "{cache:?}"
            );
        }
        assert_eq!(scope_of(Cache::Html), Scope::Node);
        assert_eq!(scope_of(Cache::PoW), Scope::Cluster);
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
        let configs = cluster_config(
            &(0..2)
                .map(|i| {
                    (
                        format!("r{i}"),
                        1,
                        format!("r{i}-0"),
                        PrivateKey::generate(),
                    )
                })
                .collect::<Vec<_>>(),
        );
        let mut nodes = Vec::new();
        for (i, vars) in configs.iter().enumerate() {
            let region = format!("r{i}");
            nodes.push(Backend::new(vars, &region, "/nonexistent").await.unwrap());
        }

        nodes[0]
            .raw_put(Cache::Session, "from-r0", b"a".to_vec(), None)
            .await
            .unwrap();
        nodes[1]
            .raw_put(Cache::Session, "from-r1", b"b".to_vec(), None)
            .await
            .unwrap();
        let replicated = || async {
            nodes[1]
                .raw_get(Cache::Session, "from-r0")
                .await
                .unwrap()
                .is_some()
                && nodes[0]
                    .raw_get(Cache::Session, "from-r1")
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
    /// reach every node, the leader moves when it stops, and a node without quorum still serves
    /// reads from its own copy.
    #[cfg(feature = "cache_be_vkv_raft")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn raft_region_of_three() {
        let configs = cluster_config(
            &(0..3)
                .map(|i| {
                    (
                        "eu".to_string(),
                        i + 1,
                        format!("rauthy-{i}"),
                        PrivateKey::generate(),
                    )
                })
                .collect::<Vec<_>>(),
        );
        let mut nodes = Vec::new();
        for vars in &configs {
            nodes.push(Backend::new(vars, "eu", "/nonexistent").await.unwrap());
        }
        let leaders = || async {
            let mut n = 0;
            for c in &nodes {
                n += usize::from(c.is_leader());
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

        // writes on any node, read on every node once it is in sync
        nodes[2]
            .raw_put(Cache::Session, "s", b"v".to_vec(), None)
            .await
            .unwrap();
        nodes[1]
            .raw_counter_add(Cache::IpRateLimit, "ip", 5)
            .await
            .unwrap();
        for c in &nodes {
            c.wait_for_cluster_sync_timeout(Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(
                c.raw_get(Cache::Session, "s").await.unwrap(),
                Some(Bytes::from_static(b"v"))
            );
            assert_eq!(
                c.raw_counter_get(Cache::IpRateLimit, "ip").await.unwrap(),
                Some(5)
            );
        }
        // a single-use value can be redeemed only once in the region
        nodes[0]
            .raw_put(Cache::AuthCode, "code", b"c".to_vec(), Some(60))
            .await
            .unwrap();
        let mut redeemed = 0;
        for c in &nodes {
            redeemed += usize::from(
                c.raw_get_remove(Cache::AuthCode, "code")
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
            assert!(c.node.leader_info().leader.is_some());
        }

        // the leader goes away: another node takes over
        let mut old = None;
        for (i, c) in nodes.iter().enumerate() {
            if c.is_leader() {
                old = Some(i);
            }
        }
        let old = old.unwrap();
        nodes[old].node().shutdown();
        let mut moved = false;
        for _ in 0..200 {
            let mut n = 0;
            for (i, c) in nodes.iter().enumerate() {
                if i != old && c.is_leader() {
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
            .raw_put(Cache::Session, "after", b"x".to_vec(), None)
            .await
            .unwrap();

        // one node left, no quorum: reads still answer from its own copy, like Hiqlite's cache
        let last = 3 - old - other;
        nodes[last]
            .wait_for_cluster_sync_timeout(Duration::from_secs(5))
            .await
            .unwrap();
        nodes[other].node().shutdown();
        let read = tokio::time::timeout(Duration::from_secs(2), async {
            (
                nodes[last].raw_get(Cache::Session, "after").await,
                nodes[last].raw_counter_get(Cache::IpRateLimit, "ip").await,
            )
        })
        .await
        .expect("a local read does not wait for a quorum");
        assert_eq!(read.0.unwrap(), Some(Bytes::from_static(b"x")));
        assert_eq!(read.1.unwrap(), Some(5));
    }
}
