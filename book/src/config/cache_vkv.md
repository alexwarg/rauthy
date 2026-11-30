# vkv Embedded Cache

With `database.hiqlite = false` and `cache.backend = 'vkv'`, the cache runs inside each
Rauthy process, so no Redis or Valkey is needed. It requires Postgres as the database, without
Hiqlite (see [Postgres without Hiqlite](ha.md#postgres-without-hiqlite) for the generic `[cache]`
values), and Rauthy built with the `cache_be_vkv` feature: `cargo build --features cache_be_vkv`, or
`cache_be_vkv_raft` for Raft inside a region.

## Topologies

All nodes of all regions are listed once in `nodes`, the same list on every node. Each node finds
its own entry by its `node_id` (default: the hostname), and the topology follows from the list:

- **A single node:** no `nodes` at all. With `persist = true`, the cache survives restarts.
- **Raft inside a region:** more than one node of a region in `nodes`, and a `private_key` on each
  node. Writes go through the region's Raft leader, so the region behaves like all its nodes shared
  one Valkey: `GETDEL` and counters are atomic for the whole region, and an authorization code can
  only be redeemed once. Without a quorum, cache writes fail instead of diverging. Reads use the
  node's own copy, like Hiqlite's cache: a cache hit never waits for the other nodes and still works
  without a quorum, and a value written on another node is seen once it is replicated, usually
  within milliseconds. The Raft leader is also Rauthy's leader, which runs the scheduled jobs. The
  node with the lowest raft id is the primary node, which runs the one-time work on startup: start
  it first. Events go through Raft, so every node of the region sees them in the same order.
- **Multi-master between regions:** nodes of more than one region in `nodes`, and
  `multi_region.region` set to the node's region. Each region's Raft leader replicates to the
  other regions, like the Valkey multi-master replication: the last write wins per key, counters
  add up the increments of all regions, and deletes are kept as markers until every region has
  them. Single-use and short-lived values (authorization and device codes, PoW, DPoP nonces, OTPs,
  rate limits) stay in their region, rendered HTML, remote JWKS and theme timestamps stay on each
  node, everything else is replicated. If the regions cannot reach each other, each keeps working on
  its own and they catch up afterwards. The primary node is in the region whose name sorts first:
  start that region first.

Generate a key pair per node with `vkv-cli genkey` and `vkv-cli pubkey`, and optionally one
shared `vkv-cli genpsk`. Connections between nodes are authenticated with these keys and encrypted
(Noise IKpsk2, as in WireGuard); a node only accepts the public keys listed in `nodes`. Only the
private key differs between the nodes of a region, so they can share one config file, with
`VKV_PRIVATE_KEY` set per node; between regions, `multi_region.region` differs as well.

## Example

```toml
[database]
hiqlite = false

[multi_region]
# this node's region, as in its entry in `nodes`
region = 'eu-1'

[cache]
backend = 'vkv'
data_dir = '/var/lib/rauthy'

[cache.vkv]
# node_id: the hostname, private_key: from VKV_PRIVATE_KEY
nodes = [
    'eu-1 1 rauthy-eu-0 rauthy-eu-0.rauthy <public key>',
    'eu-1 2 rauthy-eu-1 rauthy-eu-1.rauthy <public key>',
    'eu-1 3 rauthy-eu-2 rauthy-eu-2.rauthy <public key>',
    'us-1 1 rauthy-us-0 rauthy-us-0.example.com <public key>',
    'us-1 2 rauthy-us-1 rauthy-us-1.example.com <public key>',
    'us-1 3 rauthy-us-2 rauthy-us-2.example.com <public key>',
]
persist = true
```

## Config

All values of `[cache.vkv]`:

```toml
[cache.vkv]
# Only used with `database.hiqlite = false` and
# `cache.backend = 'vkv'`, ignored otherwise. See the
# topologies above: a single node, Raft inside a region, and
# multi-master between regions.

# This node's name, unique across all regions. It selects this
# node's entry in `nodes`.
#
# default: the HOSTNAME env var, or 'rauthy'
# overwritten by: VKV_NODE_ID
#node_id = 'rauthy-0'

# This node's private key, base64, from `vkv-cli genkey`
# (`vkv-cli pubkey` prints the public key for the other nodes).
# Required with more than one node in `nodes`. It must belong to
# the public key in this node's entry. Node connections are
# authenticated and encrypted like WireGuard (Noise IKpsk2).
#
# default: unset
# overwritten by: VKV_PRIVATE_KEY
#private_key = ''

# Optional pre-shared key, base64, from `vkv-cli genpsk`, the same
# on every node.
#
# default: unset
# overwritten by: VKV_PSK
#psk = ''

# Every node of all regions, each once, the same list on every
# node, as
# '<region> <raft id> <name> <host>[:<raft port>[/<mm port>]] <public key>'.
# The raft id is unique inside the region and must not change for
# a node; the lowest one bootstraps the region's Raft. The ports
# default to `raft_port` and `mm_port`. Empty: a single node.
#
# default: unset (a single node)
# overwritten by: VKV_NODES (one entry per line)
#nodes = [
#    'eu-1 1 rauthy-0 rauthy-0.rauthy <public key>',
#    'eu-1 2 rauthy-1 rauthy-1.rauthy <public key>',
#    'eu-1 3 rauthy-2 rauthy-2.rauthy <public key>',
#]

# The ports of all nodes in `nodes`, unless an entry has its own:
# Raft inside a region, and multi-master between regions.
#
# default: 8210, 8220
# overwritten by: VKV_RAFT_PORT, VKV_MM_PORT
#raft_port = 8210
#mm_port = 8220

# Where this node listens for the other nodes of its region (Raft)
# and for the other regions (multi-master, on every node, since any
# node can become its region's Raft leader).
#
# default: '0.0.0.0:<raft port>', '0.0.0.0:<mm port>' of this node
# overwritten by: VKV_RAFT_LISTEN, VKV_MM_LISTEN
#raft_listen = '0.0.0.0:8210'
#mm_listen = '0.0.0.0:8220'

# Snapshots (and with Raft its write-ahead log) in
# `<cache.data_dir>/vkv`. Without it, a restarted node gets the
# data from the other members of its region.
#
# default: false
# overwritten by: VKV_PERSIST
#persist = false

# With `persist` and Raft: how often the write-ahead log is
# fsync'ed, in ms. Appends are only written and synced in the
# background, which is much faster. A crash of the machine (not
# just of Rauthy) loses up to one interval of writes, and if a
# majority of the region crashes at once, committed writes can be
# lost. `0` syncs on every append. The same trade-off as
# `log_sync = "interval_200"` for Hiqlite.
#
# default: 200
# overwritten by: VKV_WAL_SYNC_MS
#wal_sync_ms = 200

# Memory limit in bytes, least recently used keys are evicted above
# it. 0 = unlimited.
#
# default: 0
# overwritten by: VKV_MAX_MEMORY
#max_memory = 0
```

## Cluster Status and Health

With `vkv`, the response of `GET /auth/v1/cluster` (see [Cluster Status](ha.md#cluster-status)) has an
additional `cache_status` object: every member of the region with its health, Raft and multi-master state
(members that do not answer show their last known state), and each peer region's own summary.
The cache health check (`/health`) fails when the region has no Raft quorum, and logs a warning
when the cache is degraded, e.g. when a peer region is unreachable.
