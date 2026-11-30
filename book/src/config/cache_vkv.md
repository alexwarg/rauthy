# vkv Embedded Cache

With `database.hiqlite = false` and `database.cache_backend = 'vkv'`, the cache runs inside each
Rauthy process, so no Redis or Valkey is needed. It requires Postgres as the database, without
Hiqlite (see [Postgres without Hiqlite](ha.md#postgres-without-hiqlite) for the generic `[cluster]`
values), and Rauthy built with the `cache_be_vkv` feature: `cargo build --features cache_be_vkv`, or
`cache_be_vkv_raft` for Raft inside a region.

## Topologies

- **A single node:** no further config. With `persist = true`, the cache survives restarts.
- **Raft inside a region:** set `raft_id`, `raft_listen`, `raft_members` and `private_key` on each
  node. Writes go through the region's Raft leader, so the region behaves like all its nodes shared
  one Valkey: `GETDEL` and counters are atomic for the whole region, and an authorization code can
  only be redeemed once. Without a quorum, cache writes fail instead of diverging. Reads use the
  node's own copy, like Hiqlite's cache: a cache hit never waits for the other nodes and still
  works without a quorum, and a value written on another node is seen once it is replicated,
  usually within milliseconds. The Raft leader
  is also Rauthy's leader, which runs the scheduled jobs. Events go through Raft, so every node of
  the region sees them in the same order.
- **Multi-master between regions:** additionally set `multi_region.region`, `mm_listen` and
  `mm_peers`. Each region's Raft leader replicates to the other regions, like the Valkey
  multi-master replication: the last write wins per key, counters add up the increments of all
  regions, and deletes are kept as markers until every region has them. Single-use and
  short-lived values (authorization and device codes, PoW, DPoP nonces, OTPs, rate limits) stay in
  their region, rendered HTML, remote JWKS and theme timestamps stay on each node, everything else
  is replicated. If the regions cannot reach each other, each keeps working on its own and they
  catch up afterwards.

Generate a key pair per node with `vkv-cli genkey` and `vkv-cli pubkey`, and optionally one
shared `vkv-cli genpsk`. Connections between nodes are authenticated with these keys and encrypted
(Noise IKpsk2, as in WireGuard); a node only accepts the public keys listed in its config.

## Example

```toml
[database]
hiqlite = false
cache_backend = 'vkv'

[multi_region]
region = 'eu-1'

[cluster]
data_dir = '/var/lib/rauthy'
primary_node = false

[cluster.vkv]
node_id = 'rauthy-eu-0'
private_key = '<from vkv-cli genkey>'
raft_id = 1
raft_listen = '0.0.0.0:8210'
raft_members = [
    '1 rauthy-eu-0 rauthy-eu-0.rauthy:8210 <public key>',
    '2 rauthy-eu-1 rauthy-eu-1.rauthy:8210 <public key>',
    '3 rauthy-eu-2 rauthy-eu-2.rauthy:8210 <public key>',
]
mm_listen = '0.0.0.0:8220'
mm_peers = [
    'us-1 rauthy-us-0 rauthy-us-0.example.com:8220 <public key>',
    'us-1 rauthy-us-1 rauthy-us-1.example.com:8220 <public key>',
    'us-1 rauthy-us-2 rauthy-us-2.example.com:8220 <public key>',
]
persist = true
```

## Config

All values of `[cluster.vkv]`:

```toml
[cluster.vkv]
# Only used with `database.hiqlite = false` and
# `database.cache_backend = 'vkv'`, ignored otherwise. See the
# topologies above: a single node, Raft inside a region, and
# multi-master between regions.

# This node's name, unique across all regions. It must match its
# entry in `raft_members` / the other regions' `mm_peers`.
#
# default: the HOSTNAME env var, or 'rauthy'
# overwritten by: VKV_NODE_ID
#node_id = 'rauthy-0'

# This node's private key, base64, from `vkv-cli genkey`
# (`vkv-cli pubkey` prints the public key for the other nodes).
# Required with Raft or multi-master. Node connections are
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

# Raft inside the region: this node's id, where it listens, and
# all members of the region including this one, as
# '<id> <name> <host:port> <public key>'. The member with the lowest
# id bootstraps the region.
#
# default: unset (no Raft)
# overwritten by: VKV_RAFT_ID, VKV_RAFT_LISTEN, VKV_RAFT_MEMBERS
#raft_id = 1
#raft_listen = '0.0.0.0:8210'
#raft_members = [
#    '1 rauthy-0 rauthy-0.rauthy:8210 <public key>',
#    '2 rauthy-1 rauthy-1.rauthy:8210 <public key>',
#    '3 rauthy-2 rauthy-2.rauthy:8210 <public key>',
#]

# Multi-master between regions: where the region's multi-master
# node (its Raft leader) listens, and every node of the other
# regions as '<region> <name> <host:port> <public key>'. Requires
# `multi_region.region` as this region's name.
#
# default: unset (no multi-master)
# overwritten by: VKV_MM_LISTEN, VKV_MM_PEERS
#mm_listen = '0.0.0.0:8220'
#mm_peers = [
#    'us-1 rauthy-us-0 rauthy-us-0.example.com:8220 <public key>',
#    'us-1 rauthy-us-1 rauthy-us-1.example.com:8220 <public key>',
#]

# Snapshots (and with Raft its write-ahead log) in
# `<cluster.data_dir>/vkv`. Without it, a restarted node gets the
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
