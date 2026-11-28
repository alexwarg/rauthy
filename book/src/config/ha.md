# High Availability

Rauthy is capable of running in a High Availability Mode (HA).

Some values, like authentication codes for instance, do live in the cache only. Because of this, all
instances create and share a single HA cache layer, which means at the same time, that you cannot
just scale up the replicas infinitely without adjusting the config. The optimal amount of replicas
for a HA mode would be 3, or if you need even higher resilience 5. More replicas should work just
fine, but at some point, the write throughput will degrade.

The Cache layer uses [Hiqlite](https://github.com/sebadob/hiqlite). It uses the Raft algorithm under
the hood to achieve consistency.

> [!WARNING]
> Even though everything is authenticated, you should not expose the Hiqlite ports to the public, if
> 
> not really necessary for some reason. You configure these ports with the `cluster.nodes` config 
> value.

> [!NOTE]
> Some container runtimes will force-kill very quickly. When Rauthy is deployed as a HA cluster, it
> will usually take at least 15 seconds to do a graceful shutdown. Depending on the config and
> current
> cluster state (maybe there is a leader election ongoing and so on), it may take up to 25 - 30 
> seconds.
>
> <b>Makre sure to adjust your container config.</b>

## Configuration

Earlier versions of Rauthy have been using [redhac](https://github.com/sebadob/redhac) for the HA
cache layer. While `redhac` was working fine, it had a few design issues I wanted to get rid of.
Since `v0.26.0`, Rauthy uses the above-mentioned [Hiqlite](https://github.com/sebadob/hiqlite)
instead. You only need to configure a few variables.

> [!WARNING]
> Even when using Postgres as your DB of choice, you should provide a persistent volume for your 
> Rauthy instances. The reason is that the cache is disk-backed. By default, it will store at least
> WAL logs and snapshots on disk. All working data will be kept in memory for the fastest access.
> Having the WAL logs on disk though is a huge advantage when it comes to restarts or rolling 
> releases. The Raft cluster needs a persistent state, which lives inside the WAL logs. If they are
> being wiped with each restart (no persistent volume), the node has to re-join the Raft cluster 
> each time, which takes time.
>
> However, you can choose to run the cache fully in-memory as well. In that scenario, nodes will 
> gracefully leave the Raft cluster on shutdown and cleanly re-join with the next start. However, it
> is very important that the data dir exists. You don't need to care about this in a container, but
> when running it natively for instance. Even a fully in-memory cache, Rauthy will use the data dir 
> for temporarily storing WAL snapshots. These are necessary when other nodes join the cluster, and
> to clean up WAL logs from memory at some point. 

### `node_id`

The `cluster.node_id` is mandatory, even for a single replica deployment with only a single node in
`cluster.nodes`. If you deploy Rauthy as a StatefulSet inside Kubernetes, you can ignore this value
and just set `HQL_NODE_ID_FROM` below. If you deploy anywhere else, or you are not using a
StatefulSet, you need to set the `node_id_from` to tell Rauthy which node of the Raft cluster it
should be.

```toml
[cluster]
# The node id must exist in the nodes and there must always be
# at least a node with ID 1
# Will be ignored if `node_id_from = k8s`
#
# At least `node_id_from` or `node_id` are required.
#
# default: 0 (invalid)
# overwritten by: HQL_NODE_ID
node_id = 1
```

### `node_id_from`

If you deploy to Kubernetes as a StatefulSet, you should ignore the `cluster.node_id` and just set
`cluster.node_id_from = "k8s"`. This will parse the correct NodeID from the Pod hostname, so you
don't have to worry about it.

```toml

[cluster]
# Can be set to 'k8s' to try to split off the node id from the hostname
# when Hiqlite is running as a StatefulSet inside Kubernetes.
#
# default: unset
# overwritten by: HQL_NODE_ID_FROM
node_id_from = "k8s"
```

### `nodes`

This value defines the Raft members. It must be given even if you just deploy a single instance. The
description from the reference config should be clear enough:

```toml
[cluster]
# All cluster member nodes. For a single instance deployment,
# `"1 localhost:8100 localhost:8200"` will work just fine.
# Each array value must have the following format:
# `id addr_raft addr_api`
#
# default: ["1 localhost:8100 localhost:8200"]
# overwritten by: HQL_NODES
nodes = [
  "1 localhost:8100 localhost:8200",
  #    "2 localhost:8101 localhost:8201",
  #    "3 localhost:8102 localhost:8202",
]
```

### `secret_raft` + `secret_api`

Since you need both `cluster.secret_raft` and `cluster.secret_api` in any case, there is nothing to
change here. These define the secrets being used internally to authenticate against the Raft or the
API server for `Hiqlite`. You can generate safe values with any tool you like, for instance:

```
cat /dev/urandom | tr -dc 'a-zA-Z0-9' | head -c48
```

### TLS

If you are using a service mesh like for instance [linkerd](https://linkerd.io/) which creates mTLS
connections between all pods by default, you can use the HA cache with just plain HTTP, since
`linkerd` will encapsulate the traffic anyway. In this case, there is nothing to do.

However, if you do not have encryption between pods by default, I would highly recommend, that you
use [TLS](tls.md).

## Changing the number of nodes

### Adding nodes

To go from a single instance to 3 nodes, add the new nodes to `cluster.nodes` on every node,
including the existing one, and restart it with the new config. Then start the new nodes with an
empty data directory. They join the cluster and receive the existing data.

`user_pictures.storage_type = "file"` only works with a single node, so you need to change it
before you add nodes.

### Removing nodes

Removing nodes from `cluster.nodes` does **not** remove them from the Raft membership. If you stop
2 of 3 nodes and restart the remaining one with only itself in `cluster.nodes`, it waits for a
quorum that will never come back and does not start.

To go back to a single instance without losing any data, reset the Raft state on node 1. This
keeps the database and starts a new Raft from log ID 1:

1. Do a clean shutdown of all nodes.
2. Start node 1 with only itself in `cluster.nodes` and `HQL_DANGER_RAFT_STATE_RESET=true`. On
   startup, it deletes the Raft WAL, the stored membership and the snapshots by itself and keeps
   the database, so you do not need to delete or mount anything manually.
3. Remove `HQL_DANGER_RAFT_STATE_RESET` again once it is up. As long as it is set, the Raft state
   is reset on every start.

Alternatively, use a backup. Anything written after the backup was taken is lost:

1. Create a backup, either with the scheduled backup task or with `POST /auth/v1/backup`, and copy
   the backup file somewhere safe.
2. Stop all nodes.
3. Start node 1 with only itself in `cluster.nodes`, an **empty** data directory, and
   `HQL_BACKUP_RESTORE` pointing to the backup, as described in
   [Disaster Recovery](backup.md#disaster-recovery).
4. Remove `HQL_BACKUP_RESTORE` again once it is up.

### Lost data volume

A node that lost its data volume can be started again with an empty data directory and joins the
cluster as long as the other nodes are reachable.

> [!CAUTION]
> Never start node 1 with an empty data directory while the other nodes are down. It does not find
> an existing cluster, initializes a new one, and bootstraps a second, independent instance with
> its own keys and admin account. Start the other nodes first.

## Postgres + Redis without Hiqlite

With `database.hiqlite = false` and `database.cache_backend = 'redis'`, Rauthy does not start
Hiqlite at all. The Hiqlite values in `[cluster]` (`node_id`, `nodes`, secrets, ...) are ignored,
only `cluster.data_dir` and the `[cluster.redis]` section are used:

```toml
[cluster]
data_dir = '/var/lib/rauthy'

[cluster.redis]
ha_cluster = true
# `true` on exactly one node, across all regions. Start it first.
primary_node = false
```

The primary node runs the one-time work on startup: initializing an empty database, seeding the
FIDO MDS dataset, and version migrations after an upgrade. A single node (`ha_cluster = false`)
must be the primary node. In a multi-region deployment, set `ha_cluster = true` on every node, also
in a region with a single node: all regions share the same data, and only one node across all
regions is the primary node.

## Multi-Region: Redis / Valkey

A multi-region deployment needs the Redis cache backend, which requires Rauthy to be built with the
`redis` feature (`cargo build --features redis`). All nodes of a region use the same Redis. Across
the regions, there are three options:

- **Redis Enterprise Active-Active:** each region has its own Redis, and Redis Enterprise syncs them
  in both directions.
- **A single Redis for all regions:** the simplest setup, but suboptimal: the regions are no longer
  independent of each other.
- **Valkey multi-master replication:** each region has its own Valkey, synced via the experimental
  multi-master replication of Valkey. It is not part of an official Valkey release yet.

### Redis Enterprise Active-Active

With an [Active-Active database](https://redis.io/docs/latest/operate/rs/databases/active-active/)
(Redis Software or Redis Cloud), each region has its own instance of the database, and Redis
Enterprise replicates all writes to the other regions. Rauthy has not been tested with it yet.

- It needs Redis 8.4+, for `SET … IFEQ` and `DELEX … IFEQ`, used by the leader election.
- All commands Rauthy uses are supported in Active-Active databases, including setting TTLs.
- When two regions write the same key at the same time, the last write wins by wall-clock time.
  Counters (`INCRBY`) add up the increments of all regions.
- The default eviction policy of Active-Active databases is `noeviction`, and an instance that runs
  out of memory stops serving requests. Configure an eviction policy, or give it enough memory.
- Active-Active databases do not support multi-key commands across hash slots. Rauthy clears a
  cache with multi-key `DEL` commands, so use a database with a single shard.

### A single Redis for all regions

All nodes of all regions can use the same Redis (or Valkey). Each operation is atomic for all
regions, nothing depends on a replication lag, and the live event stream shows the events of all
regions. Each region still elects its own leader, because the lease key contains the region.

This is suboptimal, because the regions lose their independence: each cache access from the other
regions crosses the network between the regions, which adds latency to most requests. And a region
that cannot reach this Redis loses its cache and its leader, and with them most of its functions,
even though its Postgres still works. Use it when a simple setup matters more than surviving a
network partition between the regions.

### Valkey multi-master replication (experimental)

Valkey can sync multiple masters with an active-replica multi-master replication
(`active-replica yes` + `multi-master yes`). This is experimental and not part of an official Valkey
release yet, so only use it for testing until it has been released.

This replication does not forward all commands. Commands it skips are logged by Valkey, either as
`Skipping upstream RREPLAY forwarding for command '<CMD>': command is explicitly unsupported in replay`,
or with `command has no key metadata` for commands without a key.

Tested with two masters of a Valkey development build:

- **Replicated:** `SET` (including `EX`, `PX`, `PXAT`, `NX`, `KEEPTTL`, `IFEQ`), `GETDEL`, `DEL`,
  `DELEX … IFEQ` (as `DEL`), `INCR`, `INCRBY`, `HSET`, `RPUSH`, `ZADD`, `ZREMRANGEBYRANK`,
  `ZREMRANGEBYSCORE`, `MULTI` / `EXEC`, and the writes made inside `EVAL` scripts
- **Not replicated:** `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `PERSIST`, `XADD` (Streams),
  `PUBLISH` (Pub/Sub), `FUNCTION`, `SCRIPT LOAD`

Keys with a TTL are replicated with an absolute expiry time and expire on each server on its own.
The Rauthy cache only uses replicated commands: TTLs are always set with the write (`SET … EX`).

### Behavior Across Regions

With a regional Redis per region, operations are atomic within a region only. A single-use value,
like an authorization code, is deleted in all regions with `GETDEL`, but within the replication lag,
it could still be redeemed once more in another region. Route each client's login flow to a single
region to avoid this.

With the Redis cache backend, the leader of each region (which runs the scheduled cleanup jobs, and
the singleton jobs in the owning region) is elected via a lease on `<redis_prefix>_leader:<region>`,
using `SET … NX / IFEQ` and `DELEX … IFEQ`. This requires Valkey 9.2+ or Redis 8.4+. After a leader
shuts down, another node of the region takes over within about 5 seconds; after a crash, within
about 20 seconds.

With the Redis cache backend, Rauthy distributes its events between the nodes via a Redis Stream
(`<redis_prefix>_events`, capped at about 10,000 entries). Whether the live event stream in the
Admin UI (`/events/stream`) shows events from other regions depends on the setup:

- **Redis Enterprise Active-Active** replicates Streams and merges the entries of all regions.
  Reading the stream may skip entries that another region wrote at the same time, so the live event
  stream shows events from other regions, but not reliably all of them.
- **A single Redis** has one stream for all regions. The live event stream shows the events of all
  regions.
- **Valkey multi-master** does not replicate Streams. The live event stream only shows events from
  the own region.

The event history, which is read from the database, and the event notifications (E-Mail, Matrix,
Slack) cover all regions in each setup.

## Multi-Region: Moving the Singleton Jobs

In a multi-region deployment (regional Rauthy clusters with a regional Postgres each, synced via
multi-master replication), some scheduled jobs must only run in a single region: JWKS
auto-rotation, password expiry reminders, the user expiry checker, the app version check, the FIDO
MDS updater and the sponsor reminder. Give each region a unique `multi_region.region`.

If no region owns the singleton jobs yet, the first region whose
`multi_region.singleton_start_delay` has passed claims them. With a sequential startup, this is the
region started first. You can move them to any other region afterward, as described below.

The current owner is stored as JSON in the `config` table. Each node checks it every 30 seconds.
Until an API exists, it is changed with SQL, executed in the region that should take over (in an
outage: any surviving region). Always increase the `epoch`.

```sql
-- Inspect the current owner
SELECT convert_from(data, 'UTF8') AS data FROM config
WHERE id = 'scheduler_singleton_owner';

-- Move the singleton jobs to region `us-1`
-- (use `NULL` instead of 'us-1' to pause them in all regions)
UPDATE config
SET data = convert_to(jsonb_build_object(
        'region', 'us-1',
        'epoch', (convert_from(data, 'UTF8')::jsonb ->> 'epoch')::bigint + 1,
        'changed_at', extract(epoch FROM now())::bigint,
        'changed_by', 'manual failover by <your name>'
    )::text, 'UTF8')
WHERE id = 'scheduler_singleton_owner';
```

Within replication lag plus 30 seconds, the old region stops and the new one starts. Check the logs:
the nodes of the old region log `This region stopped executing the scheduler singleton jobs`, and
the nodes of the new one `This region now executes the scheduler singleton jobs`. For
a short time, both regions may run the jobs, which is harmless in practice: reminder E-Mails and the
sponsor reminder are de-duplicated via the database, and the other jobs are idempotent, apart from
possibly one additional backchannel logout or app version notification.

A region coming back from an outage does not execute singleton jobs before
`multi_region.singleton_start_delay` (default `5m`) has passed, so its database can catch up with
the owner change first. Make sure this delay is longer than your replication needs to catch up.
