# Redis / Valkey Cache

The Redis cache backend keeps the cache, the events between the nodes and the leader election in
an external Valkey 9.2+, or Redis 8.4+, which is not tested. Both are needed for `SET … IFEQ` and
`DELEX … IFEQ`, used by the leader election, and Rauthy refuses to start with an older server.

It requires Rauthy built with the `cache_be_redis` feature: `cargo build --features cache_be_redis`.
The database can be Hiqlite or Postgres. With Postgres (`database.hiqlite = false`), Hiqlite is not
started at all, see [Postgres without Hiqlite](ha.md#postgres-without-hiqlite) for the generic
`[cache]` values.

## Config

```toml
[cache]
backend = 'redis'

[cache.redis]
# The connection URL, mandatory.
#
# overwritten by: REDIS_URL
url = 'redis://user:password@valkey.example.com:6379/0'

# Prefix for all Valkey / Redis keys, to share one server between
# multiple applications, e.g. 'rauthy:'.
#
# default: ''
# overwritten by: REDIS_PREFIX
#prefix = ''

# The nodes sharing a Valkey server do not know each other, so
# exactly one of them must have `primary_node = true`, also if
# there is only one. With multi-region, exactly one node across
# all regions. It runs the one-time work on startup:
# initializing an empty database (admin password, JWKs, bootstrap
# data), seeding the FIDO MDS dataset, and version migrations after
# an upgrade. Start it first.
#
# default: false
# overwritten by: REDIS_PRIMARY_NODE
#primary_node = false
```

## Keys, Events and Leader Election

- Keys: `<prefix><code>v:<key>` for values and `<prefix><code>c:<key>` for counters, with a fixed
  2-character code per cache.
- Events between the nodes go through a Redis Stream (`<prefix>_events`, capped at about 10,000
  entries).
- The leader, which runs the scheduled jobs, is elected via a lease on `<prefix>_leader` (plus
  `:<region>` in multi-region deployments), using `SET … NX / IFEQ` and `DELEX … IFEQ`. After a
  leader shuts down, another node takes over within about 5 seconds; after a crash, within about 20
  seconds.

## Multi-Region

All nodes of a region use the same Redis. Across the regions, there are three options:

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

Each region elects its own leader, which runs the scheduled cleanup jobs, and the singleton jobs in
the lead region: the lease key is `<prefix>_leader:<region>`.

Whether the live event stream in the Admin UI (`/events/stream`) shows events from other regions
depends on the setup:

- **Redis Enterprise Active-Active** replicates Streams and merges the entries of all regions.
  Reading the stream may skip entries that another region wrote at the same time, so the live event
  stream shows events from other regions, but not reliably all of them.
- **A single Redis** has one stream for all regions. The live event stream shows the events of all
  regions.
- **Valkey multi-master** does not replicate Streams. The live event stream only shows events from
  the own region.

The event history, which is read from the database, and the event notifications (E-Mail, Matrix,
Slack) cover all regions in each setup.
