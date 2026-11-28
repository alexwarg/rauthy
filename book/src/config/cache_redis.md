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
# there is only one. It runs the one-time work on startup:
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
- The leader, which runs the scheduled jobs, is elected via a lease on `<prefix>_leader`. After a
  leader shuts down, another node takes over within about 5 seconds; after a crash, within about 20
  seconds.
