---
layout: default
title: Cassandra and Redis connectors
---

# Cassandra and Redis connectors

Two connectors of the Source-Connector, like the [SQL connector](sql-connector.html): each one reads another kind of
database into its own collection, where the Advanced search, the suggestions, the aggregations and GraphQL find the
data with no schema to declare. Both are off by default.

| Connector | Collection | Reads | Each poll |
|---|---|---|---|
| `cassandraConnector` | `cassandra` | tables (or CQL queries) of Cassandra, ScyllaDB and the servers of the same protocol | the whole table, replacing it |
| `redisConnector` | `redis` | the keys of a pattern, the entries of a stream | keys: all of them, replacing them; stream: only the new entries |

The Query-Engine searches them once its `config.collections` declares them (the frontend shows the **Cassandra** /
**Redis** pills, `collectionLabels` for other names):

```js
collections: {
  ...,
  cassandra: { mongo: "cassandra", toMongo: true, toPostgres: false },
  redis: { mongo: "redis", toMongo: true, toPostgres: false }
}
```

The documents have the fields of the data and `source` (where they come from, never the user or the password),
`sourceId`, `datePolled`; a field named like one of these is kept as `<name>_original`. With `toPostgres: true` they
are also copied to `cassandra_records` / `redis_records` in the suite's PostgreSQL. `GET /api/config` lists the
tables and sources (`cassandraTables`, `redisSources`: name, source) without connections.

**Simple search**: the Query-Engine reads these sources live too, with the same blocks in its config
(`simpleSearchOptions.redis` on by default, `simpleSearchOptions.cassandra` off: every row read).
[Details](query-engine.html#simple-search-on-the-databases).

## Cassandra

```js
sourceConnectors: { ..., cassandraConnector: true },
cassandraConnectorConfig: {
  pollInterval: 1000 * 60 * 60 * 24,
  fetchSize: 1000,                       // rows per page
  tables: [
    {
      name: "Readings",
      connection: { host: "cassandra.example.org", port: 9042, localDataCenter: "datacenter1", user: "reader", password: "..." },
      table: "iot.readings",             // keyspace.table, or a table with connection.keyspace
      idColumns: ["sensor", "time"]      // optional: the sourceId (several columns: joined by "|")
    },
    {
      name: "Rome sensors",              // a query needs a name: it is part of the source
      connection: { host: ["c1.example.org", "c2.example.org:9142"], localDataCenter: "datacenter1" },
      query: "SELECT sensor, time, value FROM iot.readings WHERE sensor IN ('R1', 'R2')"
    }
  ]
}
```

- `connection`: `host` one host or a list (`host:port` too), `port` (9042), `localDataCenter` (needed: the data
  center of those hosts, `nodetool status` shows it), `keyspace`, `user`, `password`, `ssl` (true or the TLS options),
  `options` for the driver as they are.
- Every poll reads the whole table (or query) with the paging of the driver and replaces what was stored for it.
  Cassandra cannot read a table "after a value" without scanning it all (there is no order across the partitions), so
  there is no incremental reading: for a big table, a `query` on a part of it (a `WHERE` on the partition key). The
  first page is read before anything is deleted: a cluster that does not answer leaves the stored rows.
- The values: `timestamp` dates; `uuid`, `timeuuid`, `decimal`, `varint`, `inet`, `date`, `time`, `duration` text;
  `bigint` / `counter` numbers when exact, else text; maps objects; lists, sets and tuples arrays; blobs base64.
- `source`: `cassandra://host:port/keyspace/table` (`…/query/<name>` for a query).
- Only `SELECT`s are sent; use a role that can only read.

## Redis

```js
sourceConnectors: { ..., redisConnector: true },
redisConnectorConfig: {
  pollInterval: 1000 * 60 * 60,
  batchSize: 500,                        // keys per SCAN, entries per XRANGE
  sources: [
    { name: "Sensors", connection: { host: "redis.example.org", port: 6379, db: 0, password: "..." }, match: "sensor:*" },
    { name: "Readings", connection: { host: "redis.example.org" }, stream: "readings" }
  ]
}
```

- `connection`: `host`, `port` (6379), `db` (0), `user`, `password`, `tls` (true or the TLS options), `options` for
  ioredis. One node: not for Redis Cluster.

**`match`**: the keys of the pattern (`SCAN`, never `KEYS`), one document each, all read again at every poll and
replacing what was stored for the pattern (keys deleted in Redis disappear here too). `types: ["hash"]`: only some
types. The document of a key, by its type:

| Type | Document |
|---|---|
| string | a JSON object: its fields at the top level; anything else: `value` |
| hash | its fields at the top level |
| list, set | `values`: the elements |
| zset | `members`: `[{ member, score }]`, by score |
| ReJSON-RL (RedisJSON) | as a string with a JSON value |
| stream | not here: `stream` below |

plus `key` (the key, also the `sourceId`) and `redisType`.

**`stream`**: the entries of a stream, one document each (its fields and `streamId`, also the `sourceId`), only the
new ones at each poll: after the last id read, kept in the `incrementalstate` collection (`_id` = the source). Needs
Redis 6.2 or later. An entry read again (a failure before the position was saved) replaces its copy.

**`subscribe: true`** (streams only): the stream is not polled, a connection of its own waits for the new entries
(`XREAD BLOCK`) and stores them as they arrive, from the same position (the first time: the whole stream). A server
that does not answer: tried again every `redisConnectorConfig.retryInterval` ms (a minute). The keys of a pattern have
no subscribe: they are read by the polls.

```js
{ name: "Live readings", connection: { host: "redis.example.org" }, stream: "live", subscribe: true }
```

The values are text in Redis: with `parseValues` (default `true`) those that are JSON numbers, `true` / `false` /
`null`, objects or arrays are read as such (`"21.5"` → 21.5, `"007"` stays text, so do codes with leading zeros);
`parseValues: false` keeps everything as text.

`source`: `redis://host:port/db/keys/<match>` or `redis://host:port/db/stream/<key>`.
