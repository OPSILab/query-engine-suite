---
layout: default
title: Source Connector
---

# Source Connector

The Source-Connector collects the data of the Data Space and writes it to MongoDB and PostgreSQL. Every endpoint is
under `/api`.

## Connectors

Enabled in `sourceConnectors` (at least one, or the Query-Engine finds nothing):

| Connector | Source | Details |
|---|---|---|
| `minioConnector` | JSON, CSV, GeoJSON and [Parquet](#parquet-files) files in MinIO | synchronised at startup (unless `doNotSyncAtStart`), every `syncInterval` and by `PUT /api/query` |
| `orionConnector` | Orion `DistributionDCAT-AP` entities: each one points to a dataset, mapped by the Data Model Mapper | [Orion notifications](orion-notifications.html) |
| `apiConnector` | the APIs of `apiConnectorConfig.apiUrls`, polled every `pollInterval` | [Incremental APIs](incremental-apis.html) |
| `sqlConnector` (off by default) | the tables of `sqlConnectorConfig.tables` in PostgreSQL, MySQL, SQL Server, Oracle, SAP HANA, Db2 and the other SQL databases; Google Sheets, Delta Lake, Iceberg, Hudi, Hive; Prometheus and Loki | [SQL connector](sql-connector.html) |
| `cassandraConnector` (off by default) | the tables of `cassandraConnectorConfig.tables` in Cassandra / ScyllaDB | [Cassandra and Redis](cassandra-redis-connectors.html) |
| `redisConnector` (off by default) | the keys and streams of `redisConnectorConfig.sources` | [Cassandra and Redis](cassandra-redis-connectors.html) |
| `mongodbConnector` (off by default) | the collections of other MongoDB servers of `mongodbConnectorConfig.sources` | [MongoDB connector](mongodb-connector.html) |
| `elasticsearchConnector` (off by default) | the Elasticsearch / OpenSearch indices of `elasticsearchConnectorConfig.indices` | [Elasticsearch / OpenSearch connector](elasticsearch-connector.html) |
| `kafkaConnector` (off by default) | the Kafka topics of `kafkaConnectorConfig.topics` (Debezium too) | [Kafka connector](kafka-connector.html) |

Where each connector writes is set by `collections` (same values in the Query-Engine config; there `sql`, `cassandra`,
`redis`, `mongodb`, `elasticsearch`, `kafka`, and any other connector after the first three, must be declared or it is not searched):

```js
collections: {
  api:   { mongo: "sources",    toMongo: true, postgres: "sources",    toPostgres: true },
  orion: { mongo: "datapoints", toMongo: true, postgres: "datapoints", toPostgres: false },
  minio: { mongo: "minio",      toMongo: true, toPostgres: true },  // one PostgreSQL table per bucket
  sql:   { mongo: "sql",        toMongo: true, postgres: "sql_records", toPostgres: false },
  cassandra: { mongo: "cassandra", toMongo: true, postgres: "cassandra_records", toPostgres: false },
  redis: { mongo: "redis",      toMongo: true, postgres: "redis_records", toPostgres: false },
  mongodb: { mongo: "mongodb",  toMongo: true, postgres: "mongodb_records", toPostgres: false },
  elasticsearch: { mongo: "elasticsearch", toMongo: true, postgres: "elasticsearch_records", toPostgres: false },
  kafka: { mongo: "kafka",      toMongo: true, postgres: "kafka_records", toPostgres: false }
}
```

`queryOptions.advancedSearch: false` stops every MongoDB write, `queryOptions.SQLQuery: false` every PostgreSQL write,
whatever `toMongo` / `toPostgres` say. Moving from the old single `sources` collection: `scripts/migrateCollections.js`.

## Parquet files

The `.parquet` files of MinIO (written by Spark, pandas, DuckDB, the lakehouse tools...) are read when the extension is
allowed, in the Source-Connector and in the Query-Engine (its Simple search reads the MinIO files):

```js
queryAllowedExtensions: ["csv", "json", "geojson", "parquet"],
```

- Each file becomes an array of rows, one object per row (column name → value), stored like a JSON array file.
- With [hyparquet](https://github.com/hyparam/hyparquet) (pure JavaScript, no native library); compressions snappy,
  gzip, zstd, brotli, lz4.
- Dates (`TIMESTAMP`, `DATE`) stay dates; 64-bit integers become numbers when exact, else text; binary columns base64;
  lists and structs as arrays and objects.
- The file is read whole in memory: fine for files up to some hundreds of MB, not for huge ones.
- A file that is not valid Parquet: logged, not stored.
- Iceberg, Delta Lake and Hudi tables are Parquet files plus their metadata: their data files are read this way one
  by one, without the table view (deleted rows, versions).

## APIs mapped by the Data Model Mapper

An API of `apiConnectorConfig.apiUrls` with a **`mapID`** is stored as the Data Model Mapper maps it, as the Orion
datasets with a map:

```js
{ name: "Stations", url: "https://api.example.org/stations", mapID: "stations-to-ngsi" }
```

- The answer (each one: each page, window, batch element) is sent to `mapEndpoint` in the body (`sourceData`,
  `sourceDataType` json, the `mapID`): the Source-Connector has already read it (authentication, pages, windows),
  the mapper does not download it. The token: the same as for Orion (`authConfig`, refreshed once when refused).
- Order: the answer checked (`completeAnswer`), the `hideFields` replaced by their pseudonyms (the mapper never gets
  the values in clear), mapped, then the dates of the request added (incremental APIs) and stored. The pages are
  followed on the answer as the API gives it (`condition`, `offsetValue` from the response).
- The `id` of a mapped object is its `sourceId`, as for every API record.
- A mapper that fails: nothing of that answer is stored, as for an incomplete answer; a non incremental API keeps the
  records of the previous poll, an incremental one asks that window again at the next poll.
- `mapBatchSize` (1000): items per request to the mapper. `mapSourceDataType`: an answer that is text (`csv`,
  `xml`...) is sent as it is, with that type.
- The live Simple search of the Query-Engine searches the answer as it is or mapped:
  [`simpleSearchOptions.api.mappedApis`](query-engine.html#simple-search-on-the-apis-with-a-mapid).

## Prometheus and Loki

They have no connector of their own: their HTTP API is read by the `apiConnector`, as any API
(`test/apiPrometheusLoki.test.js` runs these examples against fakes of the two APIs).

```js
apiConnectorConfig: {
  apiUrls: [
    // Prometheus, an instant query (not incremental: the query in the url, encoded)
    {
      name: "Prometheus up",
      url: "https://prometheus.example.org/api/v1/query?query=" + encodeURIComponent("up"),
      headers: { Authorization: { type: "basic", alwaysSend: true, credentials: { username: "reader", password: "..." } } },
      completeAnswer: response => response.data?.status == "success"
    },
    // Prometheus, a range query: the time since the last poll, in windows of at most an hour
    {
      name: "Temperatures",
      url: "https://prometheus.example.org/api/v1/query_range",
      queryParams: { query: "avg by (sensor) (temperature)", step: "60s" },
      incremental: true,
      incrementalParams: {
        startDateParam: "start", startDateFormat: "RFC 3339", startDateValue: "2026-12-01T00:00:00Z",
        endDateParam: "end", endDateFormat: "RFC 3339", maxWindow: 60 * 60 * 1000
      },
      completeAnswer: response => response.data?.status == "success"
    },
    // Loki: the log lines of a query (limit: the most lines Loki answers per request, keep the windows small)
    {
      name: "App errors",
      url: "https://loki.example.org/loki/api/v1/query_range",
      queryParams: { query: '{job="app"} |= "error"', limit: 5000, direction: "forward" },
      incremental: true,
      incrementalParams: {
        startDateParam: "start", startDateFormat: "RFC 3339", startDateValue: "2026-12-01T00:00:00Z",
        endDateParam: "end", endDateFormat: "RFC 3339", maxWindow: 30 * 60 * 1000
      }
    }
  ]
}
```

- Each answer (each window) is one record, as Prometheus or Loki gives it: `data.result` holds the series
  (`metric` and `values` `[time, "value"]`) or the streams (`stream` and `values` `[nanoseconds, "line"]`). The
  Advanced search finds them by `data.result.metric.sensor`, `data.result.stream.job`..., unwrapping the arrays; the
  Simple search finds the words of the log lines.
- The records of an incremental API carry the dates of their request (`start`, `end`).
- Both accept RFC 3339 dates; Grafana Cloud uses basic authentication (the user id and an access token).
- `queryParams` are sent only by the incremental APIs: in a non incremental one the query goes in the url.
- Loki with several tenants: the tenant in the `X-Scope-OrgID` header, a plain value next to the authentication,
  `headers: { Authorization: { type: "basic", … }, "X-Scope-OrgID": "tenant-a" }` (several tenants in one query:
  `"tenant-a|tenant-b"`). Any header with a plain text value is sent as it is, by the `apiConnector` and by the Simple
  search.

## Non incremental APIs

An API without `incrementalParams` returns, at every poll, a list that may repeat what was already stored. Each record
stored gets `datePolled`; the answer is compared with the records already stored for its url (by content: every field
except `_id`, `datePolled` and the flags below, whatever the order of the keys):

1. **By order.** The answer is taken as the continuation of the stored records, like a window sliding over the data,
   oldest first: its first record is looked for among the stored ones; from that occurrence to the end, the stored
   records must be the beginning of the answer (and not longer than it). Then only the rest of the answer is stored,
   flagged `likelyIncremental: true`. An occurrence that does not fit: the next one. This also catches a repeated record
   that went out of the window while an identical one came in.
2. **Otherwise** (records shuffled, replaced, or removed here and there), as configured in `unalignedAnswer` on the
   API (or for every API in `apiConnectorConfig`):

| `unalignedAnswer` | What is stored |
|---|---|
| `"upsert"` | the records of the url replaced by the answer |
| `"append"` | the whole answer appended, flagged `unverifiedAppend: true` (maybe duplicates, interval unknown) |
| not set (default) | by count: of each record, only the copies beyond those already stored (3 stored, 4 in the answer: 1) |

With `upsertRecords: true` (on the API, or in `apiConnectorConfig`) none of this applies: every answer replaces the
records of the url, as it always did. The first answer of a url is stored whole, duplicates included. For a paginated API all the pages are read first, then
compared. An answer that begins with the last stored record counts as a continuation even if they have only that
record in common.

## Hidden fields (personal data)

Fields of an API that must not be stored in clear (e.g. names) are listed in **`hideFields`** on the API, as dotted
paths that go through arrays as MongoDB does: `entry.resource.participant.actor.display` is the display of the actor
of every participant of every entry (a numeric segment is that element only, `entry.0.…`).

```js
{ name: "Appointments", url: "https://fhir.example/Appointment", fhir: true,
  hideFields: ["entry.resource.participant.actor.display"] }
```

Each value becomes `anon:` + an HMAC-SHA256 with the key **`hideFieldsSecret`** (config), as soon as the answer
arrives, before anything is stored: MongoDB, PostgreSQL, keys / values / entries, backups and the status log only ever
see the pseudonyms. The same value gives the same pseudonym, so the records of the same person stay linked; without
the key nothing leads back to the value (a plain hash of a name would be found by trying names). It is a
pseudonymisation: the data stay personal data as long as the key exists.

| Case | What happens |
|---|---|
| no `hideFieldsSecret` | an error, nothing of that API is stored (the status log saves `[not saved: …]` instead of its answers) |
| an answer that is not JSON | an error, nothing stored |
| records stored before `hideFields` | still in clear: [reset](incremental-apis.html#reset) that API |
| another key | other pseudonyms: the records stored before keep the old ones (reset the API) |
| Simple search of the Query-Engine | the same `hideFieldsSecret` in its config: it searches and shows the pseudonyms; without it, the API is not searched live |

## Endpoints

| Endpoint | Purpose |
|---|---|
| `POST /api/orion/subscribe/:mapID`, `POST /api/orion/subscribe` | Orion notification (queued); **open**, no token |
| `GET /api/queue` | the Orion notifications waiting or being processed |
| `GET /api/config` | what can be shown of the configuration (connectors enabled, poll interval, APIs: url, paginated / batch, incremental, start date, maxWindow; the tables / sources / indices / topics of the other connectors: name, source, incremental, Redis stream, Kafka format; the plugins: state - loaded, turned off, not loaded and why -, what they give, missing optional drivers); **open**, nothing secret. Shown by the frontend pages `/configuration` and `/plugins` |
| `PUT /api/query` | synchronise MinIO and check the Orion entities now |
| `POST /api/rebuild`, `GET /api/rebuild` | rebuild keys / values / entries or PostgreSQL; progress |
| `POST /api/incremental/reset`, `GET /api/incremental/reset` | reset APIs (incremental or not); progress |
| `GET /api/incremental/reset/log` | every reset done |
| `GET /api/backups`, `GET /api/backups/log` | the [backups of the API data](#backups-of-the-api-data), the action running, every action done |
| `POST /api/backups`, `POST /api/backups/:id/restore`, `DELETE /api/backups/:id` | backup, restore, delete (management password) |
| `GET /api/entities`, `DELETE /api/entities` | how many Orion entities are stored; [empty them](orion-notifications.html#emptying-the-entities) (management password) |

All of them except the Orion notifications and `GET /api/config` require a valid token, unless `authConfig.disableAuth` is true (Orion
cannot send one: see [Orion notifications](orion-notifications.html#no-token-on-the-notification-route)). The reset, the backup actions and the
emptying of the entities also require the [management password](authentication.html#management-password).

## Management page

The frontend page **Source connector** (logged users only) talks to these endpoints directly, using
`sourceConnectorBaseUrl` of its `config.json`.

![Source connector page](assets/img/source-connector.png)

### Rebuild keys, values and entries

The suggestions of the Advanced search (keys, values, key/value entries) are kept up to date while data is written. If
they drift (old data, a change of `datapointsNotIndexed`, an interrupted write), rebuild them:

```
POST /api/rebuild?mode=entries&connector=orion
```

| Parameter | Values |
|---|---|
| `mode` (required) | `entries`: keys / values / entries from the MongoDB collection; `postgres`: the PostgreSQL table becomes a mirror of the MongoDB collection (only `toPostgres` connectors); `all`: both |
| `connector` | `api` or `orion` (default both). MinIO is rebuilt by its synchronisation, not here |
| `origin` | only the records of this url (requires `connector`) |
| `keepLegacy` | `true`: don't remove the old keys / values / entries without connector |

It runs in background (202); `GET /api/rebuild` gives the state and the result. The records themselves are not
changed. Refused (409) while another rebuild, a reset or an API poll is running.

### Reset of the APIs

Deletes every record of the chosen APIs, incremental or not, and polls them again from the start. See
[Incremental APIs](incremental-apis.html#reset).

![Reset confirmation](assets/img/source-connector-reset-confirm.png)

### Backups of the API data

A backup copies the records of the APIs (`collections.api`) and the state of their incremental polls
(`incrementalstate`) into a **MongoDB database of their own** (`apiBackup.mongoDb`, default `<main database>_backups`;
MongoDB 4.4 or later, the copy is made by the server). The main database stays clean, and the Query-Engine never sees
the backups: it does not know that database, and nothing is copied into PostgreSQL, where its SQL runs (with the
reader user). The records of an interrupted poll are dropped before copying, as the next poll would do.

**Restore** puts a backup in place of the data, after a backup of the data as they are (kind "before a restore": it
can be undone): the records and the poll states are replaced (indexes kept), the pending poll marks cleared, keys /
values / entries of the API records rebuilt, and the PostgreSQL table rebuilt from MongoDB. The polls go on from the
date of the backup: the incremental APIs ask again what came after it. With the records in PostgreSQL only
(`toMongo: false`), its rows are backed up and restored instead.

| Detail | |
|---|---|
| where | Source connector page, or the endpoints above |
| password | `managementSecret`, in `X-Management-Secret`; not configured: disabled (403) |
| how many | `apiBackup.maxBackups` (default 10, 0: no limit): the oldest beyond it are deleted, never the one being restored |
| refused (409) | while a poll, a rebuild, a reset or another backup action runs |
| progress | backup and restore run in background (202), `GET /api/backups` says the action running or the last one |
| log | every action, in `apibackuplog` of the backup database (`GET /api/backups/log`) |

![Backups of the API data](assets/img/source-connector-backups.png)

### Orion notifications in queue

Shows the notification being processed and the waiting ones, refreshing every 3 seconds while the queue is not empty.
See [Orion notifications](orion-notifications.html#the-queue).

### Orion entities

How many Orion entities are stored, and a button to empty them (management password, then a confirmation), so that
every entity is mapped again: see [Emptying the entities](orion-notifications.html#emptying-the-entities). Disabled
while notifications are in the queue; not shown with a Source-Connector without `GET /api/entities`.

## Status log

Every HTTP request of the Source-Connector is recorded: see [Status log](status-log.html).
