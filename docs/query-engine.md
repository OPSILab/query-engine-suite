---
layout: default
title: Query Engine
---

# Query Engine

The Query-Engine answers the queries of the frontend (and of any other client) over the data collected by the
Source-Connector. Every endpoint is under `/api` (`basePath` in the configuration), GraphQL under `/graphql`.

![Advanced search](assets/img/query-engine-advanced.png)

## Kinds of query

| Kind | Searches | Request |
|---|---|---|
| **Simple search** | A word or value anywhere: MinIO files, and live the APIs of `apiConnectorConfig.apiUrls` (their [hidden fields](source-connector.html#hidden-fields-personal-data) as pseudonyms, with `hideFieldsSecret`), (if enabled) Orion and the [databases of the connectors](#simple-search-on-the-databases), as `simpleSearchOptions` says | `GET /api/query?value=…` with header `isRawQuery: yes` |
| **Advanced search** | Key / value filters (text, date range, or just a key: the field exists) on the MongoDB collections, optionally unwrapping arrays and choosing the fields of the results | `POST /api/query?<key>=<value>…` with `{ mongoQuery, page, collections }` in the body |
| **SQL** | The PostgreSQL tables (only the collections with `toPostgres`) | `POST /api/query` with `{ query }` |
| **GraphQL** | The Orion datapoints (`datapoints` query, cached) and the sources | `POST /graphql` |

What is left out of a search (a source disabled by the configuration, an API that did not answer, results cut) is
reported in the `X-Query-Warnings` response header (URI-encoded JSON) and shown by the frontend as a warning.

The live Simple search asks the sources at every search, so its time depends on how many sources are on and on how
much data they give, whatever their kind (a large file on MinIO weighs as much as a large dataset elsewhere). Orion is
a case of its own only in what it holds: its entities are metadata (`DistributionDCAT-AP`) with the url of the data,
so a search downloads the data each entity refers to (at most `maxOrionEntities` of them) and, with a map, has them
mapped by the Data Model Mapper first: a step more, as long as those data are large. That is why
`simpleSearchOptions.orion` is off by default.

### Simple search on the APIs with a mapID

The Source-Connector stores the answer of an [API with a mapID](source-connector.html#apis-mapped-by-the-data-model-mapper)
mapped by the Data Model Mapper. The Simple search reads the APIs live: `simpleSearchOptions.api` as an object chooses
what it searches in them.

```js
simpleSearchOptions: {
  api: { enabled: true, mappedApis: "live" }   // "live" (default): the answer as it is; "mapped": as it is stored
}
```

- `"mapped"`: the same request to the mapper (`mapEndpoint`, the token of `authConfig` as for Orion) at every
  search: slower, the same records as those stored; each result has `record.mapID`. A mapper that fails: `API_ERROR`.
- An API can choose for itself in `apiUrls`: `simpleSearch: "live"` or `"mapped"` (`false`: never searched).
- `api: true` / `false` as before.

### Simple search on the databases

The tables and sources of the Source-Connector's [SQL](sql-connector.html), [Redis and Cassandra](cassandra-redis-connectors.html),
[MongoDB](mongodb-connector.html), [Elasticsearch / OpenSearch](elasticsearch-connector.html), [Kafka](kafka-connector.html) connectors are searched **live** too, like the APIs (not their copies in MongoDB): the Query-Engine reads the same
blocks of its own config (`sqlConnectorConfig.tables`, `redisConnectorConfig.sources`, `cassandraConnectorConfig.tables`,
`mongodbConnectorConfig.sources`, `elasticsearchConnectorConfig.indices`, `kafkaConnectorConfig.topics`;
one `config.js` can serve both backends) and connects with the same code (`utils/sqlClients.js`, `utils/nosqlClients.js`,
`utils/sourceOrigins.js`: the same files in both, `test/sharedFiles.test.js` checks it). The collection must be
declared (`collections.sql` / `redis` / `cassandra` / `mongodb` / `elasticsearch` / `kafka`), selected in "Search in", and the visibility public (public data,
as the APIs).

| `simpleSearchOptions` | Default | How |
|---|---|---|
| `sql` | `true` | the database searches: `LIKE %value%` on every column as text (the columns read first with a `SELECT` of no row), at most `maxResults` rows per table (`SQL_TRUNCATED`); then the same comparison as for every source (the value in the JSON of the row, exact case); Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus and Loki (not SQL): their rows read, at most `maxTableRows` (10000), and compared here (`SQL_TRUNCATED` beyond) |
| `redis` | `true` | the keys of the pattern (`SCAN`, at most `maxRedisKeys`, 10000) and the latest `maxStreamEntries` (1000) entries of a stream, read and compared here (`REDIS_TRUNCATED`) |
| `cassandra` | `false` | the rows of the table, at most `maxCassandraRows` (10000), read and compared here: Cassandra has no `LIKE` (`CASSANDRA_TRUNCATED`) |
| `mongodb` | `false` | the documents of the filter, at most `maxMongoDocs` (10000), read and compared here: no search in every field without a text index (`MONGODB_TRUNCATED`) |
| `elasticsearch` | `true` | the index searches: the query of the source and the value as words in every field (`simple_query_string`) or inside a word (`*value*`), at most `maxResults` hits per index (`ELASTICSEARCH_TRUNCATED`) |
| `kafka` | `false` | the latest `maxKafkaMessages` (1000) messages of every partition, read by a consumer of a group of its own (nothing committed; a few seconds to join) and compared here; `upsert` / `debezium`: the latest of each key, the deleted ones left out (`KAFKA_TRUNCATED`: older messages, or not all read within `timeout`) |

Each result: `raw` (the row, key or entry, as the connector would store it), `name` (the table / source), `source`
(the same as in the documents, never the credentials), `record: { from, sql | redis | cassandra | mongodb | elasticsearch | kafka: <name> }`. A table or
source with `simpleSearch: false` is never searched (`…_EXCLUDED`); a connector turned off with tables configured:
`…_DISABLED`; a wrong configuration `…_CONFIG`, a failure or `timeout` `…_ERROR`: the other sources are searched
anyway. Use database users that can only read.

### Exists filters

A filter of type **Exists** in the Advanced search has a key and no value: it finds the documents that have that field,
whatever its value. The frontend sends `{ "$exists": true }` for the key (as text, as the date ranges, parsed by the
Query-Engine), with the file type as for the other filters: a top-level field, a field of the JSON or CSV rows, a
property of a GeoJSON feature. `{ "$exists": false }` (the field is missing) is accepted by the API too.

### Other filters, at least one filter, same element

The other value types of the frontend send MongoDB read operators for their key, as text (the Query-Engine parses them
and allows only read operators, `api/services/queryGuards.js`):

| Value type | Sent |
|---|---|
| Number | `{ "$gte": 10, "$lte": 100 }` (one bound is enough; numbers only) |
| One of | `{ "$in": ["IT", "FR", "2020", 2020] }` (a value that is a number: also as a number) |
| Not equal | `{ "$ne": "ok" }`, or `{ "$nin": ["500", 500] }` for a number |
| Contains / Starts with | `{ "$regex": "<text, special characters escaped>", "$options": "i" }` (`^` first for Starts with) |
| Missing | `{ "$exists": false }` |

**Numbers, true, false, null.** A String value that is a number (`2020`, `1.5`) or `true` / `false` / `null` finds both the value and the same text (`{ "$in": ["2020", 2020] }`): the numbers of a JSON file and the values of a CSV file, which are always text. The operators above are sent as JSON and keep their types.

**At least one filter.** `"match": "any"` in the body: the documents that match **one** of the filters (default
`"all"`: every one). Each filter is looked for as with its file type alone; the date filters are then checked exactly
by MongoDB (`dateFilter.mongoDateCondition`), also in the list of documents; a date filter with an index in its path:
400. With unwrap, the rows are not filtered by the date filters (a document may be found by another filter).

**Same element.** `"sameElement": "data"` in the body: the filters on `data.<field>` (not the date filters) must hold
on the **same element** of the array `data` (`{ data: { $elemMatch: { … } } }`), not on different ones: `data.status`
error and `data.code` 500 in the same row. With the JSON / CSV file types, inside the rows as the other fields; not
with GeoJSON (400). Both options apply to the aggregations too.

### Fields of the results: select, extract, narrow

Three options of the Advanced search (the **Fields of the results** row of the frontend), one per request, with dotted
paths of fields. With `[{ a: 1, source: "https://api/x", b: { c: [1, 2, 3], d: 3 } }]` and the path `b.c`:

| Option | Result | |
|---|---|---|
| `?select=b.c` | `{ b: { c: [1, 2, 3] } }` | only those fields, with their structure (as a MongoDB projection; `_id` stays) |
| `?extract=b.c` | `{ value: [1, 2, 3], extractedFrom: "b.c", onTopLevel: { source: "https://api/x" } }` | the value of one field, with the important fields of its document |
| `?narrow=b.c` | `{ a: 1, source: "https://api/x", b: { c: [1, 2, 3] } }` | only the selected field at its own level, every other level as it is |

- `select` and `narrow`: several paths, comma-separated (`b.c,b.e`) or the option repeated. `extract`: one path.
- They work on the results as returned: after **unwrap**, the paths are those of the unwrapped results (`b.c` of the
  rows, not `json.b.c`). A JSON file is a document with its rows in `json`.
- An array along the path: `select` keeps each of its objects with only the path (the other elements left out),
  `narrow` narrows each element, `extract` gives the list of the values (as MongoDB reads a path: one result per
  document; one result per row: unwrap the array, then extract on the rows).
- `extract`: an object gives its fields (instead of `value`); a result without the field is left out. `onTopLevel`:
  the fields of `queryOptions.onTopLevelFields` at the top of the document (default `source`, `sourceId`, `fromUrl`,
  `name`, `datePolled`) and, for the records of an incremental API (`apiConnectorConfig.apiUrls`, found by `source`),
  the dates of the request that returned them (`incrementalParams.startDateParam` / `endDateParam`, which the
  Source-Connector adds to the records). After unwrap: the fields of the document (the `../` fields of the row).
- `narrow`: several paths ending at one level keep all their fields (`b: { c, e }`); an object on the path without the
  selected field loses its other fields all the same (`b: {}`); a result without the object leading to the field
  stays as it is.
- The fields the Query-Engine adds (`_collection`, `unWrappedFrom`) always stay. The pages and the limits are those of
  the documents (or of the unwrapped rows): `extract` can give fewer results than the page size. These options are
  not filters: to get only the results that have a field, add an Exists filter. A bad path (`b..c`) or two options in
  one request: 400.

Implementation: `api/services/extract.js`.

### Sort and aggregations

**Sort.** `sort` in the body orders the documents: `[{ "field": "dimensions.time", "order": "desc" }, …]` (or
`{ "dimensions.time": -1 }`), at most 3 fields, then `_id` as without it, so that the pages follow each other.
Without an index on the field MongoDB sorts in memory: beyond its limit (100 MB) the request gets 400, unless
`queryOptions.allowDiskUse` is true.

**Aggregations.** `aggregate` in the body gives, instead of the documents, a summary of **all** the documents the
search finds (the same filters, file type, collections and visibility), one collection at a time, merged. Not with
`page`, `unwrap`, `select` / `extract` / `narrow` or `sort` (400): they are for the list of documents.

| `aggregate` | Answer |
|---|---|
| `{ "type": "count" }` | `{ type, total, collections: { api: 2, orion: 5 } }` |
| `{ "type": "distinct", "field": "dimensions.geo", "sort": "count" \| "value", "limit": 100 }` | `{ type, field, values: [{ value, count }], hasMore }`: the values of the field with how many times each one is there; arrays along the path opened, missing and null values left out |
| `{ "type": "stats", "by": ["dimensions.geo", "created:month"], "measures": [{ "op": "avg", "field": "value" }], "sort": { "by": "avg(value)", "order": "desc" }, "limit": 100, "timezone": "Europe/Rome" }` | `{ type, by, measures, groups: [{ "dimensions.geo": "IT", "created:month": "2026-11", count, "avg(value)" }], hasMore }`: grouped by the fields of `by` (none: one group of all), with the count and `sum` / `avg` / `stdDev` (population, of the numbers), `min` / `max` (of the values), `distinct` (how many different values); sorted by count (default), a field of `by` or a measure. A field of `by` with `:day`, `:week`, `:month`, `:year` (or `{ "field", "period" }`): its value read as a date (as the date filters) and grouped by that period (`2026-11-16`, `2026-W47` ISO week, `2026-11`, `2026`) in `timezone` (default UTC); not a date: `null` |
| `{ "type": "fields", "documents": 10000, "limit": 100 }` | `{ type, documents, sampled, fields: [{ path, count, types: { string: 12, number: 3 } }], hasMore }`: the fields of the documents found (the first `documents` of each collection, at most 100000; `sampled`: there may be more), with how many documents have each one and with which types (the numbers as `number`); through objects and arrays, 8 levels; sorted by count |
| `{ "type": "sample", "size": 20 }` | `{ type, results }`: `size` documents found at random (`$sample` in each collection, merged and shuffled), each with `_collection` |
| `{ "type": "pipeline", "stages": [ … ] }` | `{ type, results, hasMore }`: an aggregation pipeline of MongoDB run after the search, each result with `_collection` |

- `limit`: 1 to `advancedSearchMaxResults`, default 100. Each collection gives at most `advancedSearchMaxResults`
  values or groups: with more collections and more than that in one of them the merge may miss some
  (`GROUPS_TRUNCATED` warning).
- Date filters: exact, as in the list of documents. MongoDB is asked for the wider range (see
  [Date filters](#date-filters)), then a stage checks the dates of the documents found as the Query-Engine does
  (`dateFilter.mongoDateCondition`: BSON Date, `YYYY-MM-DD`, with a time, `Z` or an offset, without zone in the time
  zone of the Query-Engine). Only a path with an index (`data.0.created`) cannot be checked so: the wider range is
  counted (the day before the range and up to two days after it), with a `DATE_FILTER_APPROXIMATE` warning. A text
  that only JavaScript reads as a date (an impossible day such as `02-30`, an offset without minutes) never matches
  here.
- **Pipeline.** Its first stage is always the `$match` of the search and of the visibility (added by the
  Query-Engine), its last a `$limit` (`advancedSearchMaxResults` per collection, `RESULTS_TRUNCATED` beyond). Only
  these stages: `$match`, `$project`, `$addFields` / `$set`, `$unset`, `$unwind`, `$group`, `$sort`, `$limit`, `$skip`,
  `$count`, `$sortByCount`, `$bucket`, `$bucketAuto`, `$facet`, `$replaceRoot` / `$replaceWith`, `$sample`,
  `$setWindowFields`, `$densify`, `$fill`. Never, at any depth: what writes (`$out`, `$merge`), reads other
  collections (`$lookup`, `$graphLookup`, `$unionWith`), runs code (`$function`, `$accumulator`, `$where`) or tells
  about the server (`$currentOp`, `$collStats`, `$indexStats`, `$$USER_ROLES`…): 400 before anything is run. An
  invalid pipeline for MongoDB: 400 with its message. `queryOptions.advancedSearchPipeline`: `"logged"` (default: only
  with authentication on), `true` (also with `disableAuth`), `false` (never, 403).
- Every aggregation is stopped by `mongoMaxTimeMS` (504); grouping or sorting beyond the memory of MongoDB: 400,
  unless `queryOptions.allowDiskUse`.
- `GET /api/collections` lists the aggregations offered (`aggregations`: count, distinct, stats, and pipeline if
  allowed): the frontend offers only those.

Implementation: `api/services/aggregate.js`, `service.aggregateQuery`.

### Date filters

A filter of type **Date** in the Advanced search sends `{ "$gte": <from>, "$lt": <to> }` (ISO strings, UTC) for its
key: the start included, the end **excluded**, so that from a midnight to the next one is exactly that day (the API
also accepts `$gt` and `$lte`). The key is the path of the field from the top of the document, through arrays, as for the other filters: for an
API answer `{ data: [{ record: { created_at, … } }, …] }`, `data.record.created_at`.

- One bound is enough (from only, or to only); none: no filter.
- The stored value is read as a date: a BSON Date, or a text beginning with `YYYY-MM-DD` in any ISO 8601 form (with
  or without time, milliseconds, `Z` or an offset). Other values (`16/11/2026`, numbers) never match. A text without
  `Z` or offset is read in the time zone of the Query-Engine.
- Both bounds hold for the **same** value: a document matches when one element of `data` was created in the range,
  not when one element is after the start and another before the end.
- With **unwrap**, only the elements of the unwrapped arrays in the range are returned (rows of other arrays, and the
  filters on fields outside the arrays, are checked on the document). `unwrapPath` may be empty or `data`: the key is
  the same.
- JSON / CSV file types: the field may be in the rows (`json.<key>`, `csv.<key>`), as the other fields. GeoJSON: the
  bounds are compared by MongoDB as they are (as text with text values).

The frontend's dates (`datetime-local`) are in the time zone of the browser, or in UTC with the **UTC** box of the
filter checked (as the dates of the data, usually: `…Z`); either way they are sent in UTC. E.g. the records created on
the 16th (UTC): UTC checked, from 16th 00:00 to 17th 00:00. Implementation: `api/services/dateFilter.js` (MongoDB is asked for a range one day
wider, the documents found are then checked as dates).

### Collections

The results can be restricted to some collections: `api`, `orion`, `minio`, and the other connectors of the
Source-Connector declared in `config.collections` (e.g. `sql`, the [rows of external databases](sql-connector.html),
`cassandra`, `redis` ([Cassandra and Redis](cassandra-redis-connectors.html)):
`sql: { mongo: "sql", toMongo: true }`; not declared, they are unknown) (`collections` in the body, or
`?collections=api,minio` for the suggestions). `GET /api/collections` tells the frontend which ones exist, which are
searched by default (`queryOptions.defaultCollections`), which are in PostgreSQL, and the highest page sizes accepted.
A request without `collections` (older clients) searches the default ones.

### Limits

| Setting (`queryOptions`) | Meaning |
|---|---|
| `advancedSearchMaxResults` (1000) | highest page size of the Advanced search, and number of results without a page |
| `suggestionsMaxResults` (500) | highest page size of the keys / values / entries suggestions |
| `graphQLDefaultLimit` / `graphQLMaxLimit` | documents returned by GraphQL sources without / with a limit |
| `mongoMaxTimeMS` (900000) | MongoDB stops a query after this time; the request gets 504 |
| `advancedSearchPipeline` (`"logged"`) | aggregation pipelines of the Advanced search: only with authentication on, `true` always, `false` never |
| `allowDiskUse` (`false`) | sorts and aggregations may use the disk of MongoDB beyond its memory limit, instead of failing |

There is no limit on the total: a client reads every result page by page, see
[Advanced search paging](advanced-search-paging.html).

### A request cancelled by its client

When the client goes away before the answer (the **Cancel** of the frontend aborts its request, a closed tab, a
stopped `curl`), the Query-Engine stops the work of that request instead of letting it run up to `mongoMaxTimeMS`:

- **MongoDB**: every query of the searches (Advanced search, aggregations, GraphQL, suggestions) carries the comment
  `qe-request:<id>` of its request; the operations with that comment are found with `$currentOp` and stopped with
  `killOp`. The user of the Query-Engine kills its own operations, no special role needed; MongoDB 4.2 and later
  (4.4 too). A query that had not started yet does not start.
- **PostgreSQL** (SQL query): taken out of the queue of the connection, or stopped with `pg_cancel_backend` from a
  short connection of the same user.
- **Simple search**: the live requests (APIs, Orion, Data Model Mapper) are aborted, no other MinIO file is read. The
  live searches of the databases of the connectors end by themselves (they read a bounded number of rows).

The log says `Request cancelled by the client: <method> <url>, <n> MongoDB operations stopped`. Behind nginx the
cancel reaches the Query-Engine as it is (`proxy_ignore_client_abort` off, its default). The code:
`api/services/requestCancel.js`.

## Endpoints

| Endpoint | Who | Purpose |
|---|---|---|
| `GET /api/query`, `POST /api/query` | logged user | the queries above |
| `GET /api/query/simple/limits` | logged user | what the Simple search leaves out by configuration |
| `GET /api/collections` | logged user | collections and limits |
| `GET /api/keys`, `/api/values`, `/api/entries`, `/api/keys/notIndexed` | logged user | suggestions, one page at a time (`limit`, `skip` → `{ items, hasMore }`) |
| `POST /graphql` | logged user (open with `disableAuth`) | GraphQL |
| `GET /api/listCache`, `/api/backupCache`, `/api/restoreCache` | logged user | [cache](cache.html) management |
| `POST /api/resetBackup` | logged user + management password | delete a cache backup |
| `POST /api/minio/resetCache` | administrator | deactivate the active cache versions |
| `GET /api/statuslog`, `/api/statuslog/ignored` | anyone (credentials hidden from non-administrators) | [status log](status-log.html) |
| `POST` / `DELETE /api/statuslog/ignored` | administrator | ignore a url or a prefix / list it again |

"Logged user", "administrator" and what changes with authentication disabled are explained in
[Authentication](authentication.html).

GraphQL is served by Apollo Server 5 (`@apollo/server`): send the queries as `POST` with
`Content-Type: application/json`, as the frontend does. Apollo's CSRF prevention refuses a `GET` (or a `POST` with a
form or text body) without the header `apollo-require-preflight` (any value): `400`. Invalid arguments (e.g.
`limit: 0`) answer with `extensions.code: "BAD_USER_INPUT"`.

## Visibility and bucket

Every query carries a `visibility` header (`private` by default, `shared`, `public`). For private data the
Query-Engine needs the user's bucket and prefix: it asks `authConfig.userInfoEndpoint` with the user's token
(`{ pilot, username, email }` → bucket = `pilot`, prefix = `<email>/<defaultInputFolderName>`). If that endpoint is not
configured or fails, it uses `minioConfig.defaultBucket` and the e-mail of the token as prefix. The frontend never
needs to know the bucket.
