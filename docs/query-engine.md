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
| **Simple search** | A word or value anywhere: MinIO files, and live the APIs of `apiConnectorConfig.apiUrls` (their [hidden fields](source-connector.html#hidden-fields-personal-data) as pseudonyms, with `hideFieldsSecret`) and (if enabled) Orion, as `simpleSearchOptions` says | `GET /api/query?value=…` with header `isRawQuery: yes` |
| **Advanced search** | Key / value filters (text, date range, or just a key: the field exists) on the MongoDB collections, optionally unwrapping arrays and extracting fields | `POST /api/query?<key>=<value>…` with `{ mongoQuery, page, collections }` in the body |
| **SQL** | The PostgreSQL tables (only the collections with `toPostgres`) | `POST /api/query` with `{ query }` |
| **GraphQL** | The Orion datapoints (`datapoints` query, cached) and the sources | `POST /graphql` |

What is left out of a search (a source disabled by the configuration, an API that did not answer, results cut) is
reported in the `X-Query-Warnings` response header (URI-encoded JSON) and shown by the frontend as a warning.

### Exists filters

A filter of type **Exists** in the Advanced search has a key and no value: it finds the documents that have that field,
whatever its value. The frontend sends `{ "$exists": true }` for the key (as text, as the date ranges, parsed by the
Query-Engine), with the file type as for the other filters: a top-level field, a field of the JSON or CSV rows, a
property of a GeoJSON feature. `{ "$exists": false }` (the field is missing) is accepted by the API too.

### Extract

`?extract=b.c` in the Advanced search (the **Extract** field of the frontend) keeps, of the object holding the selected
field, only that field: its siblings at the same level are left out, every other level stays as it is.

```text
[{ a: 1, b: { c: [1, 2, 3], d: 3 } }, { a: 2, b: { c: [3, 2, 1], d: 6 } }]   extract=b.c
[{ a: 1, b: { c: [1, 2, 3] } },       { a: 2, b: { c: [3, 2, 1] } }]
```

- Several paths, comma-separated (`?extract=b.c,b.e`, or `extract` repeated): at each level the fields of all the
  paths ending there are kept (`b: { c, e }`). A path may go on below another one (`b,b.c`: only `b`, with only `c`).
- An array along the path: each element. A JSON file is a document with its rows in `json`: `json.b.c` keeps `b.c` in
  every row. With **unwrap** the paths are those of the unwrapped results (`b.c` of the rows, `properties.village` of
  the features unwrapped from a GeoJSON).
- An object on the path without the selected field: its other fields are left out all the same (`b: {}`). A result
  without the object leading to the field (no `b`, or `b` not an object): as it is.
- The fields the Query-Engine adds to a result (`_collection`, `unWrappedFrom`) always stay (with a path of one field,
  e.g. `extract=b`, the rest of the result is left out, `../<field>` of unwrap included).
- Only the fields change: the results, the pages and the limits are the same as without it. It is not a filter: to
  get only the results that have the field, add an Exists filter on it. A bad path (`b..c`): 400.

Implementation: `api/services/extract.js`.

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

The results can be restricted to some collections: `api`, `orion`, `minio` (`collections` in the body, or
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

There is no limit on the total: a client reads every result page by page, see
[Advanced search paging](advanced-search-paging.html).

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
