---
layout: default
title: SQL connector
---

# SQL connector

The `sqlConnector` of the Source-Connector reads tables of **external databases** and stores each row as a document
of the `sql` collection: then the Advanced search, the suggestions, the aggregations and GraphQL find them like the
other data, with no schema to declare. Supported: **PostgreSQL**, **Redshift**, **MySQL**, **MariaDB**, **SingleStore**,
**SQL Server**, **Oracle** (12c and later), **ClickHouse**, **Snowflake**, **BigQuery**, **Apache Druid**, **Apache
Pinot**, **DuckDB**, **Exasol**, **Apache Ignite**, **Vertica**, **SAP HANA**, **IBM Db2** (11.1 and later), **InfluxDB 3**
(its SQL). And tables that are not SQL, read whole at every poll: **Google
Sheets**; **Delta Lake**, **Iceberg** and **Hudi** tables and **Hive** partitioned folders on MinIO / S3
([below](#tables-that-are-not-sql)); the metrics of **Prometheus** and the logs of **Loki**, the last stretch of time
at every poll ([below](#prometheus-and-loki)).

Each SQL database is a [plugin](development.html#plugins-pluginsid), a folder in `plugins/` of both backends
(`postgres`, `mysql`, `mssql`, `oracle`, `clickhouse`, `snowflake`, `bigquery`, `druid`, `pinot`, `duckdb`, `exasol`,
`ignite`, `vertica`, `hana`, `db2`, `influxdb`), and so is each table that is not SQL (`googlesheets`, `deltalake`,
`iceberg`, `hive`, `hudi`, `prometheus`, `loki`): `plugins.disabled` in the config turns one off, deleting its folder
removes it. A table of a database whose plugin is missing is not read (the log says why).

| `client` | Driver | Notes |
|---|---|---|
| `postgres`, `redshift` | `pg` | |
| `mysql`, `mariadb` | `mysql2` | `DECIMAL` values are text (exact) |
| `singlestore` | `mysql2` (its MySQL protocol) | as `mysql`, port 3306; its cloud wants `ssl: true`. A table configured as `mysql` / `mariadb` keeps working: `singlestore` only names its source `singlestore://…` |
| `mssql` | `tedious` | TLS on by default: `ssl: false` to turn it off, `options: { trustServerCertificate: true }` for a self-signed certificate |
| `oracle` | `oracledb` (thin mode, no Instant Client) | the column names come back in capitals; `connection.database` is the service name |
| `clickhouse` | `@clickhouse/client` (its HTTP interface) | port 8123, `ssl: true` for https (8443); user `default` when not given; dates as dates (UTC), 64-bit integers as numbers when exact, else text; the params typed from their value (`{p1:Int64}`, `DateTime64(3)`, `String`) |
| `snowflake` | `snowflake-sdk`, **not installed with the suite** | `host`: the account (`xy12345.eu-central-1`, or the whole `….snowflakecomputing.com`); `database`; `options`: `warehouse`, `schema`, `role`, or `authenticator` / `privateKey` instead of the password. Column names in capitals unless quoted |
| `druid` | none (its SQL API over HTTP) | `host`: the router (or the broker), port 8888, `ssl: true` for https (or `host` a whole `https://…` address); no `database`; `user` / `password`: basic auth. The params typed (`TIMESTAMP`, `BIGINT`, `VARCHAR`…), time zone UTC; `options.context`: more query context |
| `pinot` | none (the SQL API of the broker) | `host`: the broker, port 8099; no `database`. Its API takes no params: the values are written in the SQL (text quoted, dates as milliseconds). The multi-stage engine (subqueries, `query` too); `options.multistage: false` for the single-stage one (`table` only) |
| `duckdb` | `@duckdb/node-api`, **not installed with the suite** | `database`: the database file, on the computer (or in the container) of the services; opened read only; no `host` |
| `exasol` | `@exasol/exasol-driver-ts` (WebSocket), **not installed with the suite** | `host` (also a connection string, `exa1..3:8563`), port 8563; `database`: the schema (optional, `OPEN SCHEMA`); `options`: those of the driver, e.g. `validateServerCertificate: false` |
| `ignite` | `apache-ignite-client` (thin client), **not installed with the suite** | `host` (several separated by commas), port 10800; `database`: the schema (default `PUBLIC`); `options.cache`: the cache the queries are sent through (default that of the table, `SQL_<SCHEMA>_<TABLE>`: needed with a `query`) |
| `vertica` | `vertica-nodejs`, **not installed with the suite** | port 5433; `ssl: true` (TLS `require`) or the `tls_mode` (`"verify-full"`…) |
| `hana` | `hdb` (pure JavaScript), **not installed with the suite** | port 30015 (SAP HANA Cloud: 443 with `ssl: true`); `database`: the tenant (optional, with the port of the system database, 3xx13); `table` as `SCHEMA.TABLE` (unquoted names are in capitals); `ssl: true` or TLS options (`ca`…) |
| `db2` | `ibm_db`, **not installed with the suite** (it downloads the Db2 CLI driver from IBM when installed; built for glibc, so it may not work on the alpine images) | port 50000; `ssl: true`: `Security=SSL`; `options`: more keywords of the connection string (`{ CurrentSchema: "APP" }`); pages with `OFFSET … FETCH` (Db2 11.1 and later). Column names in capitals unless quoted |
| `influxdb` | none (the SQL API of InfluxDB 3, `/api/v3/query_sql`) | port 8181, `ssl: true` for https; `database`: the database; `token`: a database token (read only); `table` a measurement. Its `time` column as a date (to the millisecond), good as `incrementalColumn`. Its API takes named params only, in the `WHERE` (`$p1`…). InfluxDB 1.x / 2.x have no SQL: not supported |
| `bigquery` | `@google-cloud/bigquery`, **not installed with the suite** | `host`: the project; `database`: the dataset (the default one of the queries: `table: "events"` or `"dataset.events"`); `options`: `keyFilename` or `credentials: { client_email, private_key }` of a service account that can read, `location`. TIMESTAMP as dates, DATE / DATETIME / TIME as text, INT64 numbers when exact |

The drivers of Snowflake, BigQuery (large: about 130 MB with their dependencies), DuckDB, Exasol, Ignite, Vertica, SAP
HANA and Db2 are not in the `package.json`: install them only where those databases are read (`snowflake-sdk`,
`@google-cloud/bigquery`, `@duckdb/node-api`, `@exasol/exasol-driver-ts`, `apache-ignite-client`, `vertica-nodejs`,
`hdb`, `ibm_db`), in the Source-Connector (it reads the tables) and in the Query-Engine (its Simple search).

- **Docker**: the `Dockerfile` of both has the build arg `SQL_DRIVERS`, empty by default. In the `.env` next to the
  `docker-compose.yml` (its `build` passes it on) `SQL_DRIVERS=snowflake-sdk` (or `"snowflake-sdk
  @google-cloud/bigquery"`), then `docker compose build`; or `docker build --build-arg SQL_DRIVERS=snowflake-sdk .`.
  With the images of Docker Hub, an image of your own on top of them:
  ```dockerfile
  FROM engineeringopsilab/source_connector:latest
  RUN npm install --no-save --omit=dev snowflake-sdk
  ```
- **Without Docker**: the [guided setup](setup.html) has a button **Install the driver** on the tables of those
  databases (it runs `npm install --no-save --omit=dev <driver>` in `Source-Connector` and `Query-Engine`), or the same
  command by hand. Then restart both. `--no-save` leaves `package.json` as it is, so a later `npm ci` or `npm install`
  removes the driver: install it again after them.

Without them a table of that kind is not read and the log says which package is missing. They are tested with fakes
of their API (`test/sqlCloud.test.js`, `test/sqlNewClients.test.js`, `test/sqlEnterprise.test.js`; DuckDB with its real driver when installed):
the first run on a real server is worth a look at the log. Druid, Pinot and InfluxDB are tested with fakes of their API too; Vertica, SAP HANA and Db2 with fakes of their drivers.

## Tables that are not SQL

`client` `googlesheets`, `deltalake`, `iceberg`, `hudi`, `hive` (`utils/tableSources.js`): a `table`, no `query` and no
`incrementalColumn`; every poll reads the whole table and replaces what was stored for it (`idColumn` as for the
others).

| `client` | Connection | `table` |
|---|---|---|
| `googlesheets` | `database`: the id of the spreadsheet (`docs.google.com/spreadsheets/d/<id>/`); `apiKey` (a sheet anyone with the link can see), or a service account the sheet is shared with: `options.credentials` (`{ client_email, private_key }`) or `options.keyFilename` | the sheet (`"Sheet1"`) or a range (`"Sheet1!A1:F"`). The first row holds the names of the columns (an empty one: its letter, a repeated one: `name_2`); empty rows and cells are left out; numbers as numbers, dates as the sheet shows them |
| `deltalake` | MinIO / S3: `host`, `port`, `ssl`, `user` the access key, `password` the secret key, `database` the bucket | the folder of the table (the one with `_delta_log`). The Parquet files of the current version (the last checkpoint, then the commits after it), with the values of the partition columns. Not supported, with an error: deletion vectors, column mapping |
| `hudi` | as `deltalake` | the folder of the table (the one with `.hoodie`). Copy-on-write: the base file of the latest completed commit of each file group; the groups replaced by clustering or insert overwrite and the failed writes left out. Every table version (timeline in `.hoodie/` or `.hoodie/timeline/`). Merge-on-read only when compacted (without log files: an error otherwise). The `_hoodie_*` columns are kept |
| `hive` | as `deltalake` | the folder of the table, partitioned Hive style (`year=2026/city=Rome/…`), without a metastore: every Parquet file in it (with `.parquet` or not), the partition columns from the folders (as text, `__HIVE_DEFAULT_PARTITION__` null); hidden files and folders (`_SUCCESS`, `.crc`, `_temporary`) left out. Not supported: ORC, text and the other formats |
| `iceberg` | as `deltalake` | the folder of the table (the one with `metadata/`). The Parquet data files of the current snapshot (metadata file, manifest list, manifests). Not supported, with an error: row-level deletes (delete files), data files other than Parquet. No catalog is needed: the files are read directly |

```js
sqlConnectorConfig: { tables: [
  { name: "Budget", client: "googlesheets", connection: { database: "1AbC…", apiKey: "…" }, table: "2026!A1:H" },
  { name: "Sales", client: "deltalake", connection: { host: "minio", port: 9000, user: "…", password: "…", database: "lake" }, table: "warehouse/sales" },
  { name: "Sensors", client: "iceberg", connection: { host: "minio", port: 9000, user: "…", password: "…", database: "lake" }, table: "warehouse/db/sensors" }
] }
```

## Prometheus and Loki

`client` `prometheus` and `loki` (`utils/tableSources.js`, their HTTP APIs, no driver): a `query` (PromQL / LogQL) and
its `name`, no `table` and no `incrementalColumn`. Every poll reads the last `range` of time (up to now) and replaces
what was stored for it; with `incremental: true` the rows are added instead, only the new ones at each poll
([below](#incremental-prometheus-and-loki)).

| | `prometheus` | `loki` |
|---|---|---|
| API | `/api/v1/query_range` (Thanos, Mimir, VictoriaMetrics answer the same) | `/loki/api/v1/query_range` |
| `query` | PromQL, e.g. `rate(http_requests_total[5m])` | LogQL, e.g. `{app="api"} \|= "error"`; or a metric query (`count_over_time(...)`), read as Prometheus |
| `range` | the stretch of time read, `30m`, `6h`, `7d` (default `1h`) | the same |
| `step` | a point every…, default `range` / 1000 (at least 15 s: under the 11000 points of a series) | for the metric queries |
| `lag` | the end of the time read is now minus `lag` (e.g. `2m`): data that comes late is not lost | the same |
| `limit` | | log lines per request (default the `batchSize`; Loki allows 5000 by default, `max_entries_limit_per_query`): all the lines of the range are read, oldest first, one request after the other |
| A row | a point: the labels of the series (`__name__` too), `timestamp` (a date), `value` (a number; `NaN`, `+Inf` as text) or `histogram` (native histograms) | a log line: the labels of its stream, `timestamp` (a date), `timestampNs` (the nanoseconds, text), `line`, `metadata` (structured metadata, when Loki sends it apart) |

Connection: `host` the server (port 9090 / 3100, `ssl: true` for https) or its whole address with a path
(`https://monitor.example.org/prometheus`); `user` / `password`: basic auth; `token`: a bearer token; `tenant`: the
`X-Scope-OrgID` header (Loki, Mimir, Cortex with more tenants); `options.headers`: other headers; `options.timeout`
(ms). A label named as one of the columns of the row is kept as `label_<name>`. The source of the rows:
`prometheus://host:port/query/<name>`.

### Incremental (Prometheus and Loki)

`incremental: true`: every poll reads from where the one before stopped up to now (minus `lag`) and adds the rows to
those already stored, so the history grows (the source of the rows is the same: removing the table or changing its
name starts again). The first poll reads the last `range`, or from `startValue` (a date: `"2026-01-01"`, as far back
as the server keeps the data). The position is kept in the `incrementalstate` collection (`_id` the source,
`seriesPosition`), saved after every request:

- Prometheus: the points every `step` from the one after the last point asked (also when it had no data), so a point
  is never read twice; at most 10000 points per series in a request, a long time in more requests;
- Loki: the lines from the nanosecond after the end of the time read, a day per request (and `limit` lines at a time);
  a metric query as Prometheus.

A line (or a sample) that reaches the server after its time has been read is not read again: `lag` (e.g. `2m`, or more
with Loki agents that send in batches) leaves the last minutes to the next poll.

```js
sqlConnectorConfig: { tables: [
  { name: "API requests", client: "prometheus", connection: { host: "prometheus", port: 9090 }, query: "sum by (route) (rate(http_requests_total[5m]))", range: "24h", step: "5m" },
  { name: "API errors", client: "loki", connection: { host: "loki", port: 3100, tenant: "team-a" }, query: '{app="api"} |= "error"', range: "6h" },
  { name: "CPU history", client: "prometheus", connection: { host: "prometheus" }, query: "avg by (instance) (rate(node_cpu_seconds_total{mode!=\"idle\"}[5m]))", step: "5m", incremental: true, startValue: "2026-01-01", lag: "2m" }
] }
```

## Configuration

Source-Connector `config.js`:

```js
sourceConnectors: { ..., sqlConnector: true },
collections: { ..., sql: { mongo: "sql", toMongo: true, postgres: "sql_records", toPostgres: false } },
sqlConnectorConfig: {
  pollInterval: 1000 * 60 * 60 * 24,   // ms between polls
  batchSize: 1000,                     // rows per request
  tables: [
    {
      name: "Events of the municipality",
      client: "postgres",              // postgres | redshift | mysql | mariadb | singlestore | mssql | oracle | clickhouse | snowflake | bigquery
                                       // | druid | pinot | duckdb | exasol | ignite | vertica | hana | db2 | influxdb (and the not SQL ones above)
      connection: { host: "db.example.org", port: 5432, database: "city", user: "reader", password: "...", ssl: false },
      table: "public.events",          // or query (below)
      idColumn: "id",                  // optional: the sourceId of the documents
      incrementalColumn: "updated_at", // optional: only the new rows at each poll
      startValue: "2026-01-01",        // optional, with incrementalColumn: the first poll from this value (included)
      batchSize: 1000                  // optional, for this table
    },
    {
      name: "Open orders",             // a query needs a name: it is part of the source of its rows
      client: "mssql",
      connection: { host: "erp.example.org", database: "erp", user: "reader", password: "...", options: { trustServerCertificate: true } },
      query: "SELECT o.id, o.total, c.city FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'open'",
      idColumn: "id"
    }
  ]
}
```

Query-Engine `config.js`: the collection must be declared there too (same `mongo` name), or it is not searched:

```js
collections: { ..., sql: { mongo: "sql", toMongo: true, toPostgres: false } }
```

The frontend then shows a **Databases** pill in "Search in" (`collectionLabels.sql` in `config.json` for another
name). A user who had already chosen the collections finds it unselected: one click.

- `connection`: the same keys for every database (`host`, `port`, `database`, `user`, `password`, `ssl`); `options`
  is given to the driver as it is. The default ports: 5432, 5439 (Redshift), 3306, 1433, 1521.
- `table`: a plain name, `table` or `schema.table` (letters, digits, `_`, `$`, `#`); anything else (joins, filters,
  quoted names, reserved words) goes in `query`.
- `query`: one `SELECT` (or `WITH … SELECT`), without `;` and without `ORDER BY` (it is read as a subquery).
- **Use a database user that can only read.** Only `SELECT`s are sent, but the user is the real guarantee. The
  passwords stay in `config.js`: never in the documents, in the log or in `GET /api/config`.

## The documents

```json
{ "id": 12, "name": "Truffle fair", "updated_at": "2026-11-14T09:00:00.000Z",
  "source": "postgres://db.example.org:5432/city/public.events", "sourceId": 12, "datePolled": "2026-12-10T03:00:00.000Z" }
```

- every column as it comes from the driver: dates as dates, JSON columns as objects, binary values as base64 text, big
  integers as numbers when exact, else as text;
- `source`: the database and the table (`…/query/<name>` for a query), never the user or the password. In the Advanced
  search: `source` *Starts with* `mysql://` for every MySQL table, or the whole source for one table;
- `sourceId`: the value of `idColumn`; `datePolled`: the poll;
- a column named `source`, `sourceId` or `datePolled` is kept as `<name>_original`.

## How a poll reads a table

**Without `incrementalColumn`**: every poll reads the whole table, page by page (`batchSize` rows, ordered by
`idColumn` when there is one, so the pages are stable) and replaces what was stored for it: rows deleted in the
database disappear here too. The first page is read before anything is deleted, so a database that does not answer
leaves the stored rows as they were. Good for small tables, or tables without a column that grows.

**With `incrementalColumn`** (a date of the last change, or a growing id): only the rows after the last value read,
in its order. The position is saved after every page, in the `incrementalstate` collection (`_id` = the source), so
a poll that stops resumes from there.

- A page always ends with all the rows of its last value: rows with the same `updated_at` are never split between
  two pages (and never skipped).
- Dates are compared to the millisecond: the rows of the same millisecond (timestamps with microseconds) are read
  together.
- With `idColumn`, a row read again (its `updated_at` changed) **replaces** its document; without it, it is added
  again.
- Rows whose `incrementalColumn` is `NULL` are not read. Rows deleted in the database stay here.
- `startValue`: the first poll from it, included. For an Oracle `DATE` / `TIMESTAMP` column write a date
  (`startValue: new Date("2026-01-01")`): a text would be converted with the session's NLS format.
- To read a table again from the start: delete its documents (`source` = …) and its `incrementalstate` document.

A table with a wrong configuration, or a database that fails, is logged and skipped: the other tables are read.

## PostgreSQL

With `collections.sql.toPostgres: true` the rows are also copied to the `sql_records` table of the suite's
PostgreSQL (`name`, `data`, `record.from` = the source), like the API records, and the SQL queries of the
Query-Engine find them.

## Simple search

The Query-Engine searches these tables **live** in the Simple search (`simpleSearchOptions.sql`, on by default): the
database itself looks for the value in every column. The tables that are not SQL are read (at most
`simpleSearchOptions.maxTableRows`, 10000) and compared in the Query-Engine. It needs the same `sqlConnectorConfig.tables` in its config, and
the `sql` collection declared there. [Details](query-engine.html#simple-search-on-the-databases).

## GET /api/config

Lists the tables (`sqlTables`: name, kind of database, source, incremental) and whether the connector runs
(`sources.sql`), without connections or queries.
