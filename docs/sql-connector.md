---
layout: default
title: SQL connector
---

# SQL connector

The `sqlConnector` of the Source-Connector reads tables of **external databases** and stores each row as a document
of the `sql` collection: then the Advanced search, the suggestions, the aggregations and GraphQL find them like the
other data, with no schema to declare. Supported: **PostgreSQL**, **Redshift**, **MySQL**, **MariaDB** (SingleStore
too, it speaks MySQL), **SQL Server**, **Oracle** (12c and later), **ClickHouse**, **Snowflake**, **BigQuery**.

| `client` | Driver | Notes |
|---|---|---|
| `postgres`, `redshift` | `pg` | |
| `mysql`, `mariadb` | `mysql2` | `DECIMAL` values are text (exact) |
| `mssql` | `tedious` | TLS on by default: `ssl: false` to turn it off, `options: { trustServerCertificate: true }` for a self-signed certificate |
| `oracle` | `oracledb` (thin mode, no Instant Client) | the column names come back in capitals; `connection.database` is the service name |
| `clickhouse` | `@clickhouse/client` (its HTTP interface) | port 8123, `ssl: true` for https (8443); user `default` when not given; dates as dates (UTC), 64-bit integers as numbers when exact, else text; the params typed from their value (`{p1:Int64}`, `DateTime64(3)`, `String`) |
| `snowflake` | `snowflake-sdk`, **not installed with the suite** | `host`: the account (`xy12345.eu-central-1`, or the whole `….snowflakecomputing.com`); `database`; `options`: `warehouse`, `schema`, `role`, or `authenticator` / `privateKey` instead of the password. Column names in capitals unless quoted |
| `bigquery` | `@google-cloud/bigquery`, **not installed with the suite** | `host`: the project; `database`: the dataset (the default one of the queries: `table: "events"` or `"dataset.events"`); `options`: `keyFilename` or `credentials: { client_email, private_key }` of a service account that can read, `location`. TIMESTAMP as dates, DATE / DATETIME / TIME as text, INT64 numbers when exact |

The drivers of Snowflake and BigQuery are large (about 130 MB with their dependencies) and are not in the
`package.json`: install them only where those databases are read, in the Source-Connector (it reads the tables) and in
the Query-Engine (its Simple search).

- **Docker**: the `Dockerfile` of both has the build arg `SQL_DRIVERS`, empty by default. In the `.env` next to the
  `docker-compose.yml` (its `build` passes it on) `SQL_DRIVERS=snowflake-sdk` (or `"snowflake-sdk
  @google-cloud/bigquery"`), then `docker compose build`; or `docker build --build-arg SQL_DRIVERS=snowflake-sdk .`.
  With the images of Docker Hub, an image of your own on top of them:
  ```dockerfile
  FROM engineeringopsilab/source_connector:latest
  RUN npm install --no-save --omit=dev snowflake-sdk
  ```
- **Without Docker**: the [guided setup](setup.html) has a button **Install the driver** on the tables of Snowflake and
  BigQuery (it runs `npm install --no-save --omit=dev <driver>` in `Source-Connector` and `Query-Engine`), or the same
  command by hand. Then restart both. `--no-save` leaves `package.json` as it is, so a later `npm ci` or `npm install`
  removes the driver: install it again after them.

Without them a table of that kind is not read and the log says which package is missing. They are tested with fakes
of their API (`test/sqlCloud.test.js`): the first run on a real account is worth a look at the log.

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
      client: "postgres",              // postgres | redshift | mysql | mariadb | mssql | oracle | clickhouse | snowflake | bigquery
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
database itself looks for the value in every column. It needs the same `sqlConnectorConfig.tables` in its config, and
the `sql` collection declared there. [Details](query-engine.html#simple-search-on-the-databases).

## GET /api/config

Lists the tables (`sqlTables`: name, kind of database, source, incremental) and whether the connector runs
(`sources.sql`), without connections or queries.
