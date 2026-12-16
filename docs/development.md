---
layout: default
title: Development guide
---

# Development guide

A map of the code for whoever changes it (people and AI assistants): what each part does, and which files a change
of a given kind touches. The rules of the project are in `CONTRIBUTING.md`, in the root of the repository;
how the services talk to each other is in [Architecture](architecture.html), how to run the tests in
[Testing](testing.html). Keep this page up to date with the code: `test/developmentGuide.test.js` of the
Source-Connector fails when a file of the backends is not named here.

## The parts

| Folder | What it is |
|---|---|
| `Source-Connector/` | Node.js service that reads the sources (MinIO, Orion, external APIs, other databases) and stores what it reads in MongoDB (one collection per connector) and, optionally, PostgreSQL |
| `Query-Engine/` | Node.js service that answers the searches of the frontend (Simple search, Advanced search, SQL, GraphQL) on what the Source-Connector stored, and reads some sources live (Simple search) |
| `frontend/` | Angular app (data-space-standalone): the searches, the status log, the configuration seen read only, the administration pages, the changelog |
| `setup/` | the guided setup (`setup.cmd` / `setup.sh`): a small local server and a page that write the configuration files of the three |
| `docs/` | this site (Jekyll): one page per topic, index in `docs/_data/navigation.yml` |

## Source-Connector

`index.js` starts the HTTP API (`api/routes/router.js` -> `api/controllers/controller.js` -> `api/services/service.js`)
and the connectors that are on in `sourceConnectors` of `config.js` (each one is required only when on).

### Connectors (`inputConnectors/`)

| File | Reads | Stored in (connector) |
|---|---|---|
| `minioConnector.js` | the files of MinIO buckets (JSON, CSV, GeoJSON, Parquet) | `minio` |
| `orionConnector.js` | the Orion (NGSI-LD) subscription: DCAT-AP distributions, then their data (through the Data Model Mapper when mapped) | `orion` (datapoints) |
| `apiConnector.js` | the external REST APIs of `apiConnectorConfig.apiUrls`: polls, pages, batch, incremental windows | `api` |
| `sqlConnector.js` | the tables of `sqlConnectorConfig.tables`: SQL databases (`utils/sqlClients.js`) and tables that are not SQL (`utils/tableSources.js`) | `sql` |
| `cassandraConnector.js` | Cassandra tables (`utils/nosqlClients.js`) | `cassandra` |
| `redisConnector.js` | Redis keys and streams (`utils/redisReader.js`) | `redis` |
| `mongodbConnector.js` | collections of other MongoDB servers, also with change streams | `mongodb` |
| `elasticsearchConnector.js` | Elasticsearch / OpenSearch indices | `elasticsearch` |
| `kafkaConnector.js` | Kafka topics (also Debezium) | `kafka` |
| `postgresConnector.js` | not a source: the PostgreSQL client where the records are copied (`toPostgres`) | |

### Utilities (`utils/`)

| File | What it does |
|---|---|
| `collections.js` | the collection (and PostgreSQL table) of each connector, `CONNECTORS`, the models |
| `sourceRecords.js` | storing records (MongoDB, PostgreSQL), shared by the API and Orion paths |
| `rowDocuments.js` | documents of the database connectors (a row / key / entry each), replace by pages, scheduling of the polls |
| `entriesStore.js` | the keys / values / entries of the suggestions, per origin |
| `sourceOrigins.js` | the `source` of the documents of the database connectors (never credentials) - shared |
| `sqlClients.js` | one adapter per SQL database (`CLIENTS`), optional drivers (`DRIVERS`), checks and SELECTs - shared |
| `tableSources.js` | tables that are not SQL: Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki - shared |
| `nosqlClients.js` | Cassandra, Redis, external MongoDB, Elasticsearch clients and checks - shared |
| `parquetFiles.js` | Parquet files as rows (hyparquet) - shared |
| `httpClient.js` | the HTTP client of both services (in place of axios) - shared |
| `dataMapper.js`, `dmmEndpoints.js` | the Data Model Mapper and the addresses of its APIs (`dmmBaseUrl`) - shared |
| `publicConfig.js` | `GET /api/config`: what anyone may see of the configuration (the Configuration page of the frontend) |
| `incrementalState.js`, `resetIncremental.js` | the windows of the incremental APIs, their reset |
| `snapshotRecords.js`, `pollStatus.js`, `apiBackups.js`, `hideFields.js` | non incremental API polls, the status of paginated polls, backups of the API data, pseudonyms of fields |
| `datapoints.js`, `datapointRules.js`, `distributionCheck.js`, `idraCatalog.js`, `requestQueue.js` | the Orion path: datapoints, their indexing rules, when a distribution is mapped again, Idra, notifications one at a time |
| `redisReader.js` | reading Redis (connector and live Simple search) |
| `rebuild.js`, `jobLocks.js` | rebuilding from the collections, and its coordination with the polls |
| `cacheRefresh.js` | asks the Query-Engine to refresh its cache when datapoints change |
| `requestLog.js` | every HTTP request saved in `statuslog` (the Status log page) |
| `managementSecret.js`, `keycloak.js`, `common.js` | the password of destructive operations, Keycloak, helpers |
| `collectionsMigration.js`, `formatsMigration.js` | one-off migrations (`scripts/`) |

## Query-Engine

`index.js` starts the HTTP API and GraphQL (`api/graphql/`: `typeDefs.js`, `resolvers.js`, `mount.js`, `sourcesQuery.js`).

| File | What it does |
|---|---|
| `api/services/service.js` | the queries: Advanced search, SQL on PostgreSQL, the collections |
| `api/services/simpleSearch.js` | Simple search: MinIO, the APIs, Orion live; its options (`simpleSearchOptions`) |
| `api/services/simpleSearchDatabases.js` | Simple search on the databases of the connectors (SQL, Cassandra, Redis, MongoDB, Elasticsearch, Kafka) |
| `api/services/aggregate.js`, `extract.js`, `unwrap.js`, `dateFilter.js`, `queryGuards.js` | the parts of the Advanced search and the guards of the MongoDB queries built from the request |
| `api/services/visibility.js`, `hideFields.js` | which results a user may see, pseudonyms of fields |
| `api/services/queryCache.js`, `cacheRefresh.js` | the versioned cache of the GraphQL queries and its refresh |
| `api/services/statusLog.js` | `GET /api/statuslog` and the ignored urls |
| `api/services/requestCancel.js` | stops the work of a request whose client went away (499) |
| `api/services/collections.js` | the collections of the Source-Connector (same names) |
| `api/services/translationService.js` | translations |
| `inputConnectors/minioConnector.js`, `inputConnectors/postgresConnector.js` | MinIO for the Simple search, PostgreSQL for the SQL queries |
| `utils/cacheMigration.js`, `utils/common.js` | import of the old cache, helpers |
| `utils/` shared files | below |

### Files shared by the two services

`utils/httpClient.js`, `utils/sqlClients.js`, `utils/nosqlClients.js`, `utils/sourceOrigins.js`, `utils/parquetFiles.js`,
`utils/dataMapper.js`, `utils/dmmEndpoints.js`, `utils/tableSources.js`: the same file in `Source-Connector/utils/` and
`Query-Engine/utils/`. Change one, copy it to the other: `Query-Engine/test/sharedFiles.test.js` fails otherwise.

## Frontend (`frontend/src/app/`)

| Folder | What it is |
|---|---|
| `home/`, `data-space/query-engine/` | the search page (Simple / Advanced / SQL / GraphQL) and its service |
| `status-log/`, `configuration/`, `source-connector/`, `cache/` | Status log, Configuration (read only, `GET /api/config`), administration of the Source-Connector, of the cache |
| `changelog/` | the Changelog page (`assets/changelog/`, Markdown per week, Italian and English) |
| `welcome/` | the welcome page of a new installation |
| `auth/`, `services/` | Keycloak login, the services that call the backends, `config.service.ts` (`assets/config.json`, template `config.template.json`) |
| `shared/` | layout (the menu on the left: `shared/layout/layout.component.ts`), topbar, theme, tables, notices, toasts |

Angular 22, modules (`standalone: false`), texts with ngx-translate (`assets/i18n/en.json`, `it.json`), tests with
vitest (`*.spec.ts`).

## Guided setup (`setup/`)

`server.js` (local server, only 127.0.0.1), `lib/configFile.js` (reads and writes `config.js` keeping comments and
order), `lib/files.js` (the files of the installation), `lib/checks.js` (the Test buttons), `lib/drivers.js` (Install
the driver), `ui/fields.js` (every step and field: where it is written, `targets` / `write`; the editors of the
entries, e.g. `SQL_ENTRY`), `ui/app.js` (the page), `ui/index.html`, `ui/style.css`.

## How to

### Add a database to the SQL connector

1. `utils/sqlClients.js` (Source-Connector), copied to the Query-Engine: an entry in `CLIENTS` (`driver`, `open`,
   `placeholder`, `page`, `defaultPort`, `quote`, `text`, `needs` when not host + database) and its `openXxx`
   (`query`, `columns`, `close`); the header comment. An optional driver: `DRIVERS` too.
2. `utils/sourceOrigins.js` (both): `NO_HOST` / `NO_DATABASE` when it has no host or no database.
3. `inputConnectors/sqlConnector.js`: the list of clients in the header comment.
4. Optional driver: `setup/lib/drivers.js` and `setup/test/drivers.test.js`; the comment of the two `Dockerfile`s.
5. Wizard: `setup/ui/fields.js`, `SQL_CLIENTS` (its label), `OPTIONAL_DRIVERS`, and the `when` of the fields it has or
   lacks (host, ssl, database, user...).
6. Docs: `docs/sql-connector.md` (list, table of clients, drivers), `docs/index.md`.
7. Tests: a fake of its driver or API (`Source-Connector/test/sqlNewClients.test.js`, `sqlEnterprise.test.js`).
8. Changelog.

### Add a table that is not SQL

As above, but the adapter is a section of `utils/tableSources.js` (`open` -> `{ pages(entry, size), close }`, a case
in `open()`), the entry in `CLIENTS` has `rows: true` and its own branch in `checkTable` when its configuration
differs; `sqlConnector.readAll` and the Simple search read it through `pages`. Wizard: `NOT_SQL` and its fields.
Tests: `Source-Connector/test/tableSources.test.js`, `seriesSources.test.js`, `Query-Engine/test/simpleSearchTables.test.js`.

### Add a connector (a new kind of source)

1. `Source-Connector/inputConnectors/<name>Connector.js` with `start()`; started in `index.js` under
   `sourceConnectors.<name>Connector` (off by default in `config.template.js`).
2. `utils/collections.js`: `CONNECTORS`, its default collection, `ORIGIN_FIELD`, its model.
3. `utils/sourceOrigins.js` (both): its origin; `utils/nosqlClients.js` (both) when its client is shared.
4. `utils/publicConfig.js`: its entries, without secrets.
5. Query-Engine: its Simple search in `api/services/simpleSearchDatabases.js` (with its limit in
   `simpleSearchOptions`), `config.template.js`.
6. Wizard: the connector in `CONNECTORS` and its entry editor in `setup/ui/fields.js`.
7. Frontend: `configuration/configuration.component.ts` (`CONNECTOR_LABELS`) and `services/source-connector.service.ts`
   (`CONNECTOR_KEYS`, its type).
8. `package.json` of both when its driver is always installed; else an optional driver.
9. Docs: a page (and `docs/_data/navigation.yml`), `source-connector.md`, `configuration.md`, `index.md`.
10. Tests (with a test server in `docker-compose.test.yml` or `.test-heavy.yml` when possible), changelog.

### Add a configuration key

1. `config.template.js` of the service (with a comment), the code that reads it (with a default: an existing config
   without the key must keep working).
2. Wizard: a field in `setup/ui/fields.js` (`targets`, `advanced: true` when rare).
3. `docs/configuration.md` and the page of its topic.
4. A key no code reads any more: removed from the templates; the wizard can remove it from the files
   (`{ file, path, remove: true }`).

### Add a frontend page

Component in its folder, declared in `app.module.ts`, route in `app-routing.module.ts`, menu item in
`shared/layout/layout.component.ts` (and its spec), texts in `assets/i18n/en.json` and `it.json`, a paragraph in
`docs/frontend.md`.

### Remove a connector or a database

The steps above backwards: every file of the checklist, its tests, its docs, its changelog line. Search its name in
the whole repository (`grep -ri <name>`) before committing.

## Tests

Backends: `npm test` in `Source-Connector` and `Query-Engine` (Node test runner), with the test databases of
`npm run test:db` (MongoDB, PostgreSQL, MariaDB, Redis, ClickHouse...) and `npm run test:db:heavy` (Elasticsearch,
Kafka, Cassandra). Setup: `npm test` in `setup`. Frontend: `npm test` (vitest) and `npm run test:types`. Details,
ports and environment variables: [Testing](testing.html).
