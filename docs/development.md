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
| `Query-Engine/` | Node.js service that answers the searches of the frontend (Simple search, Advanced search, SQL, GraphQL, and the AI search that proposes them) on what the Source-Connector stored, and reads some sources live (Simple search) |
| `frontend/` | Angular app (data-space-standalone): the searches, the status log, the configuration and the plugins seen read only, the administration pages, the changelog |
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
| plugin `cassandra` | Cassandra tables (`plugins/cassandra/connector.js`, its client `client.js`) | `cassandra` |
| plugin `redis` | Redis keys and streams | `redis` |
| plugin `mongodb` | collections of other MongoDB servers, also with change streams | `mongodb` |
| plugin `elasticsearch` | Elasticsearch / OpenSearch indices | `elasticsearch` |
| plugin `kafka` | Kafka topics (also Debezium) | `kafka` |
| `postgresConnector.js` | not a source: the PostgreSQL client where the records are copied (`toPostgres`) | |

### Utilities (`utils/`)

| File | What it does |
|---|---|
| `collections.js` | the collection (and PostgreSQL table) of each connector, `CONNECTORS`, the models |
| `sourceRecords.js` | storing records (MongoDB, PostgreSQL), shared by the API and Orion paths |
| `rowDocuments.js` | documents of the database connectors (a row / key / entry each), replace by pages, scheduling of the polls |
| `entriesStore.js` | the keys / values / entries of the suggestions, per origin |
| `sourceOrigins.js` | the `source` of the rows of the SQL connector (never credentials), the helpers of the origins of the plugins, `plainValue` - shared |
| `plugins.js` | the registry of the plugins (`plugins/<id>`): loads them, checks their interface (`apiVersion`), `config.plugins.disabled` - shared |
| `sqlClients.js` | the databases of the SQL connector (`CLIENTS`: those of the plugins, then the tables that are not SQL), optional drivers (`DRIVERS`), checks and SELECTs - shared |
| `sqlCommon.js` | what the SQL plugins share: quoting, pages, `driver()`, the address of HTTP APIs, literals - shared |
| `tableSources.js` | what the tables that are not SQL share (their plugins: googlesheets, deltalake, iceberg, hive, hudi, prometheus, loki): pages of rows, MinIO / S3, Avro, the HTTP APIs of Prometheus and Loki - shared |
| `parquetFiles.js` | Parquet files as rows (hyparquet) - shared |
| `httpClient.js` | the HTTP client of both services (in place of axios) - shared |
| `dataMapper.js`, `dmmEndpoints.js` | the Data Model Mapper and the addresses of its APIs (`dmmBaseUrl`) - shared |
| `publicConfig.js` | `GET /api/config`: what anyone may see of the configuration and the plugins (the Configuration and Plugins pages of the frontend) |
| `incrementalState.js`, `resetIncremental.js` | the windows of the incremental APIs, their reset |
| `snapshotRecords.js`, `pollStatus.js`, `apiBackups.js`, `hideFields.js` | non incremental API polls, the status of paginated polls, backups of the API data, pseudonyms of fields |
| `datapoints.js`, `datapointRules.js`, `distributionCheck.js`, `idraCatalog.js`, `requestQueue.js` | the Orion path: datapoints, their indexing rules, when a distribution is mapped again, Idra, notifications one at a time |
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
| `api/services/simpleSearchDatabases.js` | Simple search on the databases of the connectors (SQL here; the others: the `search.js` of their plugin) |
| `api/services/aggregate.js`, `extract.js`, `unwrap.js`, `dateFilter.js`, `queryGuards.js` | the parts of the Advanced search and the guards of the MongoDB queries built from the request |
| `api/services/aiSearch.js` | the AI search: the prompt (field names, never data), the check of the proposal (Advanced filters, SQL, GraphQL), the model of the server or of the user, the limit of requests (`ai.search`) |
| `api/services/visibility.js`, `hideFields.js` | which results a user may see, pseudonyms of fields |
| `api/services/queryCache.js`, `cacheRefresh.js` | the versioned cache of the GraphQL queries and its refresh |
| `api/services/statusLog.js` | `GET /api/statuslog` and the ignored urls |
| `api/services/requestCancel.js` | stops the work of a request whose client went away (499) |
| `api/services/collections.js` | the collections of the Source-Connector (same names) |
| `api/services/translationService.js` | translations |
| `inputConnectors/minioConnector.js`, `inputConnectors/postgresConnector.js` | MinIO for the Simple search, PostgreSQL for the SQL queries |
| `utils/cacheMigration.js`, `utils/common.js` | import of the old cache, helpers |
| `utils/llm.js` | the client of the LLMs (OpenAI compatible, Anthropic, Gemini); also required by `setup/lib/assistant.js` |
| `utils/` shared files | below |

### Files shared by the two services

`utils/httpClient.js`, `utils/sqlClients.js`, `utils/sourceOrigins.js`, `utils/parquetFiles.js`,
`utils/dataMapper.js`, `utils/dmmEndpoints.js`, `utils/tableSources.js`, `utils/sqlCommon.js`, `utils/plugins.js` and the
whole `plugins/` folder: the same in `Source-Connector/` and `Query-Engine/`. Change one, copy it to the other:
`Query-Engine/test/sharedFiles.test.js` fails otherwise.

## Plugins (`plugins/<id>/`)

Each SQL database (or family: `postgres` gives postgres and redshift, `mysql` gives mysql, mariadb, singlestore), each
table that is not SQL (`googlesheets`, `deltalake`, `iceberg`, `hive`, `hudi`, `prometheus`, `loki`) and each connector
besides the core ones (`cassandra`, `redis`, `mongodb`, `elasticsearch`, `kafka`) is a plugin: a folder with `wizard.js` (its fields in the guided setup), `index.js` (its adapter and its description) and `test/` (its tests, run by `npm test` of the
Source-Connector). The core (`utils/sqlClients.js`, the connector, the Simple search, the origins) never names one:
it reads them through `utils/plugins.js`. The interface, version 1:

```js
module.exports = {
  apiVersion: 1, id: "hana", name: "SAP HANA", description: "...",
  sqlClients: { hana: { open, placeholder, page, quote, text, defaultPort, needs, driver, optionalDriver, orderRequired, backslashLike, databaseHint } },
  // or, a table that is not SQL: open(connection) -> { pages(entry, size, options), close }
  tableClients: { hudi: { open, needs, driver, databaseHint, tableHint, series, language, defaultPort } },
  // or a connector: connector.js (Source-Connector), search.js (Query-Engine), client.js (both), required when used
  connector: { key, flag, configKey, list, label, one, collection, publicKey, publicExtra, searchByDefault, searchLimits,
               originOf(entry), start(), search(entry, value, context) },
  helpers: { /* functions of its own, for its tests */ }
}
```

- **Turn one off**: `plugins.disabled: ["hana"]` in the `config.js` of both backends, or the guided setup (step
  Operations, *Plugins turned off*); restart. The Plugins page of the frontend (`/plugins`, from `GET /api/config`,
  `inventory()` of `utils/plugins.js`) shows every folder: loaded, turned off or not loaded and why, what it gives,
  how much it is used, the optional drivers it misses.
- **Remove one**: delete `plugins/<id>` in both services and commit. The core tests that use its databases skip
  themselves (`test/helpers/plugins.js`, `needs("mysql")`); the core needs `postgres` for its own tests.
- **A capability for some plugins only**: an optional key of the interface (the core uses it where a plugin has it);
  a change every plugin must follow is `apiVersion: 2`, and a plugin still at 1 is not loaded (the log says why).
- The core connectors are not plugins: MinIO, Orion, the APIs, the SQL connector (and `postgresConnector.js`, where the
  records are copied). The tests of the tables that are not SQL are still in `test/tableSources.test.js` and
  `test/seriesSources.test.js` (fixtures in `test/fixtures/lakehouse`), each skipped without its plugin.

## Frontend (`frontend/src/app/`)

| Folder | What it is |
|---|---|
| `home/`, `data-space/query-engine/` | the search page (Simple / Advanced / SQL / GraphQL, and the AI search of `ai-search/`, a mode only when `GET /api/ai/info` says it is on) and its service |
| `status-log/`, `configuration/`, `plugins/`, `source-connector/`, `cache/` | Status log, Configuration and Plugins (read only, `GET /api/config`; the connectors of the plugins: `connectorLists()` of `services/source-connector.service.ts`), administration of the Source-Connector, of the cache |
| `changelog/` | the Changelog page (`assets/changelog/`, Markdown per week, Italian and English) |
| `welcome/` | the welcome page of a new installation |
| `auth/`, `services/` | Keycloak login, the services that call the backends, `config.service.ts` (`assets/config.json`, template `config.template.json`) |
| `shared/` | layout (the menu on the left: `shared/layout/layout.component.ts`), topbar, theme, tables, notices, toasts |

Angular 22, modules (`standalone: false`), texts with ngx-translate (`assets/i18n/en.json`, `it.json`), tests with
vitest (`*.spec.ts`).

## Guided setup (`setup/`)

`server.js` (local server, only 127.0.0.1), `lib/configFile.js` (reads and writes `config.js` keeping comments and
order), `lib/files.js` (the files of the installation), `lib/checks.js` (the Test buttons), `lib/drivers.js` (Install
the driver), `lib/plugins.js` (the `wizard.js` of the plugins, served as `/plugins.js`), `lib/assistant.js` (the AI
assistant: `POST /api/assistant`, the prompt without secrets, the answer checked against the
fields, the client of the LLMs is `Query-Engine/utils/llm.js`; the catalog of the fields is made by `ui/app.js`), `ui/fields.js` (every step
and field: where it is written, `targets` / `write`; the editors of the entries, e.g. `SQL_ENTRY`, built with the
plugins: their databases, flags and fields, their connectors), `ui/app.js` (the page), `ui/index.html`, `ui/style.css`.

## How to

### Add a database to the SQL connector

1. `Source-Connector/plugins/<id>/index.js`: its `sqlClients` (`open` -> `query`, `columns`, `close`; `placeholder`,
   `page`, `quote`, `text`; `defaultPort`; `needs` when not host + database: the origin of its rows follows it;
   `driver` and `optionalDriver: true` when its driver is not installed with the suite: the wizard's Install the
   driver lists it by itself), with the helpers of `utils/sqlCommon.js`.
2. `plugins/<id>/test/<id>.test.js`: a fake of its driver or API.
3. Copy the folder to `Query-Engine/plugins/<id>`.
4. Optional driver: the comment of the two `Dockerfile`s.
5. `plugins/<id>/wizard.js`: its label and rank in the list, its flags (`optionalDriver`, `noHost`, `ssl`,
   `database: false`, `credentials: false`, `hostHelp`) and its own fields (`place`: where, access, table, series).
6. Docs: `docs/sql-connector.md` (list, table of clients, drivers; its test fails without it), `docs/index.md`.
7. Changelog.

### Add a table that is not SQL

As above, but the plugin gives `tableClients` (`open(connection)` -> `{ pages(entry, size, options), close }`, with the
helpers of `utils/tableSources.js`): `CLIENTS` marks it `rows: true`; `checkTable` asks for a `table` (`tableHint`,
`databaseHint` in its messages) or, with `series: true`, a `query` in its `language` over a range of time;
`sqlConnector.readAll` and the Simple search read it through `pages`. Wizard: `rows: true` (and `lake` / `series` for their common fields) in its `wizard.js`. Tests: in
`plugins/<id>/test/`, or a fake API like those of `Source-Connector/test/seriesSources.test.js`.

### Add a connector (a new kind of source)

1. `Source-Connector/plugins/<id>/`: `index.js` with its `connector` (key, flag `sourceConnectors.<id>Connector`,
   `configKey` and `list` of its entries, labels, default collection, `publicKey`, `searchByDefault`, `searchLimits`,
   `originOf`, `start`, `search`), `client.js` (checks, connection, reading, origin), `connector.js` (the copy, with
   `utils/rowDocuments.js`), `search.js` (its Simple search, with `warning` / `withTimeout` of
   `api/services/simpleSearchDatabases.js`), `test/`. The core picks it up by itself: started when its flag is on, its
   collection, `GET /api/config`, the Simple search and its options.
2. Copy the folder to `Query-Engine/plugins/<id>`.
3. `config.template.js` of both: its flag (off) and its config, commented.
4. `plugins/<id>/wizard.js`: its `connector` (checkbox label, editor of its entries, `tuning`, the checkbox of its
   Simple search when off by default, its `limits`).
5. `package.json` of both when its driver is always installed; else an optional driver.
6. Docs: a page (and `docs/_data/navigation.yml`), `source-connector.md`, `configuration.md`, `index.md`; changelog.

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

A SQL database: delete `plugins/<id>` in `Source-Connector` and `Query-Engine`; then its rows in
`docs/sql-connector.md`, a changelog line. A connector: the steps of its checklist
backwards, its tests, its docs. Search its name in the whole repository (`grep -ri <name>`) before committing.

## Tests

Backends: `npm test` in `Source-Connector` and `Query-Engine` (Node test runner), with the test databases of
`npm run test:db` (MongoDB, PostgreSQL, MariaDB, Redis, ClickHouse...) and `npm run test:db:heavy` (Elasticsearch,
Kafka, Cassandra). Setup: `npm test` in `setup`. Frontend: `npm test` (vitest) and `npm run test:types`. Details,
ports and environment variables: [Testing](testing.html).
