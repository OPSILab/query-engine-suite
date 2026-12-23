---
layout: default
title: Configuration
---

# Configuration

Each backend reads `config.js` (template: `config.template.js`). Secrets (`authConfig.secret`, `adminToken`,
`managementSecret`, `hideFieldsSecret`, database passwords, MinIO keys) must never be committed. Below, the keys most deployments touch,
and those added recently; the templates comment every key.

## Shared by both backends

These must have the **same value** in the Query-Engine and in the Source-Connector:

| Key | Purpose |
|---|---|
| `collections` | MongoDB collection / PostgreSQL table of each connector, and whether it is written there ([details](source-connector.html#connectors)) |
| `managementSecret` | the [management password](authentication.html#management-password); empty: destructive operations disabled |
| `hideFieldsSecret` | Source-Connector and Query-Engine (same value): the key of the pseudonyms of the [hidden fields](source-connector.html#hidden-fields-personal-data) (`hideFields` on an API); long and random, never committed |
| `apiBackup.mongoDb` / `apiBackup.maxBackups` | Source-Connector: the MongoDB database of the [backups of the API data](source-connector.html#backups-of-the-api-data) (empty: `<main database>_backups`) and the most kept (10; 0: no limit) |
| `mongo`, `postgreConfig` | the same databases |
| `plugins.disabled` | the [plugins](development.html#plugins-pluginsid) turned off, by folder name (e.g. `["db2", "hana"]`): their databases are not read (also from the guided setup, step Operations; the state of each one: the Plugins page of the frontend) |
| `authConfig.clientId`, `publicKey`, `idmHost`, `authRealm` | the same Keycloak client |

The two backends can also read **one `config.js`** (in containers, each one with its own copy, or on the same
machine). Their keys do not clash, except the port: `port` is the port of both (3000), each in its own container.
On the same machine, give each its own: `sourceConnectorPort` and `queryEnginePort` win over `port` (not set:
`port`, as before).

| Key | Default | Purpose |
|---|---|---|
| `port` | `3000` | the port of the backend (of both, with one config.js) |
| `sourceConnectorPort` | `port` | the port of the Source-Connector: its own notification route too (recovery check), and `orion.notificationUrl` must use it |
| `queryEnginePort` | `port` | the port of the Query-Engine |

## Query-Engine

| Key | Default | Purpose |
|---|---|---|
| `authConfig.disableAuth` | `false` | skip the token check ([consequences](authentication.html#backends-with-authentication-disabled)) |
| `authConfig.adminRoles` | `[]` | roles of an administrator; empty: every logged user |
| `authConfig.adminToken` | `""` | with `disableAuth`: the `X-Admin-Token` that opens the cache management |
| `authConfig.userInfoEndpoint` | | returns `{ pilot, username, email }` for the token |
| `queryOptions.defaultCollections` | `["api", "minio"]` | collections searched when the request does not say |
| `collections.<id>` (other than api / orion / minio) | not declared | another collection to search, e.g. `sql: { mongo: "sql", toMongo: true }` for the [SQL connector](sql-connector.html), `cassandra` / `redis` for the [Cassandra and Redis connectors](cassandra-redis-connectors.html), `mongodb` for the [MongoDB connector](mongodb-connector.html), `elasticsearch` for the [Elasticsearch / OpenSearch connector](elasticsearch-connector.html), `kafka` for the [Kafka connector](kafka-connector.html); without it the collection is unknown |
| `queryOptions.advancedSearchMaxResults` | `1000` | highest Advanced search page |
| `queryOptions.suggestionsMaxResults` | `500` | highest suggestions page |
| `queryOptions.mongoMaxTimeMS` | `900000` | MongoDB query time limit (504 beyond) |
| `queryOptions.SQLQuery` | `true` | `false`: no SQL at all, the Query-Engine does not connect to PostgreSQL (e.g. the demo) and refuses the SQL queries (400); with `true` and PostgreSQL not reachable, the SQL queries answer 503 |
| `queryOptions.advancedSearchPipeline` | `"logged"` | [aggregation pipelines](query-engine.html#sort-and-aggregations) of the Advanced search: `"logged"` only with authentication on, `true` always, `false` never |
| `queryOptions.allowDiskUse` | `false` | Advanced search sorts and aggregations may use the disk of MongoDB beyond its memory limit (100 MB) instead of failing |
| `cache.keepVersions` | `3` | [versions kept per query](cache.html#pruning-keepversions), active included |
| `cache.maxDatapoints` | `5000000` | cache size limit; `0`: none |
| `statusLog.ignoredUrls` / `ignoredPrefixes` | `[]` | [ignored urls](status-log.html#ignored-urls) that cannot be listed again from the frontend |
| `ai.search.enabled` / `personalKeys` / `maxKeys` / `perMinute` | `false` / `false` / `300` / `20` | the [AI search](ai-search.html) (fifth mode of the search page): on, the users' own provider and key allowed, field names given to the LLM for each collection, requests of each user in a minute. It uses the LLM of `ai` and / or the user's own |
| `ai.provider` / `url` / `model` / `apiKey` / `timeout` | `""` (off) | the LLM of the [AI assistant of the guided setup](setup.html#the-ai-assistant) and of the [AI search](ai-search.html): `openai` (any API compatible with OpenAI), `anthropic` or `gemini` (Google AI Studio); the base url (empty: that of the provider), the model, the key (never committed; empty for a local model), ms per request (60000) |
| `simpleSearchOptions` | | live sources of the Simple search (`minio`, `api`, `orion`, and the [databases](query-engine.html#simple-search-on-the-databases) `sql`, `redis`, `elasticsearch` on, `cassandra`, `mongodb`, `kafka` off), pages, timeouts, `minioConcurrency` (MinIO files read at the same time, default 1), `maxRedisKeys`, `maxStreamEntries`, `maxCassandraRows`, `maxMongoDocs`, `maxKafkaMessages`, `maxTableRows` (Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki); `api` can be `{ enabled, mappedApis: "live" \| "mapped" }` for the [APIs with a mapID](source-connector.html#apis-mapped-by-the-data-model-mapper) |
| `sqlConnectorConfig`, `redisConnectorConfig`, `cassandraConnectorConfig`, `mongodbConnectorConfig`, `elasticsearchConnectorConfig`, `kafkaConnectorConfig` | empty | the same blocks as in the Source-Connector: the databases and topics the Simple search reads live |
| `queryAllowedExtensions` | `["csv", "json", "geojson"]` | the MinIO files read; add `"parquet"` for the [Parquet files](source-connector.html#parquet-files) |

## Source-Connector

| Key | Default | Purpose |
|---|---|---|
| `sourceConnectors` | all `true`; `sqlConnector`, `cassandraConnector`, `redisConnector`, `mongodbConnector`, `elasticsearchConnector`, `kafkaConnector` `false` | which connectors run |
| `sqlConnectorConfig.tables`, `pollInterval`, `batchSize` | `[]`, 1 day, `1000` | the tables of external databases read by the [SQL connector](sql-connector.html) |
| `cassandraConnectorConfig.tables`, `pollInterval`, `fetchSize` | `[]`, 1 day, `1000` | the [Cassandra tables](cassandra-redis-connectors.html#cassandra) read |
| `redisConnectorConfig.sources`, `pollInterval`, `batchSize`, `retryInterval` | `[]`, 1 hour, `500`, 1 minute | the [Redis keys and streams](cassandra-redis-connectors.html#redis) read; a stream with `subscribe: true` followed as its entries arrive |
| `mongodbConnectorConfig.sources`, `pollInterval`, `batchSize`, `retryInterval` | `[]`, 1 day, `1000`, 1 minute | the [collections of other MongoDB servers](mongodb-connector.html) read; with `subscribe: true` their changes followed (change streams) |
| `elasticsearchConnectorConfig.indices`, `pollInterval`, `batchSize` | `[]`, 1 day, `1000` | the [Elasticsearch / OpenSearch indices](elasticsearch-connector.html) read |
| `kafkaConnectorConfig.topics`, `clientId`, `batchSize`, `retryInterval` | `[]`, `source-connector`, `500`, 1 minute | the [Kafka topics](kafka-connector.html) read (a consumer each, not polled) |
| `queryAllowedExtensions` | `["csv", "json", "geojson"]` | the MinIO files read; add `"parquet"` for the [Parquet files](source-connector.html#parquet-files) |
| `dmmBaseUrl` | | the Data Model Mapper, without `/api` (e.g. `http://dmm:5500`): its APIs are this address + `/api/map/transform` (`mapEndpoint`), `/api/parse` (`parseEndpoint`), `/api/map` (`getMapEndpoint`), `/api/output?` (`sessionEndpoint`), `/api/reportSync` (`reportEndpoint`) and `/api/feedback` (`feedbackEndpoint`; the last two: the [streamed session](orion-notifications.html#flow-of-one-notification)) |
| `mapEndpoint`, `parseEndpoint`, `getMapEndpoint`, `sessionEndpoint`, `reportEndpoint`, `feedbackEndpoint` | `dmmBaseUrl` + the path | one of them set wins over `dmmBaseUrl` (e.g. behind a proxy with other paths). Neither set: `http://localhost:5500/…` for the last four, none for `mapEndpoint` and `parseEndpoint` (as before `dmmBaseUrl`) |
| `dmmSessionLostTimeoutMs` | `300000` | give up when the mapper does not know the session for this long |
| `dmmNoProgressTimeoutMs` | `1800000` | give up when the session does not move for this long |
| `mapID` | | default map for Orion notifications (when neither the url nor the entity gives one) |
| `cacheRefresh.queryEngineUrl` | | the API of the Query-Engine as the Source-Connector reaches it (e.g. `http://query-engine:3001/api`): after an Orion dataset is stored, the [cache of its surveys](cache.html#refresh-when-the-datapoints-change) is made again (needs `managementSecret`); not set: off |
| `cacheRefresh.timeout` | `30000` | ms to wait for the Query-Engine (it answers at once) |
| `orion.checkSubscriptionInterval` | `0` | ms between [recovery checks](orion-notifications.html#recovery-check-lost-notifications); `0`: only at startup |
| `orion.datapointsNotIndexed` | `["value"]` | datapoint fields whose values are not suggested; after a change rebuild `entries` for `orion` |
| `orion.skippingParams` | | new Orion distributions not synchronised when an attribute matches one of these values: the exact text, `"regex:<pattern>"` or a RegExp (e.g. `accessUrl: ["regex:/sdmx/2\\.1/dataflow/"]`: every Eurostat metadata url) |
| `orion.idra.enabled` | `false` | ask Idra the dataset of each new distribution: [one distribution per dataset](orion-notifications.html#one-distribution-per-dataset-idra), the first mapped successfully, the others skipped without `orion.skippingParams`; `false`: the behaviour without Idra |
| `orion.idra.baseUrl` | | the API of Idra up to `/api/v1` (e.g. `https://<host>/Idra/api/v1`) |
| `orion.idra.headers` | `{}` | headers sent to Idra (e.g. `{ Authorization: "Bearer ..." }` if it asks for a token) |
| `orion.idra.cacheTtl`, `retryAfter` | `3600000`, `60000` | ms the catalogue is kept; at most one read in `retryAfter` for an url not found or after a failure |
| `orion.idra.timeout`, `pageSize`, `language` | `30000`, `100`, `"en"` | of each request to Idra; datasets per page of the search; language of the search |
| `statusLog.enabled`, `successes`, `successRetentionDays`, `maxDataSize` | `true`, `true`, `30`, `10000` | [recording of the requests](status-log.html#recording-source-connector) |
| `apiConnectorConfig.apiUrls` | | the polled APIs, [incremental](incremental-apis.html) or not |
| `apiConnectorConfig.pollInterval` | 1 day | ms between polls |
| `apiConnectorConfig.upsertRecords` (or on each API) | `false` | non incremental APIs: every answer replaces the stored records |
| on each API: `fhir` / `completeAnswer` | not set | [an answer without every record](incremental-apis.html#fhir-servers-without-paging) (FHIR Bundle: entries < total): an error, nothing stored |
| `apiConnectorConfig.unalignedAnswer` (or on each API) | not set | [non incremental APIs](source-connector.html#non-incremental-apis): `"append"` or `"upsert"` for an answer that does not continue the stored records; not set: by count |

## Frontend

See [Frontend — config.json reference](frontend.html#configjson-reference).

## Data Model Mapper

Used by the Source-Connector for the Orion datasets. Its `sessionLocation.filesystem` (or `.mongo`) must be `true`,
or the streamed sessions return no data. See `backend/docs/` in its repository.
