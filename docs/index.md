---
layout: default
title: Home
---

# Query Engine Suite

The Query Engine Suite collects data from several sources into one **Data Space** and lets users search it from a
single page. It is made of three parts, plus an external service:

| Part | What it does |
|---|---|
| **Source-Connector** | Collects the data: files uploaded to MinIO, the data referenced by the Orion metadata (`DistributionDCAT-AP` entities: downloaded, and mapped by the Data Model Mapper when they have a map), external APIs, tables of external databases, Cassandra, Redis, other MongoDB servers, Elasticsearch / OpenSearch, Kafka topics (Debezium too). Writes them to MongoDB and PostgreSQL, and logs every HTTP request it makes. |
| **Query-Engine** | Answers the queries: Simple search, Advanced search, SQL, GraphQL. Keeps the cache of the GraphQL datapoints queries and serves the status log. |
| **Frontend** | The Angular app: the query page, the status log, and the management pages of the Source-Connector and of the cache. |
| Data Model Mapper (separate repository) | Maps or parses for the Source-Connector the data the Orion metadata refer to (and those of the APIs with a `mapID`), streaming the result part by part. |

**First installation:** double click `setup.cmd` (Windows) or run `./setup.sh` (Linux, macOS) in the folder of the
suite: the [guided setup](setup.html) opens in the browser and writes the configuration of the backends and of the
frontend for you.

## Pages

- [Guided setup](setup.html): the first installation, `setup.cmd` / `setup.sh`.
- [Architecture](architecture.html): the components and how data flows between them.
- [Query Engine](query-engine.html): the four kinds of query and the endpoints.
- [AI search](ai-search.html): a request in words, a search proposed by an LLM (optional).
  - [Advanced search paging](advanced-search-paging.html): reading every result, page by page, with or without unwrap.
  - [Query cache](cache.html): **versions, backups and deactivation**, three different things.
  - [Status log](status-log.html): the HTTP requests of the Source-Connector, failed and successful.
- [Source Connector](source-connector.html): connectors, collections, rebuild.
  - [Orion notifications](orion-notifications.html): the queue, the streamed mapping with the Data Model Mapper, recovery.
  - [Incremental APIs](incremental-apis.html): date windows, pagination, interrupted polls, reset.
  - [SQL connector](sql-connector.html): the rows of PostgreSQL, Redshift, MySQL / MariaDB, SingleStore, SQL Server, Oracle, ClickHouse, Snowflake, BigQuery, Druid, Pinot, DuckDB, Exasol, Ignite, Vertica, SAP HANA, Db2 and InfluxDB 3 tables; Google Sheets; Delta Lake, Iceberg and Hudi tables and Hive partitioned folders on MinIO / S3; Prometheus metrics and Loki logs.
  - [Cassandra and Redis connectors](cassandra-redis-connectors.html): Cassandra tables, Redis keys and streams.
  - [MongoDB connector](mongodb-connector.html): the collections of other MongoDB servers, polled or followed (change streams).
  - [Elasticsearch / OpenSearch connector](elasticsearch-connector.html): the documents of their indices.
  - [Kafka connector](kafka-connector.html): the messages of Kafka topics, the change events of Debezium.
  - [Parquet files](source-connector.html#parquet-files) in MinIO; [Prometheus and Loki](source-connector.html#prometheus-and-loki) through the API connector.
- [Frontend](frontend.html): the pages, the three login modes, `config.json`.
- [Authentication](authentication.html): tokens, 401 / 403, roles, admin token, management password.
- [Configuration](configuration.html): the keys added or changed recently, in one place.
- [Testing](testing.html): the test databases and how to run the tests.
- [Docker](docker.html)

## Key features

- Simple search (a word everywhere), Advanced search (key / value filters, date ranges, unwrap of arrays), SQL, GraphQL.
- Results chosen per collection (`api`, `orion`, `minio`, and `sql`, `cassandra`, `redis`, `mongodb`, `elasticsearch`, `kafka` when declared), paged with no limit on the total.
- Versioned cache of the GraphQL datapoints queries, with backups that protect versions from automatic deletion.
- Orion notifications processed one at a time, with a visible queue.
- Incremental APIs polled in date windows, never stored twice, resettable with a log of every reset.
- Status log of every request of the Source-Connector, with credentials hidden from non-administrators.
- Keycloak (OIDC / JWT) authentication, optional on the frontend.
