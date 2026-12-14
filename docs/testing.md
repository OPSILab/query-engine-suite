---
layout: default
title: Testing
---

# Testing

The backends run their tests against real, throwaway databases started with Docker; the frontend needs nothing.

| Project | Databases (`docker-compose.test.yml`) | Commands |
|---|---|---|
| Source-Connector | MongoDB 4.4 on **27018**, a one-node MongoDB replica set on **27020** (the change streams of the [MongoDB connector](mongodb-connector.html) with `subscribe`), PostgreSQL 16 on **5434**, MariaDB 11 on **3307**, Redis 7 on **6380**, ClickHouse 24.8 on **8124** (read by the [SQL](sql-connector.html) and [Redis](cassandra-redis-connectors.html) connector tests; without them those tests are skipped) | `npm run test:db`, `npm test`, `npm run test:db:down` |
| Query-Engine | MongoDB 4.4 on **27019**; PostgreSQL 16 on **5435**, MariaDB 11 on **3308**, Redis 7 on **6381**, ClickHouse 24.8 on **8125** (read live by the Simple search tests; without them those tests are skipped) | the same |
| Frontend | — | `npm test` (Vitest), `npm run test:types` |
| Guided setup (`setup/`) | — | `npm test` (nothing to install first) |

```bash
cd Source-Connector
npm run test:db      # starts the databases and waits until they are ready
npm test             # node --test "test/**/*.test.js"
npm run test:db:down # removes them
```

On one line: `npm run test:db && npm test && npm run test:db:down` (PowerShell 7 or bash; Windows PowerShell 5.1
does not support `&&`: use `;` or separate commands).

- The ports are chosen not to clash with a local MongoDB (27017), PostgreSQL (5432 / 5433), MySQL (3306) or Redis (6379). The test databases are
  separate containers: they never touch yours.
- Each test file uses its own database (`qes_test_<file>` in the Source-Connector, `qes_qe_test_<file>` in the
  Query-Engine), dropped at start.
- Without the databases the tests that need them are cancelled, not failed: start them first. Other servers:
  `MONGO_TEST_URL`, `PG_TEST_URL`, `MYSQL_TEST_URL` (default `mysql://root:test@127.0.0.1:3307`), `REDIS_TEST_URL`
  (default `redis://127.0.0.1:6380`), `MONGO_RS_TEST_URL` (default `mongodb://127.0.0.1:27020/?directConnection=true`), `CLICKHOUSE_TEST_URL` (default `http://default:@127.0.0.1:8124`, the Query-Engine `…:8125`). SQL Server and Oracle are not started: their SQL is checked, not run. Cassandra
  is not started either (heavy): its tests use a fake client with the driver's types; with `CASSANDRA_TEST_HOST`
  (data center `CASSANDRA_TEST_DC`, default `datacenter1`) one test reads a real one.
- Elasticsearch and Kafka are tested with fakes of their API (`test/helpers/fakeSearch.js`, `fakeKafka.js`).
- **The real heavy servers** are in a compose file of their own, `docker-compose.test-heavy.yml`, not started by
  `npm run test:db` nor by the CI (about 1-2 GB of memory, a minute or two to start): Elasticsearch 8 and Kafka 3.8
  (KRaft, one node) in both, Cassandra 4.1 in the Source-Connector. `npm run test:db:heavy` (that is `docker compose -f
  docker-compose.test-heavy.yml up -d --wait`), then the tests with their variables; `npm run test:db:heavy:down`
  removes them. Without the variables those tests are skipped.

  | | Source-Connector | Query-Engine |
  |---|---|---|
  | `ELASTICSEARCH_TEST_URL` | `http://127.0.0.1:9201` | `http://127.0.0.1:9202` |
  | `KAFKA_TEST_BROKERS` | `127.0.0.1:9094` | `127.0.0.1:9095` |
  | `CASSANDRA_TEST_HOST` | `127.0.0.1:9043` | — |

  The connectors read a real index (whole and incremental), a real topic (with a restart) and a real table; the Simple
  search searches the index and the topic. The commands, bash and PowerShell, are at the top of the file.

  They run by themselves **every night** in the GitHub workflow `tests-heavy.yml` (also by hand, Run workflow, and
  when the heavy compose files change): the heavy servers started, only the test files that read them, a test of a
  real server skipped counts as a failure. The pushes stay fast; a version of kafkajs or of Elasticsearch that no
  longer matches the fakes is seen within a day.
- The same tests run in the GitHub workflows `tests-source-connector.yml`, `tests-query-engine.yml`, `tests-frontend.yml`;
  those against the heavy servers in `tests-heavy.yml`, every night.

## The HTTP client (`utils/httpClient.js`)

The Source-Connector and the Query-Engine make their HTTP requests with `utils/httpClient.js` (the same file in both),
no dependencies, the same shape as axios for what they use: `get` / `post` / `put` / `patch` / `delete` / `request` /
`getUri`, params (also repeated: `paramsSerializer: { indexes: null }`), timeout, agents, redirects, decompression,
interceptors, errors with `response`, `status`, `code`; `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY` through the agents
of Node (`proxyEnv`, Node >= 22.21 / 24.5). `test/httpClient.test.js` sends the same requests with it and with axios
(a devDependency, for these tests only) to a local server and compares them; in the Source-Connector,
`test/requestLog.test.js` compares the statuslog documents too. Not as axios, on purpose: errors are `HttpError`
(`isHttpError`), `error.request` is `{ method, url }`, the User-Agent is `query-engine-suite`.

## Dependencies (npm audit)

`npm audit --omit=dev` checks only what runs in production. What is left on purpose:

- **Source-Connector, Query-Engine**: no axios in production (see above); the Dockerfiles install with
  `npm ci --omit=dev` (the devDependencies stay out of the image). nodemon is a dev dependency; `overrides.nodemon` forces a recent one also inside
  `percocologger`, which lists it as a dependency (remove the override when it no longer does). The dependencies of
  `minio` (`query-string`, `decode-uri-component`, `stream-json`): fixed only by breaking versions of `minio`, and the
  MinIO server is ours. Query-Engine: `@graphql-tools/utils`, inside `@apollo/server`, fixed only in its version 13.
- **Frontend**: nothing left (`npm audit`, dev tools included). Angular 22 needs Node `^22.22.3`, `^24.15.0` or
  `>=26`. Regenerate `package-lock.json` (a fresh `npm install` without lockfile) with npm 11 or later: npm 10 stops on
  the peer dependencies of the Angular builder and Vitest ("Cannot read properties of null (reading 'edgesOut')");
  `npm ci` and `npm install` with the lockfile work with both.
