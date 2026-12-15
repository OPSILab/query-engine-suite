---
layout: default
title: Docker
---

# Docker Deployment

Each part has its own Docker Compose files:

| Folder | Files | Content |
|---|---|---|
| `Query-Engine` | `docker-compose.yml`, `docker-compose.prod.yml` | Query-Engine, MongoDB, PostgreSQL, MinIO |
| `Source-Connector` | `docker-compose.yml`, `docker-compose.dev.yml`, `docker-compose.prod.yml` | Source-Connector, MongoDB, PostgreSQL |
| `frontend` | `docker-compose.yml` (nginx, `nginx.conf`) | the frontend |
| `Query-Engine`, `Source-Connector` | `docker-compose.test.yml` | throwaway databases for the [tests](testing.html) only |
| `demo` | `docker-compose.yml` (built from the repo), `docker-compose.hub.yml` (the images `engineeringopsilab/query-engine-suite-demo-*` of Docker Hub, built by the CI at every change on `master`) | the demo: MongoDB with mock data, Query-Engine, frontend (`demo/README.md`) |

## Example

```bash
cd Source-Connector
docker compose up -d
```

## Checklist

- Query-Engine and Source-Connector point to the same MongoDB and PostgreSQL, with the same `collections`.
- `managementSecret` has the same value in both configurations (or is empty in both: destructive operations disabled).
- `frontend/src/assets/config.json` exists before `docker compose up` in `frontend` (guided setup, or a copy of
  `config.template.json`): the compose file mounts it, and Docker would make an empty folder in its place.
- The frontend `assets/config.json` has `queryEngineBaseUrl` and `sourceConnectorBaseUrl` reachable **from the
  browser**, and `dashboardBaseURL` registered as redirect url in Keycloak.
- `orion.notificationUrl` is reachable **from Orion** (e.g. `http://host.docker.internal:3000/api/orion/subscribe/<mapID>`),
  on the port of the Source-Connector: `sourceConnectorPort` if set, else `port` (as published by Docker).
- The Data Model Mapper has `sessionLocation.filesystem` or `sessionLocation.mongo` set to `true`.
- Run a single Source-Connector instance: the [Orion queue](orion-notifications.html#the-queue) is in memory.
- A frontend image without a mounted `config.json` (e.g. the demo of Docker Hub): its urls with `CONFIG_OVERRIDES`
  and its path with `BASE_HREF`, environment variables of the container ([frontend](frontend.html#settings-of-a-deployment-as-environment-variables-docker)).
- Tables of Snowflake or BigQuery: their drivers are not in the images; build them with `SQL_DRIVERS` (in the `.env`
  next to `docker-compose.yml`, e.g. `SQL_DRIVERS=snowflake-sdk`), see the [SQL connector](sql-connector.html).
- Login to the MinIO console with Keycloak (optional, the `minio` service of the compose files of Query-Engine and
  Source-Connector): `MINIO_OPENID_CONFIG_URL` (e.g.
  `https://keycloak.example.org/auth/realms/<realm>/.well-known/openid-configuration`) and `MINIO_OPENID_CLIENT_SECRET`
  (the secret of the client `minio-app`) in the `.env` next to `docker-compose.yml`; not set: the console with the
  MinIO users only.
