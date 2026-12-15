---
layout: default
title: Guided setup
---

# Guided setup

The first installation without editing JavaScript by hand: a page in the browser asks, step by step, what the suite
needs (databases, addresses, login, data sources, search) and writes the configuration files of the
**Source-Connector**, of the **Query-Engine** and of the **frontend**.

## Starting it

In the folder of the suite, on the computer where it is installed:

| System | How |
|---|---|
| Windows | double click **`setup.cmd`** |
| Linux, macOS | `./setup.sh` (or `sh setup.sh`) |

The browser opens by itself on `http://127.0.0.1:4999/` (the next port if that one is busy); the window that opened
it shows the address too. Only [Node.js](https://nodejs.org) 18 or later is needed: no `npm install`. If Node is
missing, `setup.cmd` says so and opens its download page.

The wizard listens on `127.0.0.1` only: it cannot be reached from other computers, and a request that does not come
from `localhost` / `127.0.0.1` is refused, and so is a request sent by the page of another site open in the browser
(its `Origin`). It is not part of the Docker images and must not be published by the reverse
proxy. Close it with the button at the end, or by closing its window (Ctrl+C).

![The guided setup](assets/img/setup-wizard.png)

## The steps

| Step | What it asks | Written in |
|---|---|---|
| Databases and file storage | MongoDB, PostgreSQL (and its read-only user, advanced), MinIO; **Test** buttons | both `config.js` |
| Services and addresses | the ports of the backends, the addresses the browser reaches them at, the Data Model Mapper (its API addresses computed from its base address), Orion | `config.js`, `config.json` |
| Access and login | no login / required / optional, Keycloak (url, realm, the public key the backends verify the tokens with: **Get from Keycloak** reads it from the realm; the service user of the mapper: **Test** logs in), administrator roles, admin token | `config.js` (`authConfig`, `publicKey` as PEM), `config.json` (`enableAuthentication`, `authNotRequired`, `keycloak.*`) |
| Data sources | the connectors on or off; for each one its entries with **Add**: the APIs (authentication, other headers such as `X-Scope-OrgID`, incremental, pages, `mapID`, Simple search), the tables of the SQL connector, MongoDB, Redis, Cassandra, Elasticsearch, Kafka; the MinIO file types (Parquet too) | `sourceConnectors`, `apiConnectorConfig.apiUrls`, `sqlConnectorConfig.tables`…; a connector turned on is also declared in `collections` of the Query-Engine |
| Search and security | the collections searched by default, the live sources of the Simple search, `managementSecret` and `hideFieldsSecret` (the same in both backends, **Generate**), theme, text size, the [welcome page](frontend.html#welcome-page-of-a-new-installation) | `queryOptions`, `simpleSearchOptions`, `config.json` |
| Summary and save | every change, by file (passwords masked); **Save** | |

The three logins: **no login** (`enableAuthentication: false`, backends `disableAuth: true`); **required** (the
frontend asks for the login, the backends verify every token with `publicKey`, `disableAuth: false`); **optional**
(the frontend opens without login and shows Login in the bar, `authNotRequired: true`; the backends run with
`disableAuth: true`, since they have no mode that accepts both a token and no token). With `disableAuth: true` the
user does not count: the data of the APIs, Orion and the database connectors are public anyway, but **every MinIO
file is visible to everyone** (no private / shared folders), the SQL queries are not scoped to the user, the cache
management needs `adminToken` and the management endpoints of the Source-Connector need no login (the destructive
ones still need `managementSecret`).

![The data sources](assets/img/setup-wizard-sources.png)

Every field has an explanation and an example; the steps can be done in any order and skipped. Nothing is written
before **Save**.

## What it writes, and what it leaves

| File | |
|---|---|
| `Source-Connector/config.js` | made from `config.template.js` when it does not exist |
| `Query-Engine/config.js` | the same |
| `frontend/src/assets/config.json` | made from `frontend/src/assets/config.template.json`; the `docker-compose.yml` of the frontend mounts it in the container |

- **Only what changes.** A `config.js` is read as JavaScript, never run, and only the text of the values changed is
  replaced (a new key is added after the last one of its object): comments, order, functions (`condition`,
  `completeAnswer`) and everything else stay as they are.
- **Values computed in the file** (`secrets.mongoPassword`, `process.env.X`, a function call) are shown as such and
  never changed, unless **Replace** is pressed for that field.
- **Shared configuration.** When both `config.js` are only `module.exports = require("../common/config.js")`, the wizard
  edits `common/config.js` once (the ports as `sourceConnectorPort` / `queryEnginePort`).
- **Checked before it is written.** Every new `config.js` is loaded by Node, from its own folder (its `require` of the
  secrets work), before anything is written; if one does not load, nothing is written.
- **Backup.** The old files of a save are kept in `setup/backups/<date>-<time>/`, with their path (e.g.
  `setup/backups/20261215-103000/common/config.js`): nothing is added to the folders of the services. To go back,
  copy a file over the current one. `setup/backups/` is in `.gitignore`.
- **One setting, several files: "Per file".** A field written in more than one file (the login: the `config.json` of
  the frontend and `authConfig.disableAuth` of the backends; in the separate layout every value common to the two
  backends) has **Per file** under it: the value of each file, each one editable. When the files differ it opens by
  itself, with a warning and **Use the value above for all**; nothing is aligned without asking. Changing the value
  above changes all the files (those with a value computed in the file excepted). In the shared layout the two
  backends are one file, one box.
- With Docker nothing changes: the containers mount these same files.

After saving, restart the services (Docker: `docker compose up -d` or `restart` in the folder of each service; without
Docker: `npm start`); the frontend reads its `config.json` when the page is opened.

## The Test buttons

They use the drivers of the Source-Connector and of the Query-Engine when their `npm install` has been done: a real
login and a query (MongoDB, PostgreSQL, the buckets of MinIO). Without them only the network is checked (the port
answers). Keycloak: the realm, then the login of the service user; the Data Model Mapper and Orion: their url answers.
The common errors are explained under the result (wrong port, unknown host, wrong password…).

## The drivers of Snowflake and BigQuery

They are not installed with the suite (about 130 MB). A table of Snowflake or BigQuery in the step **Data sources**
shows where the driver is installed and a button **Install the driver on this computer**: `npm install --no-save
--omit=dev <driver>` in `Source-Connector` and `Query-Engine` (only the two drivers of these databases can be
installed, a page cannot ask for other packages); then restart both. With Docker the installation goes in the image
instead: build arg `SQL_DRIVERS` ([SQL connector](sql-connector.html)).

## Development

`setup/` has no dependencies (the JavaScript parser [acorn](https://github.com/acornjs/acorn) is in `setup/vendor/`, MIT).
Tests: `cd setup && npm test` (the editing of the files, the save, the API of the page).

| File | |
|---|---|
| `setup/server.js` | the local server (127.0.0.1), the API: `GET /api/state`, `POST /api/check`, `POST /api/save`, `GET` / `POST /api/drivers`, `POST /api/quit` |
| `setup/lib/configFile.js` | reading and changing a `config.js` keeping its text |
| `setup/lib/files.js` | the files of the suite, the shared configuration, the checked save with backups |
| `setup/lib/checks.js` | the Test buttons |
| `setup/lib/drivers.js` | the drivers of Snowflake and BigQuery: where they are installed, their installation |
| `setup/ui/fields.js` | the steps and the fields: where each answer is written |
| `setup/ui/app.js`, `index.html`, `style.css` | the page (no build step), Italian and English |
