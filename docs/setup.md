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
| Databases and file storage | MongoDB, PostgreSQL (and its read-only user, advanced), MinIO; **Test** buttons. Advanced: the default bucket, the folder of each user, the buckets followed, the API of the owners of the files and when to ask it (`updateOwner`) | both `config.js` |
| Services and addresses | the ports of the backends, the addresses the browser reaches them at, the Data Model Mapper (`dmmBaseUrl`: the backends add the path of each API), Orion. Advanced: `graphqlUrl`, the addresses of the mapper APIs that have one of their own (`mapEndpoint`, `parseEndpoint`…: empty, `dmmBaseUrl` + the path), the default `mapID` and the timeouts of the mapper sessions, the subscription of Orion (`subscribe`, NGSI v2 / NGSI-LD, type, `watchedAttributes`, `attrWithUrl`, Fiware-Service, intervals, duplicates, NGSI broker), `datapointsNotIndexed`, `skippingParams`, Idra, the cache refresh of the Query-Engine (`cacheRefresh`) | `config.js`, `config.json` |
| Access and login | no login / required / optional, Keycloak (url, realm, the public key the backends verify the tokens with: **Get from Keycloak** reads it from the realm; the service user of the mapper: **Test** logs in), administrator roles, admin token. Advanced: `keycloak.issuer` of the frontend, `userInfoEndpoint`, the introspection and its client secret | `config.js` (`authConfig`, `publicKey` as PEM), `config.json` (`enableAuthentication`, `authNotRequired`, `keycloak.*`) |
| Data sources | the connectors on or off; for each one its entries with **Add**: the APIs (authentication, other headers such as `X-Scope-OrgID`, incremental, pages, `mapID`, Simple search), the tables of the SQL connector, MongoDB, Redis, Cassandra, Elasticsearch, Kafka; the MinIO file types (Parquet too). Advanced: the intervals and batches of each connector (`pollInterval` in minutes, `batchSize`, `fetchSize`, `retryInterval` in seconds, the Kafka `clientId`), `apiConnectorConfig.upsertRecords` | `sourceConnectors`, `apiConnectorConfig.apiUrls`, `sqlConnectorConfig.tables`…; a connector turned on is also declared in `collections` of the Query-Engine |
| Search and security | the collections searched by default, the live sources of the Simple search (Cassandra, MongoDB and Kafka one by one), `managementSecret` and `hideFieldsSecret` (the same in both backends, **Generate**). Advanced: the APIs with a map (`mappedApis`), the limits of the Simple search, the query modes on (`queryOptions.simpleSearch` / `advancedSearch` / `SQLQuery` / `graphQLQuery`), the limits of the Query-Engine (`advancedSearchMaxResults`, `suggestionsMaxResults`, GraphQL, `mongoMaxTimeMS`, `advancedSearchPipeline`, `allowDiskUse`, `onTopLevelFields`), the GraphQL cache (`cache`) | `queryOptions`, `simpleSearchOptions`, `cache` |
| Frontend | theme, text size, the [welcome page](frontend.html#welcome-page-of-a-new-installation) (its `setup.url`, advanced), the names of the collections (`collectionLabels`), the [ready searches](frontend.html) (`presetSearches`, one entry per button or group, and `presetSearchesLayout`), the page sizes, the [notices](frontend.html) (`notices`, as JSON); advanced: `statusLogSince` | `config.json` |
| Operations | the [AI assistant](#the-ai-assistant) (`ai` of the Query-Engine: provider, address, model, key; **Test**), the plugins turned off (`plugins.disabled`: one checkbox per folder of the plugins, turned off ones too), the Status log (`statusLog` of the Source-Connector, the urls left out by the Query-Engine), the synchronization of the MinIO files (`syncInterval` in minutes, `doNotSyncAtStart`; advanced: `delays`, `parseCompatibilityMode`: the second try for the JSON files that are not valid). Advanced: `upsertRecords` of the Orion datapoints, `apiBackup`, the collections and tables of each connector (`collections`) | both `config.js` |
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
before **Save**. The times are shown in minutes or seconds and written in milliseconds, as the files want them. A key
missing in a file shows the value the service uses then (e.g. `statusLog.enabled` on), and is not written unless
changed.

**Search among the settings.** The box in the header (**Ctrl+K**, or `/`) searches every step, the advanced options
included, by name, explanation, group or key of the files (`mapID`, `statusLog`, `presetSearches`…, the fields of
the entries too). The settings found are shown by step, editable there; **Go to the step** opens their step. The
ones that depend on another setting (e.g. a connector off) are listed apart, with a link to their step.

**Not in the wizard.** `keycloak.baseURL` of the frontend, written from the Keycloak address and the realm, and what
is written as code (`condition`, `completeAnswer` of the APIs): edit them in the files. Changing the address of the
Data Model Mapper removes its API addresses still written in full with the old one (older files), which would keep
calling it; those with an address of their own stay. `keycloak.accountURL` / `userURL` (no longer read by the
frontend) are removed when the Keycloak address or the realm change. The keys no code reads are no
longer in the templates and can be deleted from an older `config.js`: `minioConfig.location`, `defaultFileInput`,
`defaultOutputFolderName`, `orion.protocol` / `hostname` / `port`, `authConfig.authProfile`, `logLevel` and
`writeLogsOnFile` (the logs follow `percocologger.config.json`).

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

## The AI assistant

Optional, off by default. The button **Assistant** at the top opens a panel: write what you need in words (e.g. *read
the table public.orders of the Postgres on db.example.org, database shop, every hour*) and an LLM proposes the changes
to the fields - a connector turned on, a new entry, a value - shown as *old → new*, each with a checkbox. **Apply**
puts the ones chosen in the form, where they can be checked (the entries opened) and tested with the **Test**
buttons; nothing is written until **Save**. The conversation stays in the page; **New conversation** starts again.

The LLM is set in the step **Operations**, group *AI assistant* (the `ai` of the Query-Engine config):

- `provider`: `openai` - any API compatible with OpenAI's chat completions: OpenAI, Azure OpenAI, Mistral, and local
  models with Ollama, LM Studio or vLLM - `anthropic` or `gemini` (Google AI Studio); empty: off.
- `url`: the base of the API (empty: the one of the provider, `https://api.openai.com/v1` / `https://api.anthropic.com`; Ollama on the computer:
  `http://localhost:11434/v1`), `model`, `apiKey` (empty for a local model; computed in the file, e.g. with
  `secrets.js`, it is read from there), `timeout` (ms, 60000).

What reaches the LLM: the fields of the setup (name, type, options, help) and their values, with passwords, keys,
tokens and the credentials written in addresses (`mongodb://user:password@...`) replaced by `***`. The answer is
checked before it is shown: a change to an unknown field, to a password, with a hidden value or of the wrong type is
dropped (the panel lists them under *Dropped*), and a new entry loses its secrets - the panel says which ones to type.
Do not write passwords in the request. The request goes from the page to the local server of the setup, which calls
the LLM (`setup/lib/assistant.js`): the key never leaves this computer except towards the provider.

The same LLM serves the [AI search](ai-search.html) of the frontend (checkbox *AI search in the frontend*, and *Each user may use their own provider, model and key*).

The description of the fields is long (about 15,000 tokens): a local model needs a context of at least 32K (Ollama:
`OLLAMA_CONTEXT_LENGTH=32768`, or `num_ctx` in its Modelfile), else it sees only part of it.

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
