# Query Engine Suite

## Prima installazione / First installation

Nella cartella della suite / in the folder of the suite:

- **Windows**: doppio clic su / double click **`setup.cmd`**
- **Linux, macOS**: `./setup.sh`

Si apre nel browser la **configurazione guidata**: ti chiede passo passo database, indirizzi, login e sorgenti dei
dati, prova le connessioni e scrive i file di configurazione (Source-Connector, Query-Engine, frontend). Serve solo
[Node.js](https://nodejs.org) 18 o successivo.
The **guided setup** opens in the browser: it asks step by step databases, addresses, login and data sources, tests
the connections and writes the configuration files. Only [Node.js](https://nodejs.org) 18 or later is needed.
Details: [docs/setup.md](docs/setup.md).

## minio-sql-connector

Rename docker.compose.prod.yml in docker.compose.yml and config.template.js in config.js, so you can set minio and postgre credentials without pushing it because they are in gitignore.

Send a POST request to http://localhost:3000/api/query with the beopen bearer token in header and the postgre query in payload:
{
    "query" : "the query..."
} 

Note: the "-" symbols in bucket name must be not included in the query

## Documentation

The documentation of the suite is in [`docs/`](docs/index.md) (a Jekyll site): architecture, queries and paging,
the query cache (versions, backups, deactivation), the status log, Orion notifications, incremental APIs,
authentication, frontend, configuration and tests.

The changes of each week, by area, are in [`frontend/src/assets/changelog/`](frontend/src/assets/changelog/README.md) (one file per week, in Italian and in English), also shown by the Changelog page of the frontend.

To change the code: the rules of the project are in [`CONTRIBUTING.md`](CONTRIBUTING.md), the map of the code (what does what, which files a change touches) in [`docs/development.md`](docs/development.md).
