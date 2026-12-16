// What the wizard asks, step by step, and where each answer goes: the files sc (Source-Connector config.js), qe
// (Query-Engine config.js) and fe (frontend config.json), and the path in them. With a shared config.js (layout
// "shared": one file for both backends) sc and qe are the same file: the same path is written once.
//
// A field: { id, label: { it, en }, help?: { it, en }, type: text | password | number | url | checkbox | select | list |
// json, options?, targets: [[file, ...path]] (the value read from the first one that has it, written to all of them),
// read?(state) / write?(value, state) -> [{ file, path, value }] for the fields that are not one value in one place,
// check?: { kind, params(values) } (the Test button), when?(values): shown only then, secret?: masked in the summary,
// advanced?: shown with "Show the advanced options too" (and by the search), default?: the value the services use when
// the key is missing (shown, not written unless changed), keys?: the paths of a field with read / write, for the search }
//
// A list of entries (the APIs, the tables of the SQL connector...): { id, type: "entries", targets, entry: [fields of an
// entry, their paths inside it], title(entry), newEntry?(): a new entry }: an entry keeps what the form does not show
// (functions too).

(function () {
    const L = (it, en) => ({ it, en })
    const both = (...path) => [["sc", ...path], ["qe", ...path]]
    // a value in milliseconds in the files, shown in a larger unit (MIN: minutes, SEC: seconds); keys: the paths, for
    // the search of the settings
    const MIN = 60000, SEC = 1000
    const ms = (factor, targets) => ({
        type: "number", keys: targets,
        read: s => {
            for (const [file, ...path] of targets) {
                const value = s.get(file, ...path)
                if (value !== undefined) return typeof value == "number" ? Number((value / factor).toFixed(3)) : value
            }
        },
        write: value => value === undefined || value === "" || Number.isNaN(Number(value)) ? [] : targets.map(([file, ...path]) => ({ file, path, value: Math.round(Number(value) * factor) }))
    })
    const LOGIN_OPTIONS = [
        { value: "none", label: L("Nessun login (rete interna, prove)", "No login (internal network, trials)") },
        { value: "required", label: L("Login obbligatorio", "Login required") },
        { value: "optional", label: L("Login facoltativo (i dati pubblici anche senza)", "Optional login (the public data without it too)") }]
    const BACKEND_AUTH = [
        { value: false, label: L("Verifica il token (login obbligatorio) - disableAuth: false", "Verifies the token (login required) - disableAuth: false") },
        { value: true, label: L("Nessuna verifica (nessun login, o facoltativo) - disableAuth: true", "No verification (no login, or optional) - disableAuth: true") }]

    const CONNECTORS = [
        { id: "minio", flag: "minioConnector", label: L("File su MinIO (JSON, CSV, GeoJSON, Parquet)", "MinIO files (JSON, CSV, GeoJSON, Parquet)") },
        { id: "orion", flag: "orionConnector", label: L("Orion (metadati con i riferimenti ai dati da scaricare, es. distribuzioni DCAT-AP; i dati trasformati dal Data Model Mapper se hanno una mappa)", "Orion (metadata with the references to the data to download, e.g. DCAT-AP distributions; the data mapped by the Data Model Mapper when they have a map)") },
        { id: "api", flag: "apiConnector", label: L("API esterne (REST)", "External APIs (REST)") },
        { id: "sql", flag: "sqlConnector", label: L("Database e tabelle (PostgreSQL, MySQL, SQL Server, Oracle, SAP HANA, Db2, ClickHouse, Druid, Pinot, DuckDB, InfluxDB..., Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki)", "Databases and tables (PostgreSQL, MySQL, SQL Server, Oracle, SAP HANA, Db2, ClickHouse, Druid, Pinot, DuckDB, InfluxDB..., Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki)"), extra: true },
        { id: "mongodb", flag: "mongodbConnector", label: L("Altri server MongoDB", "Other MongoDB servers"), extra: true },
        { id: "redis", flag: "redisConnector", label: L("Redis (chiavi e stream)", "Redis (keys and streams)"), extra: true },
        { id: "cassandra", flag: "cassandraConnector", label: L("Cassandra", "Cassandra"), extra: true },
        { id: "elasticsearch", flag: "elasticsearchConnector", label: L("Elasticsearch / OpenSearch", "Elasticsearch / OpenSearch"), extra: true },
        { id: "kafka", flag: "kafkaConnector", label: L("Kafka (anche Debezium)", "Kafka (Debezium too)"), extra: true }
    ]

    // ---- the entries of the connectors

    const yesNo = [{ value: true, label: L("Sì", "Yes") }, { value: false, label: L("No", "No") }]
    const simpleSearchEntry = { id: "simpleSearch", path: ["simpleSearch"], type: "select", label: L("Cercata dalla Simple search", "Searched by the Simple search"), options: [{ value: undefined, label: L("Sì (predefinito)", "Yes (default)") }, { value: false, label: L("No", "No") }] }

    const API_ENTRY = [
        { id: "name", path: ["name"], type: "text", required: true, label: L("Nome", "Name"), help: L("Come la vedrai nella suite, es. \"Stazioni meteo\"", "How you will see it in the suite, e.g. \"Weather stations\"") },
        { id: "url", path: ["url"], type: "url", required: true, label: L("Indirizzo (URL)", "Address (URL)"), help: L("L'indirizzo completo che risponde con i dati, es. https://api.esempio.it/v1/stazioni", "The full address that answers with the data, e.g. https://api.example.org/v1/stations") },
        { id: "method", path: ["method"], type: "select", label: L("Metodo", "Method"), options: [{ value: undefined, label: L("GET (predefinito)", "GET (default)") }, { value: "POST", label: L("POST", "POST") }] },
        { id: "body", path: ["body"], type: "json", label: L("Corpo della richiesta (JSON)", "Request body (JSON)"), when: e => e.method == "POST" },
        {
            id: "auth", type: "select", label: L("Autenticazione", "Authentication"),
            options: [
                { value: "none", label: L("Nessuna", "None") },
                { value: "basic", label: L("Utente e password (Basic)", "User and password (Basic)") },
                { value: "client", label: L("Token OAuth 2.0 (client id e secret)", "OAuth 2.0 token (client id and secret)") },
                { value: "password", label: L("Token con utente e password (es. Keycloak)", "Token with user and password (e.g. Keycloak)") }
            ],
            read: e => { const a = e.headers?.Authorization; return !a ? "none" : a.type == "basic" ? "basic" : a.authProfile == "basic" || a.credentials?.username ? "password" : "client" },
            write: (value, e) => {
                if (value == "none") { const headers = { ...(e.headers || {}) }; delete headers.Authorization; return { headers: Object.keys(headers).length ? headers : undefined } }
                const old = e.headers?.Authorization || {}
                const auth = value == "basic" ? { type: "basic", alwaysSend: true, credentials: { username: old.credentials?.username || "", password: old.credentials?.password || "" } }
                    : value == "client" ? { type: "bearerToken", authProfile: "OAuth 2.0 Client Credentials Grant", credentials: { client_id: old.credentials?.client_id || "", client_secret: old.credentials?.client_secret || "" }, authUrl: { value: old.authUrl?.value || "", requestType: "POST" } }
                        : { type: "bearerToken", authProfile: "basic", credentials: { username: old.credentials?.username || "", password: old.credentials?.password || "" }, authUrl: { value: old.authUrl?.value || "", requestType: "POST" } }
                return { headers: { ...(e.headers || {}), Authorization: auth } }
            }
        },
        { id: "authUser", path: ["headers", "Authorization", "credentials", "username"], type: "text", label: L("Utente", "User"), when: e => ["basic", "password"].includes(authOf(e)) },
        { id: "authPassword", path: ["headers", "Authorization", "credentials", "password"], type: "password", label: L("Password", "Password"), when: e => ["basic", "password"].includes(authOf(e)) },
        { id: "clientId", path: ["headers", "Authorization", "credentials", "client_id"], type: "text", label: L("Client id", "Client id"), when: e => authOf(e) == "client" },
        { id: "clientSecret", path: ["headers", "Authorization", "credentials", "client_secret"], type: "password", label: L("Client secret", "Client secret"), when: e => authOf(e) == "client" },
        { id: "tokenUrl", path: ["headers", "Authorization", "authUrl", "value"], type: "url", label: L("Indirizzo del token", "Token address"), help: L("Es. https://login.esempio.it/oauth/token", "E.g. https://login.example.org/oauth/token"), when: e => ["client", "password"].includes(authOf(e)) },
        { id: "extraHeaders", type: "json", label: L("Altri header (JSON, facoltativi)", "Other headers (JSON, optional)"),
            help: L("Inviati così come sono a ogni richiesta, es. {\"X-Scope-OrgID\": \"tenant-a\"} per Loki con più tenant, o {\"X-API-Key\": \"...\"}", "Sent as they are with every request, e.g. {\"X-Scope-OrgID\": \"tenant-a\"} for a Loki with several tenants, or {\"X-API-Key\": \"...\"}"),
            read: e => { const extra = Object.fromEntries(Object.entries(e.headers || {}).filter(([name]) => name != "Authorization")); return Object.keys(extra).length ? extra : undefined },
            write: (value, e) => {
                const headers = e.headers?.Authorization ? { Authorization: e.headers.Authorization } : {}
                if (value && typeof value == "object" && !Array.isArray(value))
                    for (const [name, header] of Object.entries(value)) if (name != "Authorization") headers[name] = header
                return { headers: Object.keys(headers).length ? headers : undefined }
            } },
        { id: "incremental", type: "checkbox",
            read: e => !!e.incremental,
            write: (value, e) => ({ incremental: value ? true : undefined, incrementalParams: value ? { startDateFormat: "YYYY-MM-DD", ...(e.incrementalParams || {}) } : e.incrementalParams }),
            label: L("Incrementale: chiede solo i dati nuovi, per date", "Incremental: asks only the new data, by date"), help: L("Per le API che accettano una data di inizio (e di fine)", "For the APIs that accept a start (and end) date") },
        { id: "startDateParam", path: ["incrementalParams", "startDateParam"], type: "text", required: true, label: L("Parametro della data di inizio", "Start date parameter"), help: L("Il nome nella query string, es. from", "Its name in the query string, e.g. from"), when: e => e.incremental },
        { id: "endDateParam", path: ["incrementalParams", "endDateParam"], type: "text", label: L("Parametro della data di fine (facoltativo)", "End date parameter (optional)"), when: e => e.incremental },
        { id: "dateFormat", type: "select", label: L("Formato delle date", "Date format"), options: [{ value: "YYYY-MM-DD", label: L("2026-12-31", "2026-12-31") }, { value: "RFC 3339", label: L("2026-12-31T10:00:00.000Z (RFC 3339)", "2026-12-31T10:00:00.000Z (RFC 3339)") }, { value: "millis", label: L("Millisecondi (1798675200000)", "Milliseconds (1798675200000)") }], when: e => e.incremental,
            read: e => e.incrementalParams?.startDateFormat || "YYYY-MM-DD",
            write: (value, e) => ({ incrementalParams: { ...(e.incrementalParams || {}), startDateFormat: value, ...(e.incrementalParams?.endDateParam ? { endDateFormat: value } : {}) } }) },
        { id: "startDateValue", path: ["incrementalParams", "startDateValue"], type: "text", label: L("Da quando (la prima volta)", "From when (the first time)"), help: L("Es. 2026-01-01", "E.g. 2026-01-01"), when: e => e.incremental },
        { id: "maxWindowDays", type: "number", label: L("Giorni al massimo per richiesta (facoltativo)", "At most days per request (optional)"), help: L("Divide i periodi lunghi in più richieste", "Splits long periods into several requests"), when: e => e.incremental && e.incrementalParams?.endDateParam,
            read: e => e.incrementalParams?.maxWindow ? e.incrementalParams.maxWindow / 86400000 : "",
            write: (value, e) => ({ incrementalParams: { ...(e.incrementalParams || {}), maxWindow: value ? Number(value) * 86400000 : undefined } }) },
        { id: "paginated", type: "checkbox", label: L("Paginata (offset e limit)", "Paginated (offset and limit)"),
            read: e => !!e.pagination,
            write: (value, e) => ({ pagination: value ? { offsetParam: "offset", limitParam: "limit", limit: 100, ...(e.pagination || {}) } : undefined }) },
        { id: "offsetParam", path: ["pagination", "offsetParam"], type: "text", label: L("Parametro dell'offset", "Offset parameter"), when: e => !!e.pagination },
        { id: "limitParam", path: ["pagination", "limitParam"], type: "text", label: L("Parametro del limit", "Limit parameter"), when: e => !!e.pagination },
        { id: "limit", path: ["pagination", "limit"], type: "number", label: L("Elementi per pagina", "Items per page"), when: e => !!e.pagination },
        { id: "mapID", path: ["mapID"], type: "text", label: L("Mappa del Data Model Mapper (facoltativa)", "Data Model Mapper map (optional)"), help: L("Con un mapID i dati vengono trasformati dal mapper prima di essere salvati", "With a mapID the data are transformed by the mapper before they are stored") },
        { id: "simpleSearch", path: ["simpleSearch"], type: "select", label: L("Simple search", "Simple search"), options: [{ value: undefined, label: L("Sì (predefinito)", "Yes (default)") }, { value: false, label: L("No", "No") }, { value: "live", label: L("Sì, la risposta così com'è (con mapID)", "Yes, the answer as it is (with mapID)") }, { value: "mapped", label: L("Sì, trasformata dal mapper (con mapID)", "Yes, mapped by the mapper (with mapID)") }] }
    ]
    function authOf(e) { return API_ENTRY.find(f => f.id == "auth").read(e) }

    // the databases of the SQL connector (utils/sqlClients.js); not SQL: Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki (utils/tableSources.js)
    const SQL_CLIENTS = [["postgres", "PostgreSQL"], ["redshift", "Amazon Redshift"], ["mysql", "MySQL"], ["mariadb", "MariaDB"], ["singlestore", "SingleStore"], ["mssql", "SQL Server"], ["oracle", "Oracle"],
        ["clickhouse", "ClickHouse"], ["snowflake", "Snowflake"], ["bigquery", "BigQuery"], ["druid", "Apache Druid"], ["pinot", "Apache Pinot"], ["duckdb", "DuckDB"], ["exasol", "Exasol"], ["ignite", "Apache Ignite"],
        ["vertica", "Vertica"], ["hana", "SAP HANA"], ["db2", "IBM Db2"], ["influxdb", "InfluxDB 3 (SQL)"],
        ["googlesheets", "Google Sheets"], ["deltalake", "Delta Lake (MinIO / S3)"], ["iceberg", "Iceberg (MinIO / S3)"], ["hudi", "Hudi (MinIO / S3)"], ["hive", "Hive: cartelle di Parquet (MinIO / S3)"],
        ["prometheus", "Prometheus: metriche (PromQL)"], ["loki", "Loki: log (LogQL)"]]
    const OPTIONAL_DRIVERS = ["snowflake", "bigquery", "duckdb", "exasol", "ignite", "vertica", "hana", "db2"]
    const SERIES = ["prometheus", "loki"]
    const NOT_SQL = ["googlesheets", "deltalake", "iceberg", "hudi", "hive", ...SERIES]
    const LAKE = ["deltalake", "iceberg", "hudi", "hive"]
    const is = (...kinds) => e => kinds.includes(e.client)
    const not = (...kinds) => e => !kinds.includes(e.client)
    const SQL_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name"), when: not(...SERIES) },
        { id: "seriesName", path: ["name"], type: "text", required: true, label: L("Nome", "Name"), when: is(...SERIES), help: L("Fa parte della sorgente delle righe (prometheus://host/query/<nome>)", "Part of the source of the rows (prometheus://host/query/<name>)") },
        { id: "client", path: ["client"], type: "select", required: true, label: L("Database", "Database"), options: SQL_CLIENTS.map(([value, label]) => ({ value, label: L(label, label) })) },
        // not installed with the suite (POST /api/drivers installs it here)
        { id: "driver", type: "driver", when: is(...OPTIONAL_DRIVERS) },
        { id: "host", path: ["connection", "host"], type: "text", required: true, label: L("Host", "Host"), when: not("duckdb", "googlesheets"),
            help: L("Druid: il router (porta 8888); Pinot: il broker (8099); Exasol: anche exa1..3; Vertica: porta 5433; SAP HANA: 30015 (HANA Cloud: 443 con connessione sicura); Db2: 50000; InfluxDB 3: 8181; Delta Lake, Iceberg, Hudi e Hive: il server MinIO o S3, senza http://; Prometheus (9090) e Loki (3100): il server, o il suo indirizzo intero con un percorso, es. https://monitor.example.org/prometheus",
                "Druid: the router (port 8888); Pinot: the broker (8099); Exasol: also exa1..3; Vertica: port 5433; SAP HANA: 30015 (HANA Cloud: 443 with secure connection); Db2: 50000; InfluxDB 3: 8181; Delta Lake, Iceberg, Hudi and Hive: the MinIO or S3 server, without http://; Prometheus (9090) and Loki (3100): the server, or its whole address with a path, e.g. https://monitor.example.org/prometheus") },
        { id: "port", path: ["connection", "port"], type: "number", label: L("Porta (vuota: quella predefinita)", "Port (empty: the default one)"), when: not("duckdb", "googlesheets") },
        { id: "ssl", path: ["connection", "ssl"], type: "checkbox", label: L("Connessione sicura (https / TLS)", "Secure connection (https / TLS)"), when: is("druid", "pinot", "vertica", "hana", "db2", "influxdb", ...LAKE, ...SERIES) },
        { id: "database", path: ["connection", "database"], type: "text", required: true, label: L("Database (Oracle: service name; BigQuery: dataset)", "Database (Oracle: service name; BigQuery: dataset)"), when: not("druid", "pinot", "exasol", "ignite", "duckdb", "hana", ...NOT_SQL) },
        { id: "hanaTenant", path: ["connection", "database"], type: "text", label: L("Database tenant (facoltativo)", "Tenant database (optional)"), when: is("hana"), help: L("Con la porta del database di sistema (3xx13); vuoto: quello della porta. Le tabelle come SCHEMA.TABELLA", "With the port of the system database (3xx13); empty: that of the port. The tables as SCHEMA.TABLE") },
        { id: "schema", path: ["connection", "database"], type: "text", label: L("Schema (facoltativo)", "Schema (optional)"), when: is("exasol", "ignite"), help: L("Ignite: vuoto PUBLIC", "Ignite: empty PUBLIC") },
        { id: "file", path: ["connection", "database"], type: "text", required: true, label: L("File del database", "Database file"), when: is("duckdb"), help: L("Il percorso sul computer (o nel container) del Source-Connector e del Query-Engine; aperto in sola lettura", "Its path on the computer (or in the container) of the Source-Connector and the Query-Engine; opened read only") },
        { id: "spreadsheet", path: ["connection", "database"], type: "text", required: true, label: L("Id del foglio di calcolo", "Spreadsheet id"), when: is("googlesheets"), help: L("Nel suo indirizzo: docs.google.com/spreadsheets/d/<id>/", "In its address: docs.google.com/spreadsheets/d/<id>/") },
        { id: "bucket", path: ["connection", "database"], type: "text", required: true, label: L("Bucket", "Bucket"), when: is(...LAKE) },
        { id: "user", path: ["connection", "user"], type: "text", label: L("Utente (solo lettura!)", "User (read only!)"), when: not("duckdb", "influxdb", ...NOT_SQL) },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password"), when: not("duckdb", "influxdb", ...NOT_SQL) },
        { id: "influxToken", path: ["connection", "token"], type: "password", label: L("Token (in sola lettura)", "Token (read only)"), when: is("influxdb"), help: L("Un token del database (Bearer)", "A database token (Bearer)") },
        { id: "seriesUser", path: ["connection", "user"], type: "text", label: L("Utente (basic auth, facoltativo)", "User (basic auth, optional)"), when: is(...SERIES) },
        { id: "seriesPassword", path: ["connection", "password"], type: "password", label: L("Password (basic auth)", "Password (basic auth)"), when: is(...SERIES) },
        { id: "token", path: ["connection", "token"], type: "password", label: L("Oppure un token (Bearer)", "Or a token (Bearer)"), when: is(...SERIES) },
        { id: "tenant", path: ["connection", "tenant"], type: "text", label: L("Tenant (facoltativo)", "Tenant (optional)"), when: is(...SERIES), help: L("L'header X-Scope-OrgID di Loki, Mimir o Cortex con più tenant", "The X-Scope-OrgID header of Loki, Mimir or Cortex with more tenants") },
        { id: "accessKey", path: ["connection", "user"], type: "text", label: L("Access key", "Access key"), when: is(...LAKE) },
        { id: "secretKey", path: ["connection", "password"], type: "password", label: L("Secret key", "Secret key"), when: is(...LAKE) },
        { id: "apiKey", path: ["connection", "apiKey"], type: "password", label: L("Chiave API (per un foglio visibile a chi ha il link)", "API key (for a sheet anyone with the link can see)"), when: is("googlesheets") },
        { id: "credentials", path: ["connection", "options", "credentials"], type: "json", label: L("Oppure un service account (il JSON della sua chiave)", "Or a service account (the JSON of its key)"), when: is("googlesheets"),
            help: L("Condividi il foglio con il suo client_email; servono client_email e private_key", "Share the sheet with its client_email; client_email and private_key are needed") },
        { id: "cache", path: ["connection", "options", "cache"], type: "text", label: L("Cache per le query (facoltativa)", "Cache for the queries (optional)"), when: is("ignite"), help: L("Vuoto: quella della tabella (SQL_<SCHEMA>_<TABELLA>); necessaria con una query", "Empty: that of the table (SQL_<SCHEMA>_<TABLE>); needed with a query") },
        { id: "table", path: ["table"], type: "text", label: L("Tabella (schema.tabella)", "Table (schema.table)"), help: L("Oppure una query qui sotto", "Or a query below"), when: not(...NOT_SQL) },
        { id: "sheet", path: ["table"], type: "text", required: true, label: L("Foglio", "Sheet"), when: is("googlesheets"), help: L("Il nome del foglio, es. Foglio1, o un intervallo, es. Foglio1!A1:F; la prima riga sono i nomi delle colonne", "The name of the sheet, e.g. Sheet1, or a range, e.g. Sheet1!A1:F; the first row holds the names of the columns") },
        { id: "folder", path: ["table"], type: "text", required: true, label: L("Cartella della tabella nel bucket", "Folder of the table in the bucket"), when: is(...LAKE), help: L("Quella con _delta_log (Delta Lake), metadata/ (Iceberg) o .hoodie (Hudi); Hive: la cartella con le sottocartelle anno=2026/..., es. warehouse/vendite", "The one with _delta_log (Delta Lake), metadata/ (Iceberg) or .hoodie (Hudi); Hive: the folder with the year=2026/... folders, e.g. warehouse/sales") },
        { id: "query", path: ["query"], type: "text", label: L("Query (una SELECT, in alternativa alla tabella)", "Query (one SELECT, instead of the table)"), when: not(...NOT_SQL) },
        { id: "seriesQuery", path: ["query"], type: "text", required: true, label: L("Query", "Query"), when: is(...SERIES),
            help: L("Prometheus: PromQL, es. rate(http_requests_total[5m]); Loki: LogQL, es. {app=\"api\"} |= \"error\" (o una query di metriche, es. count_over_time(...))", "Prometheus: PromQL, e.g. rate(http_requests_total[5m]); Loki: LogQL, e.g. {app=\"api\"} |= \"error\" (or a metric query, e.g. count_over_time(...))") },
        { id: "range", path: ["range"], type: "text", label: L("Periodo letto a ogni poll", "Period read at every poll"), when: is(...SERIES),
            help: L("L'ultimo tratto di tempo fino ad adesso, es. 30m, 6h, 7d; vuoto 1h. Le righe lette sostituiscono quelle del poll precedente (con Incrementale: solo il primo poll)", "The last stretch of time up to now, e.g. 30m, 6h, 7d; empty 1h. The rows read replace those of the poll before (with Incremental: only the first poll)") },
        { id: "step", path: ["step"], type: "text", label: L("Passo (facoltativo)", "Step (optional)"), when: is(...SERIES),
            help: L("Un punto ogni..., es. 1m (Prometheus e query di metriche di Loki); vuoto: il periodo / 1000, almeno 15s", "A point every..., e.g. 1m (Prometheus and metric queries of Loki); empty: the period / 1000, at least 15s") },
        { id: "seriesIncremental", path: ["incremental"], type: "checkbox", label: L("Incrementale: aggiunge solo i punti (o le righe di log) nuovi", "Incremental: adds only the new points (or log lines)"), when: is(...SERIES),
            help: L("Ogni poll legge da dove si era fermato il precedente fino ad adesso, e le righe si sommano a quelle già salvate; il primo poll legge il periodo qui sopra, o dalla data qui sotto", "Every poll reads from where the one before stopped up to now, and the rows add up to those already stored; the first poll reads the period above, or from the date below") },
        { id: "seriesStart", path: ["startValue"], type: "text", label: L("Primo poll da (facoltativo)", "First poll from (optional)"), when: e => is(...SERIES)(e) && e.incremental === true,
            help: L("Una data, es. 2026-01-01: il primo poll legge da lì (fin dove Prometheus o Loki tengono i dati)", "A date, e.g. 2026-01-01: the first poll reads from there (as far back as Prometheus or Loki keep the data)") },
        { id: "lag", path: ["lag"], type: "text", label: L("Ritardo (facoltativo)", "Lag (optional)"), when: is(...SERIES),
            help: L("Legge fino ad adesso meno questo tempo, es. 2m: i dati che arrivano in ritardo non vengono persi (utile soprattutto con Incrementale)", "Reads up to now minus this time, e.g. 2m: the data that comes late is not lost (useful above all with Incremental)") },
        { id: "limit", path: ["limit"], type: "number", label: L("Righe di log per richiesta (facoltativo)", "Log lines per request (optional)"), when: is("loki"),
            help: L("Vuoto: la dimensione del batch; al massimo quello che accetta Loki (max_entries_limit_per_query, di solito 5000). Tutte le righe del periodo vengono lette, una richiesta dopo l'altra", "Empty: the batch size; at most what Loki allows (max_entries_limit_per_query, usually 5000). All the lines of the period are read, one request after the other") },
        { id: "idColumn", path: ["idColumn"], type: "text", label: L("Colonna identificativa (facoltativa)", "Id column (optional)"), when: not(...SERIES) },
        { id: "incrementalColumn", path: ["incrementalColumn"], type: "text", label: L("Colonna incrementale (facoltativa)", "Incremental column (optional)"), help: L("Una data di modifica o un numero crescente: legge solo le righe nuove", "A change date or a growing number: reads only the new rows"), when: not(...NOT_SQL) },
        simpleSearchEntry
    ]
    const MONGODB_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "uri", path: ["connection", "uri"], type: "text", required: true, label: L("Indirizzo MongoDB", "MongoDB address"), help: L("mongodb://utente:password@host:27017/?authSource=admin", "mongodb://user:password@host:27017/?authSource=admin") },
        { id: "database", path: ["database"], type: "text", required: true, label: L("Database", "Database") },
        { id: "collection", path: ["collection"], type: "text", required: true, label: L("Collezione", "Collection") },
        { id: "filter", path: ["filter"], type: "json", label: L("Filtro (JSON, facoltativo)", "Filter (JSON, optional)") },
        { id: "incrementalField", path: ["incrementalField"], type: "text", label: L("Campo incrementale (facoltativo)", "Incremental field (optional)") },
        { id: "subscribe", path: ["subscribe"], type: "checkbox", label: L("Segui i cambiamenti in tempo reale (serve un replica set)", "Follow the changes as they happen (needs a replica set)") },
        simpleSearchEntry
    ]
    const REDIS_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "host", path: ["connection", "host"], type: "text", required: true, label: L("Host", "Host") },
        { id: "port", path: ["connection", "port"], type: "number", label: L("Porta (vuota: 6379)", "Port (empty: 6379)") },
        { id: "db", path: ["connection", "db"], type: "number", label: L("Database (numero, vuoto: 0)", "Database (number, empty: 0)") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") },
        { id: "match", path: ["match"], type: "text", label: L("Chiavi (pattern, es. sensor:*)", "Keys (pattern, e.g. sensor:*)"), help: L("Oppure uno stream qui sotto", "Or a stream below") },
        { id: "stream", path: ["stream"], type: "text", label: L("Stream", "Stream") },
        { id: "subscribe", path: ["subscribe"], type: "checkbox", label: L("Stream: in tempo reale", "Stream: as the entries arrive"), when: e => !!e.stream },
        simpleSearchEntry
    ]
    const CASSANDRA_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "host", path: ["connection", "host"], type: "text", required: true, label: L("Host (host:porta)", "Host (host:port)") },
        { id: "localDataCenter", path: ["connection", "localDataCenter"], type: "text", required: true, label: L("Data center locale", "Local data center"), help: L("Es. datacenter1", "E.g. datacenter1") },
        { id: "keyspace", path: ["connection", "keyspace"], type: "text", label: L("Keyspace", "Keyspace") },
        { id: "user", path: ["connection", "user"], type: "text", label: L("Utente", "User") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") },
        { id: "table", path: ["table"], type: "text", required: true, label: L("Tabella (keyspace.tabella)", "Table (keyspace.table)") },
        simpleSearchEntry
    ]
    const ELASTICSEARCH_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "client", path: ["client"], type: "select", label: L("Prodotto", "Product"), options: [{ value: undefined, label: L("Elasticsearch", "Elasticsearch") }, { value: "opensearch", label: L("OpenSearch", "OpenSearch") }] },
        { id: "url", path: ["connection", "url"], type: "url", required: true, label: L("Indirizzo", "Address"), help: L("Es. https://es.esempio.it:9200", "E.g. https://es.example.org:9200") },
        { id: "user", path: ["connection", "user"], type: "text", label: L("Utente", "User") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") },
        { id: "apiKey", path: ["connection", "apiKey"], type: "password", label: L("Oppure API key", "Or API key") },
        { id: "index", path: ["index"], type: "text", required: true, label: L("Indice (anche logs-*)", "Index (logs-* too)") },
        { id: "incrementalField", path: ["incrementalField"], type: "text", label: L("Campo incrementale (es. @timestamp)", "Incremental field (e.g. @timestamp)") },
        simpleSearchEntry
    ]
    const KAFKA_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "brokers", path: ["connection", "brokers"], type: "list", required: true, label: L("Broker (host:porta, separati da virgola)", "Brokers (host:port, comma separated)") },
        { id: "topic", path: ["topic"], type: "text", required: true, label: L("Topic", "Topic") },
        { id: "format", path: ["format"], type: "select", label: L("Formato dei messaggi", "Message format"), options: [{ value: undefined, label: L("JSON (predefinito)", "JSON (default)") }, { value: "text", label: L("Testo", "Text") }, { value: "debezium", label: L("Debezium (CDC)", "Debezium (CDC)") }] },
        { id: "mode", path: ["mode"], type: "select", label: L("Messaggi", "Messages"), options: [{ value: undefined, label: L("Uno per messaggio (predefinito)", "One per message (default)") }, { value: "upsert", label: L("Uno per chiave, l'ultimo", "One per key, the latest") }] },
        { id: "saslUser", path: ["connection", "sasl", "username"], type: "text", label: L("Utente SASL (facoltativo)", "SASL user (optional)") },
        { id: "saslPassword", path: ["connection", "sasl", "password"], type: "password", label: L("Password SASL", "SASL password") },
        simpleSearchEntry
    ]

    // ---- the ready searches of the frontend (presetSearches): a button, or a group holding its buttons

    const isGroup = e => Array.isArray(e.searches)
    const PRESET_ENTRY = [
        { id: "kind", type: "select", label: L("Tipo", "Kind"),
            options: [{ value: "search", label: L("Pulsante (una ricerca)", "Button (one search)") }, { value: "group", label: L("Gruppo di pulsanti", "Group of buttons") }],
            read: e => isGroup(e) ? "group" : "search",
            write: (value, e) => value == "group"
                ? { group: e.group || "", searches: isGroup(e) ? e.searches : [], label: undefined, filters: undefined, fields: undefined, result: undefined, match: undefined, sameElement: undefined }
                : { searches: undefined, label: e.label || "", filters: e.filters || [{ key: "", value: "" }] } },
        { id: "label", path: ["label"], type: "text", required: true, label: L("Etichetta del pulsante", "Button label"), when: e => !isGroup(e) },
        { id: "group", path: ["group"], type: "text", label: L("Gruppo (facoltativo)", "Group (optional)"), help: L("I pulsanti con lo stesso gruppo stanno insieme nei layout a gruppi", "The buttons of the same group stay together in the layouts with groups"), when: e => !isGroup(e) },
        { id: "groupName", path: ["group"], type: "text", required: true, label: L("Nome del gruppo", "Group name"), when: isGroup },
        { id: "collections", path: ["collections"], type: "list", label: L("Collezioni in cui cerca (facoltative)", "Collections searched (optional)"),
            help: L("Id separati da virgola, es. orion, sql: il pulsante le seleziona in \"Cerca in\"; vuoto: la scelta dell'utente resta com'è. In un gruppo: per tutti i suoi pulsanti", "Comma separated ids, e.g. orion, sql: the button selects them in \"Search in\"; empty: the choice of the user stays as it is. In a group: for all its buttons") },
        { id: "filters", path: ["filters"], type: "json", required: true, label: L("Filtri (JSON)", "Filters (JSON)"), when: e => !isGroup(e),
            help: L("Es. [{\"key\": \"source\", \"value\": \"https://...\"}]. Altri tipi: {\"key\", \"from\", \"to\"} (date), {\"key\", \"exists\": true}, {\"key\", \"min\", \"max\"}, {\"key\", \"in\": [...]}, {\"key\", \"not\"}, {\"key\", \"contains\"}, {\"key\", \"startsWith\"}",
                "E.g. [{\"key\": \"source\", \"value\": \"https://...\"}]. Other kinds: {\"key\", \"from\", \"to\"} (dates), {\"key\", \"exists\": true}, {\"key\", \"min\", \"max\"}, {\"key\", \"in\": [...]}, {\"key\", \"not\"}, {\"key\", \"contains\"}, {\"key\", \"startsWith\"}") },
        { id: "searches", path: ["searches"], type: "json", required: true, label: L("Pulsanti del gruppo (JSON)", "Buttons of the group (JSON)"), when: isGroup,
            help: L("Una lista di pulsanti, ciascuno come quelli singoli: [{\"label\": \"...\", \"filters\": [{\"key\": \"...\", \"value\": \"...\"}]}, ...]", "A list of buttons, each like the single ones: [{\"label\": \"...\", \"filters\": [{\"key\": \"...\", \"value\": \"...\"}]}, ...]") },
        { id: "match", path: ["match"], type: "select", label: L("Filtri da soddisfare", "Filters to match"), options: [{ value: undefined, label: L("Tutti (predefinito)", "All (default)") }, { value: "any", label: L("Almeno uno", "At least one") }], when: e => !isGroup(e) },
        { id: "sameElement", path: ["sameElement"], type: "text", label: L("Stesso elemento (facoltativo)", "Same element (optional)"), help: L("Il percorso di una lista: i filtri valgono per uno stesso suo elemento, es. data", "The path of a list: the filters apply to one same element of it, e.g. data"), when: e => !isGroup(e) },
        { id: "result", path: ["result"], type: "json", label: L("Risultato (JSON, facoltativo)", "Result (JSON, optional)"), when: e => !isGroup(e),
            help: L("Es. {\"type\": \"count\"} o {\"type\": \"stats\", \"by\": [\"created:day\"], \"measures\": [\"avg(value)\"]}; vuoto: i documenti", "E.g. {\"type\": \"count\"} or {\"type\": \"stats\", \"by\": [\"created:day\"], \"measures\": [\"avg(value)\"]}; empty: the documents") },
        { id: "fields", path: ["fields"], type: "json", label: L("Campi dei risultati (JSON, facoltativo)", "Fields of the results (JSON, optional)"), when: e => !isGroup(e),
            help: L("Es. {\"mode\": \"narrow\", \"paths\": [\"apps.bulgaria\"]} (mode: select, extract o narrow)", "E.g. {\"mode\": \"narrow\", \"paths\": [\"apps.bulgaria\"]} (mode: select, extract or narrow)") }
    ]

    // ---- the collections: the names shown by the frontend, the MongoDB collections and PostgreSQL tables

    const BASE_COLLECTIONS = ["api", "orion", "minio"]
    const DEFAULT_LABELS = { api: "Sources", orion: "Datapoints", minio: "MinIO", sql: "Databases", cassandra: "Cassandra", redis: "Redis", mongodb: "MongoDB", elasticsearch: "Elasticsearch", kafka: "Kafka" }
    const collectionOn = id => v => BASE_COLLECTIONS.includes(id) || !!v["connector_" + id]
    const allCollections = () => [...BASE_COLLECTIONS, ...CONNECTORS.filter(c => c.extra).map(c => c.id)]

    // ---- the intervals and batches of the connectors of the Source-Connector, shown when the connector is on

    const SHORT = { api: "API", sql: "SQL", cassandra: "Cassandra", redis: "Redis", mongodb: "MongoDB", elasticsearch: "Elasticsearch", kafka: "Kafka" }
    const TUNING_LABELS = {
        pollInterval: L("legge ogni (minuti)", "reads every (minutes)"), batchSize: L("righe per lotto", "rows per batch"),
        fetchSize: L("righe per pagina", "rows per page"), retryInterval: L("riprova dopo (secondi) se il server non risponde", "tries again after (seconds) when the server does not answer"),
        clientId: L("client id", "client id")
    }
    const TUNING = [
        ["api", "apiConnectorConfig", ["pollInterval"]],
        ["sql", "sqlConnectorConfig", ["pollInterval", "batchSize"]],
        ["cassandra", "cassandraConnectorConfig", ["pollInterval", "fetchSize"]],
        ["redis", "redisConnectorConfig", ["pollInterval", "batchSize", "retryInterval"]],
        ["mongodb", "mongodbConnectorConfig", ["pollInterval", "batchSize", "retryInterval"]],
        ["elasticsearch", "elasticsearchConnectorConfig", ["pollInterval", "batchSize"]],
        ["kafka", "kafkaConnectorConfig", ["clientId", "batchSize", "retryInterval"]]
    ]
    const tuningFields = () => TUNING.flatMap(([id, block, keys]) => keys.map(key => {
        const label = L(`${SHORT[id]}: ${TUNING_LABELS[key].it}`, `${SHORT[id]}: ${TUNING_LABELS[key].en}`)
        const base = { id: `${id}_${key}`, label, advanced: true, when: v => !!v["connector_" + id] }
        const targets = [["sc", block, key]]
        if (key == "pollInterval") return { ...base, ...ms(MIN, targets) }
        if (key == "retryInterval") return { ...base, ...ms(SEC, targets) }
        return { ...base, type: key == "clientId" ? "text" : "number", targets }
    }))

    // ---- the fields of the backends

    // The Data Model Mapper, as the backends read it (utils/dmmEndpoints.js): each address its own key when it is set,
    // else dmmBaseUrl + its path. reportEndpoint and feedbackEndpoint: the Source-Connector only
    const DMM = {
        mapEndpoint: { path: "/api/map/transform", label: L("Trasformazione", "Transformation") },
        parseEndpoint: { path: "/api/parse", label: L("Lettura dei dati", "Parsing of the data") },
        getMapEndpoint: { path: "/api/map", label: L("Ricerca della mappa", "Search of the map") },
        sessionEndpoint: { path: "/api/output?", label: L("Parti di una sessione", "Parts of a session") },
        reportEndpoint: { path: "/api/reportSync", label: L("Stato di una sessione (solo Source-Connector)", "State of a session (Source-Connector only)"), sc: true },
        feedbackEndpoint: { path: "/api/feedback", label: L("Conferma delle parti salvate (solo Source-Connector)", "Confirmation of the parts stored (Source-Connector only)"), sc: true }
    }
    const dmmFiles = key => DMM[key].sc ? ["sc"] : ["sc", "qe"]
    // the base address in the files: dmmBaseUrl, else that of a mapEndpoint written with the usual path (older files)
    const dmmBase = s => {
        const base = s.get("sc", "dmmBaseUrl") ?? s.get("qe", "dmmBaseUrl")
        if (typeof base == "string") return base.trim().replace(/\/+$/, "")
        const map = s.get("sc", "mapEndpoint") ?? s.get("qe", "mapEndpoint")
        return typeof map == "string" && map.trim().endsWith(DMM.mapEndpoint.path) ? map.trim().slice(0, -DMM.mapEndpoint.path.length) : ""
    }
    // an address written in a file: "" when it is just the base address + its path (nothing of its own)
    const dmmOwn = (s, key, file) => {
        const value = s.get(file, key), base = dmmBase(s)
        return typeof value == "string" && (!value.trim() || base && value.trim() == base + DMM[key].path) ? "" : value
    }
    const realmBase = v => `${String(v.idmHost || "").replace(/\/+$/, "")}/realms/${v.authRealm || "master"}`
    // simpleSearchOptions.api: true / false, or { enabled, mappedApis } (the APIs with a mapID: "live" or "mapped"); the
    // same value written by both its fields (ssApi, ssMappedApis), whichever is changed
    const ssApiValue = (s, v) => {
        const old = s.get("qe", "simpleSearchOptions", "api")
        const object = old !== null && typeof old == "object"
        const mapped = v.ssMappedApis || "live"
        if (!object && mapped == "live") return v.ssApi !== false
        const value = { ...(object ? old : {}), enabled: v.ssApi !== false }
        if (mapped != "live" || object && old.mappedApis !== undefined) value.mappedApis = mapped
        return value
    }

    const STEPS = [
        {
            id: "welcome",
            title: L("Benvenuto", "Welcome"),
            intro: L("Questa configurazione guidata scrive i file di configurazione del Source-Connector, del Query-Engine e del frontend. Ti chiede solo il necessario: tutto il resto resta com'è, commenti compresi, e prima di salvare vedrai l'elenco delle modifiche. Dei file esistenti viene sempre fatta una copia di sicurezza.",
                "This guided setup writes the configuration files of the Source-Connector, of the Query-Engine and of the frontend. It asks only what is needed: everything else stays as it is, comments included, and before saving you will see the list of the changes. A backup copy of the existing files is always made."),
            fields: []
        },
        {
            id: "databases",
            title: L("Database e archivio file", "Databases and file storage"),
            intro: L("Dove la suite salva i dati. Servono MongoDB e MinIO; PostgreSQL serve per le query SQL. Usa il pulsante Prova per controllare che i dati siano giusti.",
                "Where the suite keeps the data. MongoDB and MinIO are needed; PostgreSQL is needed for the SQL queries. Use the Test button to check what you typed."),
            fields: [
                { id: "mongo", type: "text", label: L("MongoDB", "MongoDB"), required: true, targets: both("mongo"), help: L("Indirizzo completo, con il nome del database: mongodb://utente:password@host:27017/nomeDatabase", "Full address, with the database name: mongodb://user:password@host:27017/databaseName"), secret: "url", check: { kind: "mongo", params: v => ({ url: v.mongo }) } },
                { group: L("PostgreSQL", "PostgreSQL"), check: { kind: "postgres", params: v => ({ host: v.pgHost, port: v.pgPort, database: v.pgDatabase, user: v.pgUser, password: v.pgPassword }) } },
                { id: "pgHost", type: "text", label: L("Host", "Host"), targets: both("postgreConfig", "host") },
                { id: "pgPort", type: "number", label: L("Porta", "Port"), targets: both("postgreConfig", "port"), help: L("Di solito 5432", "Usually 5432") },
                { id: "pgDatabase", type: "text", label: L("Database", "Database"), targets: both("postgreConfig", "database") },
                { id: "pgUser", type: "text", label: L("Utente", "User"), targets: both("postgreConfig", "user") },
                { id: "pgPassword", type: "password", label: L("Password", "Password"), targets: both("postgreConfig", "password"), secret: true },
                { group: L("PostgreSQL per le query SQL degli utenti (utente in sola lettura)", "PostgreSQL for the users' SQL queries (read only user)"), advanced: true, check: { kind: "postgres", params: v => ({ host: v.pgrHost, port: v.pgrPort, database: v.pgrDatabase, user: v.pgrUser, password: v.pgrPassword }) } },
                { id: "pgrHost", type: "text", label: L("Host", "Host"), targets: both("postgreReaderConfig", "host"), advanced: true },
                { id: "pgrPort", type: "number", label: L("Porta", "Port"), targets: both("postgreReaderConfig", "port"), advanced: true },
                { id: "pgrDatabase", type: "text", label: L("Database", "Database"), targets: both("postgreReaderConfig", "database"), advanced: true },
                { id: "pgrUser", type: "text", label: L("Utente", "User"), targets: both("postgreReaderConfig", "user"), advanced: true },
                { id: "pgrPassword", type: "password", label: L("Password", "Password"), targets: both("postgreReaderConfig", "password"), secret: true, advanced: true },
                { group: L("MinIO (archivio dei file)", "MinIO (file storage)"), check: { kind: "minio", params: v => ({ endPoint: v.minioEndPoint, port: v.minioPort, useSSL: v.minioSSL, accessKey: v.minioAccessKey, secretKey: v.minioSecretKey }) } },
                { id: "minioEndPoint", type: "text", label: L("Host", "Host"), targets: both("minioConfig", "endPoint"), help: L("Solo il nome, senza http://, es. minio.esempio.it", "Only the name, without http://, e.g. minio.example.org") },
                { id: "minioPort", type: "number", label: L("Porta", "Port"), targets: both("minioConfig", "port"), help: L("Di solito 9000 (443 con https)", "Usually 9000 (443 with https)") },
                { id: "minioSSL", type: "checkbox", label: L("Connessione sicura (https)", "Secure connection (https)"), targets: both("minioConfig", "useSSL") },
                { id: "minioAccessKey", type: "text", label: L("Access key", "Access key"), targets: both("minioConfig", "accessKey") },
                { id: "minioSecretKey", type: "password", label: L("Secret key", "Secret key"), targets: both("minioConfig", "secretKey"), secret: true },
                { group: L("MinIO: bucket, cartelle e proprietari dei file", "MinIO: buckets, folders and owners of the files"), advanced: true },
                { id: "minioDefaultBucket", type: "text", label: L("Bucket predefinito", "Default bucket"), targets: both("minioConfig", "defaultBucket"), advanced: true,
                    help: L("Usato quando l'utente non ne ha uno suo (senza login, o senza l'API dell'utente dei backend); vuoto: defaultbucket", "Used when the user has none of their own (without login, or without the user API of the backends); empty: defaultbucket") },
                { id: "minioInputFolder", type: "text", label: L("Cartella dei file di ogni utente", "Folder of the files of each user"), targets: both("minioConfig", "defaultInputFolderName"), advanced: true,
                    help: L("Nel bucket: <email dell'utente>/<questa cartella>, es. data model mapper", "In the bucket: <email of the user>/<this folder>, e.g. data model mapper") },
                { id: "minioSubscribeAll", type: "checkbox", label: L("Segui le notifiche di tutti i bucket (file nuovi o cambiati)", "Follow the notifications of every bucket (new or changed files)"), targets: [["sc", "minioConfig", "subscribe", "all"]], advanced: true },
                { id: "minioSubscribeBuckets", type: "list", label: L("Bucket seguiti", "Buckets followed"), targets: [["sc", "minioConfig", "subscribe", "buckets"]], advanced: true, when: v => !v.minioSubscribeAll, help: L("Separati da virgola", "Comma separated") },
                { id: "ownerInfoEndpoint", type: "url", label: L("API dei proprietari dei file (facoltativa, es. BeOpen)", "API of the owners of the files (optional, e.g. BeOpen)"), targets: both("minioConfig", "ownerInfoEndpoint"), advanced: true,
                    help: L("Chi ha caricato ciascun file (<indirizzo>/createdBy, <indirizzo>/user/listFiles); vuota: nessuna", "Who uploaded each file (<address>/createdBy, <address>/user/listFiles); empty: none") },
                { id: "updateOwner", type: "select", label: L("Quando chiedere il proprietario", "When to ask for the owner"), advanced: true, keys: both("updateOwner"), when: v => !!v.ownerInfoEndpoint,
                    options: [{ value: "later", label: L("Dopo, al login dell'utente (Query-Engine) - later", "Later, when the user logs in (Query-Engine) - later") }, { value: "sync", label: L("Subito, a ogni file sincronizzato (Source-Connector)", "At once, at every file synchronized (Source-Connector)") }],
                    read: s => (s.get("sc", "updateOwner") ?? s.get("qe", "updateOwner")) == "later" ? "later" : "sync",
                    write: (value, s) => {
                        const old = s.get("sc", "updateOwner") ?? s.get("qe", "updateOwner")
                        const v = value == "later" ? "later" : old && old != "later" ? old : "sync"
                        return [{ file: "sc", path: ["updateOwner"], value: v }, { file: "qe", path: ["updateOwner"], value: v }]
                    } }
            ]
        },
        {
            id: "services",
            title: L("Servizi e indirizzi", "Services and addresses"),
            intro: L("Le porte dei due backend e gli indirizzi con cui il browser li raggiunge. Se usi Docker con un proxy, scrivi gli indirizzi pubblici.",
                "The ports of the two backends and the addresses the browser reaches them at. With Docker behind a proxy, write the public addresses."),
            fields: [
                { id: "scPort", type: "number", label: L("Porta del Source-Connector", "Source-Connector port"), help: L("Di solito 3000", "Usually 3000"),
                    read: s => s.layout == "shared" ? s.get("sc", "sourceConnectorPort") ?? s.get("sc", "port") : s.get("sc", "port"),
                    write: (value, s) => [{ file: "sc", path: [s.layout == "shared" ? "sourceConnectorPort" : "port"], value: Number(value) }], keys: [["sc", "port"], ["sc", "sourceConnectorPort"]] },
                { id: "qePort", type: "number", label: L("Porta del Query-Engine", "Query-Engine port"), help: L("Di solito 3001", "Usually 3001"),
                    read: s => s.layout == "shared" ? s.get("qe", "queryEnginePort") ?? s.get("qe", "port") : s.get("qe", "port"),
                    write: (value, s) => [{ file: "qe", path: [s.layout == "shared" ? "queryEnginePort" : "port"], value: Number(value) }], keys: [["qe", "port"], ["qe", "queryEnginePort"]] },
                { group: L("Come il browser raggiunge la suite", "How the browser reaches the suite") },
                { id: "dashboardBaseURL", type: "url", label: L("Indirizzo del frontend", "Frontend address"), targets: [["fe", "dashboardBaseURL"]], help: L("Quello che gli utenti aprono, es. http://localhost:4300", "The one the users open, e.g. http://localhost:4300") },
                { id: "queryEngineBaseUrl", type: "url", label: L("Indirizzo del Query-Engine", "Query-Engine address"), targets: [["fe", "queryEngineBaseUrl"]], help: L("Es. http://localhost:3001", "E.g. http://localhost:3001"), check: { kind: "url", params: v => ({ url: v.queryEngineBaseUrl }) } },
                { id: "sourceConnectorBaseUrl", type: "url", label: L("Indirizzo del Source-Connector", "Source-Connector address"), targets: [["fe", "sourceConnectorBaseUrl"]], help: L("Es. http://localhost:3000", "E.g. http://localhost:3000") },
                { id: "graphqlUrl", type: "url", label: L("Indirizzo GraphQL (facoltativo)", "GraphQL address (optional)"), targets: [["fe", "graphqlUrl"]], advanced: true,
                    help: L("Solo se un reverse proxy espone GraphQL altrove; vuoto: <indirizzo del Query-Engine>/graphql", "Only when a reverse proxy exposes GraphQL somewhere else; empty: <Query-Engine address>/graphql") },
                { group: L("Data Model Mapper", "Data Model Mapper"), check: { kind: "url", params: v => ({ url: v.dmm, path: "/api/map" }) } },
                { id: "dmm", type: "url", label: L("Indirizzo del Data Model Mapper", "Data Model Mapper address"),
                    help: L("Senza /api, es. http://localhost:5500 (dmmBaseUrl): i backend chiamano questo indirizzo + il percorso di ogni API (/api/map/transform, /api/parse...), tranne quelle con un indirizzo loro (opzioni avanzate)",
                        "Without /api, e.g. http://localhost:5500 (dmmBaseUrl): the backends call this address + the path of each API (/api/map/transform, /api/parse...), except those with an address of their own (advanced options)"),
                    keys: [...both("dmmBaseUrl"), ...Object.keys(DMM).flatMap(key => dmmFiles(key).map(file => [file, key]))],
                    read: dmmBase,
                    write: (value, s, v) => {
                        const base = String(value || "").trim().replace(/\/+$/, "")
                        const out = [{ file: "sc", path: ["dmmBaseUrl"], value: base }, { file: "qe", path: ["dmmBaseUrl"], value: base }]
                        // the addresses written in full with the old base address: removed, else they would keep calling it
                        // (those with an address of their own stay; those typed in the advanced options too)
                        if (base)
                            for (const key of Object.keys(DMM))
                                for (const file of dmmFiles(key))
                                    if (s.get(file, key) !== undefined && dmmOwn(s, key, file) === "" && !v["dmm_" + key])
                                        out.push({ file, path: [key], remove: true })
                        return out
                    } },
                ...Object.entries(DMM).map(([key, { path, label }]) => ({
                    id: "dmm_" + key, type: "url", advanced: true, keys: dmmFiles(key).map(file => [file, key]),
                    label: L(`${label.it}: indirizzo suo (${key}, facoltativo)`, `${label.en}: address of its own (${key}, optional)`),
                    help: L(`Vince sull'indirizzo del mapper; vuoto: indirizzo del mapper + ${path}`, `Wins over the mapper address; empty: mapper address + ${path}`),
                    read: s => { for (const file of dmmFiles(key)) { const own = dmmOwn(s, key, file); if (own !== undefined && own !== "") return own } return "" },
                    write: value => dmmFiles(key).map(file => value ? { file, path: [key], value } : { file, path: [key], remove: true })
                })),
                { id: "mapID", type: "text", label: L("Mappa predefinita (mapID) per le entità di Orion", "Default map (mapID) for the Orion entities"), targets: [["sc", "mapID"]], advanced: true,
                    help: L("Usata per le entità senza un mapID loro; vuota: nessuna", "Used for the entities without a mapID of their own; empty: none") },
                { id: "dmmSessionLost", ...ms(MIN, [["sc", "dmmSessionLostTimeoutMs"]]), label: L("Rinuncia se il mapper non conosce la sessione per (minuti)", "Give up when the mapper does not know the session for (minutes)"), advanced: true, help: L("Di solito 5", "Usually 5") },
                { id: "dmmNoProgress", ...ms(MIN, [["sc", "dmmNoProgressTimeoutMs"]]), label: L("Rinuncia se la sessione non avanza per (minuti)", "Give up when the session does not move for (minutes)"), advanced: true, help: L("Di solito 30", "Usually 30") },
                { group: L("Orion", "Orion"), check: { kind: "url", params: v => ({ url: v.orionBaseUrl, path: "/version" }) } },
                { id: "orionBaseUrl", type: "url", label: L("Indirizzo di Orion", "Orion address"), targets: both("orion", "orionBaseUrl"), help: L("Es. http://localhost:1026", "E.g. http://localhost:1026") },
                { id: "notificationUrl", type: "url", label: L("Indirizzo con cui Orion raggiunge il Source-Connector", "Address Orion reaches the Source-Connector at"), targets: [["sc", "orion", "notificationUrl"]], help: L("Es. http://source-connector:3000/api/orion/subscribe", "E.g. http://source-connector:3000/api/orion/subscribe") },
                { id: "orionSubscribe", type: "checkbox", label: L("Crea la sottoscrizione in Orion all'avvio", "Create the subscription in Orion at the start"), targets: [["sc", "orion", "subscribe"]], advanced: true },
                { id: "orionApiVersion", type: "select", label: L("API di Orion", "Orion API"), targets: [["sc", "orion", "apiVersion"]], advanced: true,
                    options: [{ value: undefined, label: L("NGSI-LD (predefinita)", "NGSI-LD (default)") }, { value: "v2", label: L("NGSI v2", "NGSI v2") }] },
                { id: "orionSubscribeType", type: "text", label: L("Tipo delle entità sottoscritte", "Type of the entities subscribed"), targets: [["sc", "orion", "subscribeType"]], advanced: true, help: L("Vuoto: Thing", "Empty: Thing") },
                { id: "watchedAttributes", type: "list", label: L("Attributi seguiti dalla sottoscrizione (NGSI-LD)", "Attributes watched by the subscription (NGSI-LD)"), targets: [["sc", "orion", "watchedAttributes"]], advanced: true, when: v => v.orionApiVersion != "v2",
                    help: L("Separati da virgola: Orion notifica quando uno di loro cambia, es. datasetUrl, downloadURL; vuoto: l'attributo con l'indirizzo dei dati qui sotto", "Comma separated: Orion notifies when one of them changes, e.g. datasetUrl, downloadURL; empty: the attribute with the address of the data below") },
                { id: "attrWithUrl", type: "text", label: L("Attributo con l'indirizzo dei dati", "Attribute with the address of the data"), targets: both("orion", "attrWithUrl"), advanced: true, help: L("Di solito datasetUrl", "Usually datasetUrl") },
                { id: "fiwareService", type: "text", label: L("Fiware-Service (facoltativo)", "Fiware-Service (optional)"), targets: [["sc", "orion", "fiwareService"]], advanced: true },
                { id: "fiwareServicePath", type: "text", label: L("Fiware-ServicePath (facoltativo)", "Fiware-ServicePath (optional)"), targets: [["sc", "orion", "fiwareServicePath"]], advanced: true },
                { id: "deleteDuplicateSubscriptions", type: "checkbox", label: L("Cancella le sottoscrizioni doppie", "Delete the duplicate subscriptions"), targets: [["sc", "orion", "deleteAllDuplicateSubscriptions"]], advanced: true },
                { id: "checkSubscriptionInterval", ...ms(MIN, [["sc", "orion", "checkSubscriptionInterval"]]), label: L("Controlla la sottoscrizione ogni (minuti)", "Check the subscription every (minutes)"), advanced: true, help: L("0: mai", "0: never") },
                { id: "recreateSubscriptionAtInterval", ...ms(MIN, [["sc", "orion", "recreateSubscriptionAtInterval"]]), label: L("Ricrea la sottoscrizione ogni (minuti)", "Create the subscription again every (minutes)"), advanced: true, help: L("0: mai", "0: never") },
                { id: "useNgsiBroker", type: "checkbox", label: L("Passa da un broker NGSI", "Go through an NGSI broker"), targets: [["sc", "orion", "useNgsiBroker"]], advanced: true },
                { id: "ngsiBrokerUrl", type: "url", label: L("Indirizzo del broker NGSI", "NGSI broker address"), targets: [["sc", "orion", "ngsiBrokerUrl"]], advanced: true, when: v => v.useNgsiBroker },
                { id: "datapointsNotIndexed", type: "list", label: L("Campi dei datapoint non suggeriti", "Datapoint fields not suggested"), targets: [["sc", "orion", "datapointsNotIndexed"]], advanced: true,
                    help: L("Separati da virgola, es. value: troppi valori diversi; restano cercabili. Dopo un cambio: POST /api/rebuild?mode=entries&connector=orion", "Comma separated, e.g. value: too many distinct values; they stay searchable. After a change: POST /api/rebuild?mode=entries&connector=orion") },
                { id: "skippingParams", type: "json", label: L("Distribuzioni da saltare (JSON)", "Distributions to skip (JSON)"), targets: [["sc", "orion", "skippingParams"]], advanced: true,
                    help: L("Attributo → valori: il testo esatto o \"regex:<pattern>\", es. {\"accessUrl\": [\"regex:/sdmx/2\\\\.1/dataflow/\"]}", "Attribute → values: the exact text or \"regex:<pattern>\", e.g. {\"accessUrl\": [\"regex:/sdmx/2\\\\.1/dataflow/\"]}") },
                { group: L("Idra (catalogo delle distribuzioni di Orion)", "Idra (catalogue of the Orion distributions)"), advanced: true },
                { id: "idraEnabled", type: "checkbox", label: L("Chiedi a Idra il dataset di ogni distribuzione nuova", "Ask Idra the dataset of every new distribution"), targets: [["sc", "orion", "idra", "enabled"]], advanced: true,
                    help: L("Salvata una distribuzione con dati, le altre dello stesso dataset vengono saltate", "Once a distribution with data is stored, the others of the same dataset are skipped") },
                { id: "idraBaseUrl", type: "url", label: L("Indirizzo di Idra (fino a /api/v1)", "Idra address (up to /api/v1)"), targets: [["sc", "orion", "idra", "baseUrl"]], advanced: true, when: v => v.idraEnabled },
                { id: "idraTimeout", ...ms(SEC, [["sc", "orion", "idra", "timeout"]]), label: L("Timeout (secondi)", "Timeout (seconds)"), advanced: true, when: v => v.idraEnabled },
                { id: "idraCacheTtl", ...ms(MIN, [["sc", "orion", "idra", "cacheTtl"]]), label: L("Rilegge il catalogo dopo (minuti)", "Reads the catalogue again after (minutes)"), advanced: true, when: v => v.idraEnabled },
                { id: "idraRetryAfter", ...ms(SEC, [["sc", "orion", "idra", "retryAfter"]]), label: L("Riprova un indirizzo non trovato dopo (secondi)", "Tries an address not found again after (seconds)"), advanced: true, when: v => v.idraEnabled },
                { id: "idraPageSize", type: "number", label: L("Elementi per pagina", "Items per page"), targets: [["sc", "orion", "idra", "pageSize"]], advanced: true, when: v => v.idraEnabled },
                { id: "idraLanguage", type: "text", label: L("Lingua", "Language"), targets: [["sc", "orion", "idra", "language"]], advanced: true, when: v => v.idraEnabled, help: L("Es. en", "E.g. en") },
                { id: "idraHeaders", type: "json", label: L("Header (JSON, facoltativi)", "Headers (JSON, optional)"), targets: [["sc", "orion", "idra", "headers"]], advanced: true, when: v => v.idraEnabled, help: L("Es. {\"Authorization\": \"Bearer ...\"}", "E.g. {\"Authorization\": \"Bearer ...\"}") },
                { group: L("Aggiornamento della cache del Query-Engine", "Refresh of the Query-Engine cache"), advanced: true },
                { id: "cacheRefreshUrl", type: "url", label: L("API del Query-Engine come la raggiunge il Source-Connector", "Query-Engine API as the Source-Connector reaches it"), targets: [["sc", "cacheRefresh", "queryEngineUrl"]], advanced: true,
                    help: L("Es. http://query-engine:3001/api: scritti i datapoint di un dataset di Orion, le query GraphQL in cache dei suoi survey vengono rifatte (serve la password delle operazioni distruttive). Vuoto: spento", "E.g. http://query-engine:3001/api: once the datapoints of an Orion dataset are written, the cached GraphQL queries of its surveys are made again (the password of the destructive operations is needed). Empty: off") },
                { id: "cacheRefreshTimeout", ...ms(SEC, [["sc", "cacheRefresh", "timeout"]]), label: L("Timeout (secondi)", "Timeout (seconds)"), advanced: true, when: v => !!v.cacheRefreshUrl }
            ]
        },
        {
            id: "access",
            title: L("Accesso e login", "Access and login"),
            intro: L("Chi può usare la suite. Senza login chiunque raggiunga gli indirizzi vede i dati pubblici; con il login serve un server Keycloak.",
                "Who can use the suite. Without login anyone reaching the addresses sees the public data; the login needs a Keycloak server."),
            fields: [
                { id: "authMode", type: "select", label: L("Login", "Login"), options: LOGIN_OPTIONS, keys: [["fe", "enableAuthentication"], ["fe", "authNotRequired"], ...both("authConfig", "disableAuth")],
                    read: s => s.get("fe", "enableAuthentication") === false ? "none" : s.get("fe", "authNotRequired") === true ? "optional" : "required",
                    // the same setting in each file ("Per file"): the frontend as above, the backends as disableAuth
                    parts: [
                        { file: "fe", key: "login", type: "select", options: LOGIN_OPTIONS,
                            read: s => s.get("fe", "enableAuthentication") === false ? "none" : s.get("fe", "authNotRequired") === true ? "optional" : "required",
                            write: value => [{ path: ["enableAuthentication"], value: value != "none" }, { path: ["authNotRequired"], value: value == "optional" }] },
                        ...["sc", "qe"].map(file => ({ file, key: "disableAuth", type: "select", options: BACKEND_AUTH,
                            read: (s, f) => { const v = s.get(f, "authConfig", "disableAuth"); return v !== null && typeof v == "object" ? v : v === true },
                            write: value => [{ path: ["authConfig", "disableAuth"], value }],
                            fromMain: main => main != "required" }))
                    ],
                    write: value => [
                        { file: "fe", path: ["enableAuthentication"], value: value != "none" },
                        { file: "fe", path: ["authNotRequired"], value: value == "optional" },
                        { file: "sc", path: ["authConfig", "disableAuth"], value: value != "required" },
                        { file: "qe", path: ["authConfig", "disableAuth"], value: value != "required" }
                    ] },
                { group: L("Keycloak", "Keycloak"), check: { kind: "keycloak", params: v => ({ idmHost: v.idmHost, authRealm: v.authRealm, clientId: v.clientId, username: v.username, password: v.password }) } },
                { id: "idmHost", type: "url", label: L("Indirizzo di Keycloak", "Keycloak address"), targets: both("authConfig", "idmHost"), help: L("Fino a /auth se il tuo Keycloak lo ha, es. https://login.esempio.it/auth", "Up to /auth if your Keycloak has it, e.g. https://login.example.org/auth") },
                { id: "authRealm", type: "text", label: L("Realm", "Realm"), targets: both("authConfig", "authRealm") },
                { id: "publicKey", type: "pem", label: L("Chiave pubblica del realm (verifica dei token)", "Public key of the realm (token verification)"), targets: both("authConfig", "publicKey"),
                    help: L("Con il login obbligatorio i backend verificano i token con questa chiave (RS256). \"Prendi da Keycloak\" la legge dal realm; oppure incollala da Keycloak: Realm settings → Keys → RS256 → Public key (con o senza -----BEGIN PUBLIC KEY-----).",
                        "With the login required the backends verify the tokens with this key (RS256). \"Get from Keycloak\" reads it from the realm; or paste it from Keycloak: Realm settings → Keys → RS256 → Public key (with or without -----BEGIN PUBLIC KEY-----)."),
                    fetch: { kind: "realmKey", params: v => ({ idmHost: v.idmHost, authRealm: v.authRealm }) }, when: v => v.authMode != "none" },
                { id: "feKeycloak", type: "hidden", label: L("", ""),
                    // accountURL / userURL: no longer read by the frontend, removed from the files that still have them
                    read: () => "", write: (value, s, v) => v.idmHost ? [
                        { file: "fe", path: ["keycloak", "baseURL"], value: `${realmBase(v)}/protocol/openid-connect` },
                        { file: "fe", path: ["keycloak", "accountURL"], remove: true },
                        { file: "fe", path: ["keycloak", "userURL"], remove: true }] : [] },
                { id: "userFromToken", type: "checkbox", label: L("Leggi l'utente dal token (consigliato per il frontend autonomo)", "Read the user from the token (recommended for the standalone frontend)"), targets: [["fe", "userFromToken"]] },
                { id: "userInfoBaseUrl", type: "url", label: L("Indirizzo base dell'API dell'utente (facoltativo, es. la dashboard BeOpen)", "Base address of the user API (optional, e.g. the BeOpen dashboard)"),
                    help: L("Il frontend chiede l'utente a {indirizzo}/api/user; vuoto: lo legge dal token", "The frontend asks the user to {address}/api/user; empty: read from the token"),
                    // beopenApiBaseUrl: its old name, in the configurations of the BeOpen project
                    read: s => s.get("fe", "userInfoBaseUrl") ?? s.get("fe", "beopenApiBaseUrl"),
                    write: value => [{ file: "fe", path: ["userInfoBaseUrl"], value: value || "" }],
                    when: v => !v.userFromToken,
                    keys: [["fe", "userInfoBaseUrl"], ["fe", "beopenApiBaseUrl"]] },
                { id: "keycloakIssuer", type: "url", label: L("Issuer dei token (frontend, facoltativo)", "Issuer of the tokens (frontend, optional)"), targets: [["fe", "keycloak", "issuer"]], advanced: true,
                    help: L("Solo se i token hanno un issuer diverso dall'indirizzo del realm (es. Keycloak raggiunto da un altro nome); vuoto: quello del realm", "Only when the tokens carry another issuer than the realm address (e.g. Keycloak reached by another name); empty: the realm one") },
                { id: "userInfoEndpoint", type: "url", label: L("API dell'utente per i backend (facoltativa, es. BeOpen)", "User API for the backends (optional, e.g. BeOpen)"), targets: both("authConfig", "userInfoEndpoint"), advanced: true,
                    help: L("Con il login i backend le chiedono il pilot dell'utente (il suo bucket di MinIO); vuota: il bucket predefinito", "With the login the backends ask it the pilot of the user (their MinIO bucket); empty: the default bucket") },
                { id: "introspect", type: "checkbox", label: L("Verifica i token anche con Keycloak (introspezione, a ogni richiesta)", "Verify the tokens with Keycloak too (introspection, at every request)"), targets: both("authConfig", "introspect"), advanced: true },
                { id: "clientSecret", type: "password", label: L("Client secret (per l'introspezione)", "Client secret (for the introspection)"), targets: both("authConfig", "secret"), secret: true, advanced: true, when: v => v.introspect },
                { group: L("Utente tecnico (per il Data Model Mapper)", "Service user (for the Data Model Mapper)") },
                { id: "clientId", type: "text", label: L("Client id", "Client id"), targets: both("authConfig", "clientId") },
                { id: "username", type: "text", label: L("Utente", "User"), targets: both("authConfig", "username") },
                { id: "password", type: "password", label: L("Password", "Password"), targets: both("authConfig", "password"), secret: true },
                { group: L("Amministratori", "Administrators") },
                { id: "adminRoles", type: "list", label: L("Ruoli degli amministratori", "Administrator roles"), targets: [["qe", "authConfig", "adminRoles"]], help: L("Separati da virgola; vuoto: ogni utente che ha fatto il login", "Comma separated; empty: every logged user") },
                { id: "adminToken", type: "password", label: L("Token di amministrazione (senza login)", "Administration token (without login)"), targets: [["qe", "authConfig", "adminToken"]], generate: true, secret: true, help: L("Senza login apre la gestione della cache a chi lo conosce", "Without login it opens the cache management to whoever knows it"), when: v => v.authMode != "required" }
            ]
        },
        {
            id: "sources",
            title: L("Sorgenti dei dati", "Data sources"),
            intro: L("Da dove la suite prende i dati. Attiva solo quello che ti serve: puoi tornare qui quando vuoi.",
                "Where the suite takes the data from. Turn on only what you need: you can come back here whenever you want."),
            fields: [
                ...CONNECTORS.map(c => ({ id: "connector_" + c.id, type: "checkbox", label: c.label, connector: c, keys: [["sc", "sourceConnectors", c.flag]],
                    read: s => s.get("sc", "sourceConnectors", c.flag) === true,
                    write: (value, s) => {
                        const out = [{ file: "sc", path: ["sourceConnectors", c.flag], value: !!value }]
                        // a connector of its own collection: declared in the Query-Engine too, so that it is searched
                        if (value && c.extra && !s.get("qe", "collections", c.id))
                            out.push({ file: "qe", path: ["collections", c.id], value: { mongo: s.get("sc", "collections", c.id, "mongo") || c.id, toMongo: true } })
                        return out
                    } })),
                { id: "apiUrls", type: "entries", label: L("API", "APIs"), targets: both("apiConnectorConfig", "apiUrls"), entry: API_ENTRY, when: v => v.connector_api, title: e => e.name || e.url, add: L("Aggiungi un'API", "Add an API") },
                { id: "sqlTables", type: "entries", label: L("Tabelle dei database", "Database tables"), targets: both("sqlConnectorConfig", "tables"), entry: SQL_ENTRY, when: v => v.connector_sql, title: e => e.name || e.table, add: L("Aggiungi una tabella", "Add a table") },
                { id: "mongodbSources", type: "entries", label: L("Collezioni MongoDB", "MongoDB collections"), targets: both("mongodbConnectorConfig", "sources"), entry: MONGODB_ENTRY, when: v => v.connector_mongodb, title: e => e.name || e.collection, add: L("Aggiungi una collezione", "Add a collection") },
                { id: "redisSources", type: "entries", label: L("Sorgenti Redis", "Redis sources"), targets: both("redisConnectorConfig", "sources"), entry: REDIS_ENTRY, when: v => v.connector_redis, title: e => e.name || e.match || e.stream, add: L("Aggiungi una sorgente Redis", "Add a Redis source") },
                { id: "cassandraTables", type: "entries", label: L("Tabelle Cassandra", "Cassandra tables"), targets: both("cassandraConnectorConfig", "tables"), entry: CASSANDRA_ENTRY, when: v => v.connector_cassandra, title: e => e.name || e.table, add: L("Aggiungi una tabella", "Add a table") },
                { id: "elasticsearchIndices", type: "entries", label: L("Indici Elasticsearch / OpenSearch", "Elasticsearch / OpenSearch indices"), targets: both("elasticsearchConnectorConfig", "indices"), entry: ELASTICSEARCH_ENTRY, when: v => v.connector_elasticsearch, title: e => e.name || e.index, add: L("Aggiungi un indice", "Add an index") },
                { id: "kafkaTopics", type: "entries", label: L("Topic Kafka", "Kafka topics"), targets: both("kafkaConnectorConfig", "topics"), entry: KAFKA_ENTRY, when: v => v.connector_kafka, title: e => e.name || e.topic, add: L("Aggiungi un topic", "Add a topic") },
                { id: "extensions", type: "multi", label: L("File di MinIO letti", "MinIO files read"), targets: both("queryAllowedExtensions"), options: ["csv", "json", "geojson", "parquet"], when: v => v.connector_minio },
                { group: L("Letture dei connettori: intervalli e lotti", "Connector reads: intervals and batches"), advanced: true },
                { id: "apiUpsertRecords", type: "checkbox", label: L("API: a ogni lettura sostituisci i record dell'indirizzo con la risposta", "APIs: at every read replace the records of the address with the answer"), targets: [["sc", "apiConnectorConfig", "upsertRecords"]], advanced: true, when: v => v.connector_api,
                    help: L("Senza: vengono aggiunti solo i record nuovi della risposta (una singola API può decidere da sé con upsertRecords)", "Without: only the new records of the answer are added (a single API can decide by itself with upsertRecords)") },
                ...tuningFields()
            ]
        },
        {
            id: "search",
            title: L("Ricerca e sicurezza", "Search and security"),
            intro: L("Cosa cerca la suite quando l'utente non sceglie, e le chiavi segrete condivise dai due backend. La Simple search in diretta interroga le sorgenti a ogni ricerca: più sorgenti sono attive e più dati contengono, più tempo richiede, qualunque sia la sorgente.",
                "What the suite searches when the user does not choose, and the secret keys shared by the two backends. The live Simple search asks the sources at every search: the more sources on and the more data they hold, the longer it takes, whatever the source."),
            fields: [
                { id: "defaultCollections", type: "multi", label: L("Collezioni cercate di base", "Collections searched by default"), targets: [["qe", "queryOptions", "defaultCollections"]], help: L("Gli utenti possono comunque sceglierne altre. Più documenti ci sono nelle collezioni scelte, più le ricerche richiedono tempo: lascia fuori quelle che di solito non servono", "The users can choose others anyway. The more documents in the collections chosen, the longer the searches take: leave out those usually not needed"),
                    options: v => ["api", "orion", "minio", ...CONNECTORS.filter(c => c.extra && v["connector_" + c.id]).map(c => c.id)] },
                { group: L("Simple search (ricerca di una parola ovunque)", "Simple search (a word anywhere)") },
                { id: "ssMinio", type: "checkbox", label: L("Nei file di MinIO", "In the MinIO files"), targets: [["qe", "simpleSearchOptions", "minio"]] },
                { id: "ssApi", type: "checkbox", label: L("Nelle API, in diretta", "In the APIs, live"), keys: [["qe", "simpleSearchOptions", "api"]],
                    read: s => { const a = s.get("qe", "simpleSearchOptions", "api"); return a && typeof a == "object" ? a.enabled !== false : a !== false },
                    write: (value, s, v) => [{ file: "qe", path: ["simpleSearchOptions", "api"], value: ssApiValue(s, { ...v, ssApi: !!value }) }] },
                { id: "ssOrion", type: "checkbox", label: L("In Orion, in diretta", "In Orion, live"), targets: [["qe", "simpleSearchOptions", "orion"]],
                    help: L("Le entità di Orion sono metadati: a ogni ricerca vengono scaricati i dati a cui rimandano (fino a maxOrionEntities, trasformati dal mapper se hanno una mappa); il tempo dipende da quanto sono grandi", "The Orion entities are metadata: every search downloads the data they refer to (up to maxOrionEntities, mapped by the mapper when they have a map); the time depends on how large they are") },
                { id: "ssDatabases", type: "checkbox", label: L("Nei database delle sorgenti (SQL, Redis, Elasticsearch), in diretta", "In the databases of the sources (SQL, Redis, Elasticsearch), live"), keys: ["sql", "redis", "elasticsearch"].map(k => ["qe", "simpleSearchOptions", k]),
                    read: s => ["sql", "redis", "elasticsearch"].every(k => s.get("qe", "simpleSearchOptions", k) !== false),
                    write: value => ["sql", "redis", "elasticsearch"].map(k => ({ file: "qe", path: ["simpleSearchOptions", k], value: !!value })) },
                { id: "ssCassandra", type: "checkbox", label: L("Nelle tabelle Cassandra, in diretta (pesante: ogni riga letta e confrontata)", "In the Cassandra tables, live (heavy: every row read and compared)"), targets: [["qe", "simpleSearchOptions", "cassandra"]], when: v => v.connector_cassandra },
                { id: "ssMongodb", type: "checkbox", label: L("Negli altri server MongoDB, in diretta (i documenti letti e confrontati)", "In the other MongoDB servers, live (the documents read and compared)"), targets: [["qe", "simpleSearchOptions", "mongodb"]], when: v => v.connector_mongodb },
                { id: "ssKafka", type: "checkbox", label: L("Nei topic Kafka, in diretta (gli ultimi messaggi di ogni partizione)", "In the Kafka topics, live (the latest messages of each partition)"), targets: [["qe", "simpleSearchOptions", "kafka"]], when: v => v.connector_kafka },
                { id: "ssMappedApis", type: "select", label: L("API con una mappa (mapID)", "APIs with a map (mapID)"), advanced: true, when: v => v.ssApi, keys: [["qe", "simpleSearchOptions", "api", "mappedApis"]],
                    options: [{ value: "live", label: L("Cercate nella risposta così com'è (predefinito)", "Searched in the answer as it is (default)") }, { value: "mapped", label: L("Cercate nei dati trasformati dal mapper", "Searched in the data mapped by the mapper") }],
                    read: s => { const a = s.get("qe", "simpleSearchOptions", "api"); return a && typeof a == "object" && a.mappedApis == "mapped" ? "mapped" : "live" },
                    write: (value, s, v) => [{ file: "qe", path: ["simpleSearchOptions", "api"], value: ssApiValue(s, { ...v, ssMappedApis: value }) }] },
                { group: L("Simple search: limiti", "Simple search: limits"), advanced: true },
                { id: "ssMaxResults", type: "number", label: L("Risultati al massimo dalle sorgenti in diretta", "At most results from the live sources"), targets: [["qe", "simpleSearchOptions", "maxResults"]], advanced: true },
                { id: "ssTimeout", ...ms(SEC, [["qe", "simpleSearchOptions", "timeout"]]), label: L("Timeout di ogni richiesta (secondi)", "Timeout of every request (seconds)"), advanced: true },
                { id: "ssMaxPages", type: "number", label: L("Pagine lette da un'API paginata", "Pages read from a paginated API"), targets: [["qe", "simpleSearchOptions", "maxPages"]], advanced: true },
                { id: "ssMaxOrionEntities", type: "number", label: L("Entità di Orion scaricate per ricerca", "Orion entities downloaded per search"), targets: [["qe", "simpleSearchOptions", "maxOrionEntities"]], advanced: true },
                { id: "ssMinioConcurrency", type: "number", label: L("File di MinIO letti insieme (1-64)", "MinIO files read at the same time (1-64)"), targets: [["qe", "simpleSearchOptions", "minioConcurrency"]], advanced: true },
                { id: "ssMaxRedisKeys", type: "number", label: L("Chiavi lette per pattern Redis", "Keys read per Redis pattern"), targets: [["qe", "simpleSearchOptions", "maxRedisKeys"]], advanced: true, when: v => v.connector_redis },
                { id: "ssMaxStreamEntries", type: "number", label: L("Ultime voci lette per stream Redis", "Latest entries read per Redis stream"), targets: [["qe", "simpleSearchOptions", "maxStreamEntries"]], advanced: true, when: v => v.connector_redis },
                { id: "ssMaxCassandraRows", type: "number", label: L("Righe lette per tabella Cassandra", "Rows read per Cassandra table"), targets: [["qe", "simpleSearchOptions", "maxCassandraRows"]], advanced: true, when: v => v.connector_cassandra },
                { id: "ssMaxMongoDocs", type: "number", label: L("Documenti letti per sorgente MongoDB", "Documents read per MongoDB source"), targets: [["qe", "simpleSearchOptions", "maxMongoDocs"]], advanced: true, when: v => v.connector_mongodb },
                { id: "ssMaxTableRows", type: "number", label: L("Righe lette per Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki", "Rows read per Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki"), targets: [["qe", "simpleSearchOptions", "maxTableRows"]], advanced: true, when: v => v.connector_sql },
                { id: "ssMaxKafkaMessages", type: "number", label: L("Ultimi messaggi letti per partizione Kafka", "Latest messages read per Kafka partition"), targets: [["qe", "simpleSearchOptions", "maxKafkaMessages"]], advanced: true, when: v => v.connector_kafka },
                { group: L("Modalità di interrogazione attive", "Query modes on"), advanced: true },
                { id: "qmSimpleSearch", type: "checkbox", default: true, label: L("Simple search", "Simple search"), targets: both("queryOptions", "simpleSearch"), advanced: true },
                { id: "qmAdvancedSearch", type: "checkbox", default: true, label: L("Advanced search", "Advanced search"), targets: both("queryOptions", "advancedSearch"), advanced: true,
                    help: L("Spenta nel Source-Connector: nessun dato viene più scritto in MongoDB", "Off in the Source-Connector: no data is written to MongoDB any more") },
                { id: "qmSQLQuery", type: "checkbox", default: true, label: L("Query SQL", "SQL queries"), targets: both("queryOptions", "SQLQuery"), advanced: true,
                    help: L("Spenta nel Source-Connector: nessun dato viene più scritto in PostgreSQL; nel Query-Engine: nessuna connessione a PostgreSQL", "Off in the Source-Connector: no data is written to PostgreSQL any more; in the Query-Engine: no connection to PostgreSQL") },
                { id: "qmGraphQLQuery", type: "checkbox", default: true, label: L("Query GraphQL", "GraphQL queries"), targets: both("queryOptions", "graphQLQuery"), advanced: true },
                { group: L("Limiti del Query-Engine", "Query-Engine limits"), advanced: true },
                { id: "advancedSearchMaxResults", type: "number", label: L("Advanced search: risultati per pagina al massimo", "Advanced search: at most results per page"), targets: [["qe", "queryOptions", "advancedSearchMaxResults"]], advanced: true },
                { id: "suggestionsMaxResults", type: "number", label: L("Suggerimenti: elementi per pagina al massimo", "Suggestions: at most items per page"), targets: [["qe", "queryOptions", "suggestionsMaxResults"]], advanced: true },
                { id: "graphQLDefaultLimit", type: "number", label: L("GraphQL: documenti senza limit nella query", "GraphQL: documents without a limit in the query"), targets: [["qe", "queryOptions", "graphQLDefaultLimit"]], advanced: true },
                { id: "graphQLMaxLimit", type: "number", label: L("GraphQL: limit più alto accettato", "GraphQL: highest limit accepted"), targets: [["qe", "queryOptions", "graphQLMaxLimit"]], advanced: true },
                { id: "mongoMaxTimeMS", ...ms(MIN, [["qe", "queryOptions", "mongoMaxTimeMS"]]), label: L("MongoDB ferma una query dopo (minuti)", "MongoDB stops a query after (minutes)"), advanced: true, help: L("La richiesta riceve 504; 0: nessun limite. Di solito 15", "The request gets 504; 0: no limit. Usually 15") },
                { id: "advancedSearchPipeline", type: "select", label: L("Advanced search: pipeline di aggregazione", "Advanced search: aggregation pipelines"), targets: [["qe", "queryOptions", "advancedSearchPipeline"]], advanced: true,
                    options: [{ value: "logged", label: L("Solo con il login attivo (predefinito)", "Only with the login on (default)") }, { value: true, label: L("Sempre, anche senza login", "Always, without login too") }, { value: false, label: L("Mai", "Never") }] },
                { id: "allowDiskUse", type: "checkbox", label: L("Ordinamenti e aggregazioni grandi possono usare il disco (pesante per il server)", "Large sorts and aggregations can use the disk (heavy for the server)"), targets: [["qe", "queryOptions", "allowDiskUse"]], advanced: true },
                { id: "onTopLevelFields", type: "list", label: L("Campi copiati in onTopLevel (?extract)", "Fields copied into onTopLevel (?extract)"), targets: [["qe", "queryOptions", "onTopLevelFields"]], advanced: true,
                    help: L("Separati da virgola; vuoto: source, sourceId, fromUrl, name, datePolled", "Comma separated; empty: source, sourceId, fromUrl, name, datePolled") },
                { group: L("Cache delle query GraphQL", "Cache of the GraphQL queries"), advanced: true },
                { id: "cacheCollection", type: "text", label: L("Collezione MongoDB", "MongoDB collection"), targets: [["qe", "cache", "collection"]], advanced: true, help: L("Di solito querycache", "Usually querycache") },
                { id: "cacheKeepVersions", type: "number", label: L("Versioni tenute per query", "Versions kept per query"), targets: [["qe", "cache", "keepVersions"]], advanced: true },
                { id: "cacheMaxDatapoints", type: "number", label: L("Datapoint in cache al massimo", "At most datapoints in the cache"), targets: [["qe", "cache", "maxDatapoints"]], advanced: true, help: L("Oltre, i risultati non vengono messi in cache; 0: nessun limite", "Beyond it the results are not cached; 0: no limit") },
                { group: L("Chiavi segrete (uguali nei due backend)", "Secret keys (the same in the two backends)") },
                { id: "managementSecret", type: "password", label: L("Password delle operazioni distruttive", "Password of the destructive operations"), targets: both("managementSecret"), generate: true, secret: true, help: L("Chiesta per cancellare i backup della cache e per ripartire da zero con le API; vuota: operazioni disattivate", "Asked to delete the cache backups and to restart the APIs from scratch; empty: those operations are off") },
                { id: "hideFieldsSecret", type: "password", label: L("Chiave degli pseudonimi (campi nascosti)", "Pseudonym key (hidden fields)"), targets: both("hideFieldsSecret"), generate: true, secret: true, help: L("Serve se nascondi dati personali delle API; non cambiarla dopo, cambierebbero gli pseudonimi", "Needed if you hide personal data of the APIs; do not change it later, the pseudonyms would change") }
            ]
        },
        {
            id: "frontend",
            title: L("Frontend", "Frontend"),
            intro: L("Come il frontend si presenta agli utenti: aspetto, nomi delle collezioni, ricerche pronte e avvisi. Tutto in config.json, letto a ogni apertura della pagina: non serve ricostruire né riavviare.",
                "How the frontend looks to the users: look, names of the collections, ready searches and notices. All in config.json, read whenever the page is opened: no rebuild nor restart needed."),
            fields: [
                { group: L("Aspetto", "Look") },
                { id: "defaultTheme", type: "select", label: L("Tema", "Theme"), targets: [["fe", "defaultTheme"]], options: [{ value: "system", label: L("Come il sistema", "As the system") }, { value: "light", label: L("Chiaro", "Light") }, { value: "dark", label: L("Scuro", "Dark") }] },
                { id: "fontScale", type: "number", label: L("Dimensione del testo (1 = normale)", "Text size (1 = normal)"), targets: [["fe", "fontScale"]] },
                { id: "welcomePage", type: "checkbox", label: L("Pagina di benvenuto con la configurazione guidata (una volta per browser)", "Welcome page with the guided setup (once per browser)"), targets: [["fe", "setup", "enabled"]], help: L("Utile alla prima installazione; toglila quando la suite è pronta per gli utenti", "Useful at the first installation; turn it off when the suite is ready for the users") },
                { id: "setupUrl", type: "url", label: L("Indirizzo della configurazione guidata", "Address of the guided setup"), targets: [["fe", "setup", "url"]], advanced: true, when: v => v.welcomePage, help: L("Di solito http://127.0.0.1:4999/", "Usually http://127.0.0.1:4999/") },
                { group: L("Nomi delle collezioni", "Names of the collections") },
                ...allCollections().map(id => ({ id: "label_" + id, type: "text", label: L(`Collezione ${id}`, `Collection ${id}`), targets: [["fe", "collectionLabels", id]], when: collectionOn(id),
                    help: L(`Vuoto: ${DEFAULT_LABELS[id]}`, `Empty: ${DEFAULT_LABELS[id]}`) })),
                { group: L("Ricerche pronte (Advanced search)", "Ready searches (Advanced search)") },
                { id: "presetSearchesLayout", type: "select", label: L("Come mostrarle", "How to show them"), targets: [["fe", "presetSearchesLayout"]],
                    help: L("Un utente con il login può sceglierne un altro per sé", "A logged user can choose another one for themselves"),
                    options: [
                        { value: "buttons", label: L("Una riga di pulsanti, senza gruppi (predefinito)", "One row of buttons, without groups (default)") },
                        { value: "cards", label: L("Una scheda per gruppo", "A card per group") },
                        { value: "groups", label: L("Pulsanti dei gruppi, i loro pulsanti sotto", "Group buttons, their buttons below") },
                        { value: "expand", label: L("Pulsanti dei gruppi, che si aprono sul posto", "Group buttons, opening in place") }] },
                { id: "presetSearches", type: "entries", label: L("Pulsanti", "Buttons"), targets: [["fe", "presetSearches"]], entry: PRESET_ENTRY, add: L("Aggiungi una ricerca", "Add a search"),
                    newEntry: () => ({ label: "", filters: [{ key: "", value: "" }] }),
                    title: e => isGroup(e) ? (e.group ? `▤ ${e.group} (${e.searches.length})` : "") : e.label ? (e.group ? `${e.label} — ${e.group}` : e.label) : "" },
                { group: L("Pagine dei risultati", "Result pages") },
                { id: "advancedSearchPageSize", type: "number", label: L("Advanced search: risultati per pagina", "Advanced search: results per page"), targets: [["fe", "advancedSearchPageSize"]], help: L("Mai oltre il limite del Query-Engine", "Never beyond the limit of the Query-Engine") },
                { id: "suggestionsPageSize", type: "number", label: L("Suggerimenti: elementi per pagina", "Suggestions: items per page"), targets: [["fe", "suggestionsPageSize"]] },
                { group: L("Avvisi per i visitatori", "Notices for the visitors") },
                ...[["global", L("In ogni pagina, sotto l'intestazione", "On every page, under the header")], ["simpleSearch", L("Simple search", "Simple search")], ["advancedSearch", L("Advanced search", "Advanced search")], ["sqlQuery", L("Query SQL", "SQL queries")], ["graphqlQuery", L("Query GraphQL", "GraphQL queries")]]
                    .map(([key, where], i) => ({ id: "notices_" + key, type: "json", label: L(`Avvisi: ${where.it} (JSON)`, `Notices: ${where.en} (JSON)`), targets: [["fe", "notices", key]],
                        help: i ? L("Una lista, come sopra; vuota: nessuno", "A list, as above; empty: none")
                            : L("Una lista di testi o di {\"text\", \"level\": \"info\" | \"warning\", \"from\", \"to\", \"link\"}, es. [{\"level\": \"warning\", \"text\": {\"it\": \"Manutenzione sabato 9-12\", \"en\": \"Maintenance on Saturday 9-12\"}, \"to\": \"2026-11-22\"}]",
                                "A list of texts or of {\"text\", \"level\": \"info\" | \"warning\", \"from\", \"to\", \"link\"}, e.g. [{\"level\": \"warning\", \"text\": {\"it\": \"Manutenzione sabato 9-12\", \"en\": \"Maintenance on Saturday 9-12\"}, \"to\": \"2026-11-22\"}]") })),
                { group: L("Status log", "Status log"), advanced: true },
                { id: "statusLogSinceErrors", type: "text", label: L("Errori raccolti dal (AAAA-MM-GG)", "Errors collected since (YYYY-MM-DD)"), targets: [["fe", "statusLogSince", "errors"]], advanced: true, help: L("Mostrato nella pagina Status log", "Shown on the Status log page") },
                { id: "statusLogSinceSuccesses", type: "text", label: L("Successi raccolti dal (AAAA-MM-GG)", "Successes collected since (YYYY-MM-DD)"), targets: [["fe", "statusLogSince", "successes"]], advanced: true }
            ]
        },
        {
            id: "operations",
            title: L("Funzionamento", "Operations"),
            intro: L("Come lavorano i backend: le richieste registrate, la sincronizzazione dei file, i backup. I valori predefiniti vanno bene nella maggior parte dei casi.",
                "How the backends work: the requests logged, the synchronization of the files, the backups. The defaults fit most cases."),
            fields: [
                { group: L("Status log (le richieste del Source-Connector, salvate in MongoDB)", "Status log (the requests of the Source-Connector, saved in MongoDB)") },
                { id: "statusLogEnabled", type: "checkbox", default: true, label: L("Salva le richieste HTTP (credenziali comprese, così come sono)", "Save the HTTP requests (credentials included, as they are)"), targets: [["sc", "statusLog", "enabled"]] },
                { id: "statusLogSuccesses", type: "checkbox", default: true, label: L("Anche quelle andate a buon fine", "The successful ones too"), targets: [["sc", "statusLog", "successes"]], when: v => v.statusLogEnabled },
                { id: "statusLogRetention", type: "number", label: L("Giorni per cui tenere quelle andate a buon fine", "Days to keep the successful ones"), targets: [["sc", "statusLog", "successRetentionDays"]], when: v => v.statusLogEnabled && v.statusLogSuccesses, help: L("0: per sempre; gli errori restano sempre. Di solito 30", "0: forever; the errors are always kept. Usually 30") },
                { id: "statusLogMaxDataSize", type: "number", label: L("Caratteri salvati di corpo e risposta", "Characters saved of body and answer"), targets: [["sc", "statusLog", "maxDataSize"]], advanced: true, when: v => v.statusLogEnabled },
                { id: "statusLogIgnoredUrls", type: "list", label: L("Indirizzi esclusi dallo Status log (esatti)", "Addresses left out of the Status log (exact)"), targets: [["qe", "statusLog", "ignoredUrls"]], help: L("Separati da virgola; non ripristinabili dal frontend", "Comma separated; they cannot be restored from the frontend") },
                { id: "statusLogIgnoredPrefixes", type: "list", label: L("Indirizzi esclusi dallo Status log (inizio)", "Addresses left out of the Status log (beginning)"), targets: [["qe", "statusLog", "ignoredPrefixes"]], help: L("Almeno schema e host, es. https://dati.esempio.it/ per tutto il dominio", "At least scheme and host, e.g. https://data.example.org/ for the whole domain") },
                { group: L("Sincronizzazione dei file di MinIO", "Synchronization of the MinIO files") },
                { id: "syncInterval", ...ms(MIN, [["sc", "syncInterval"]]), label: L("Risincronizza tutti i file ogni (minuti)", "Synchronize all the files again every (minutes)"), help: L("0: mai (restano le notifiche dei bucket). Di solito 1440, un giorno", "0: never (the bucket notifications stay). Usually 1440, one day") },
                { id: "doNotSyncAtStart", type: "checkbox", label: L("Non sincronizzare all'avvio", "Do not synchronize at the start"), targets: [["sc", "doNotSyncAtStart"]] },
                { id: "delays", type: "number", label: L("Pausa tra un file e l'altro (ms)", "Pause between files (ms)"), targets: both("delays"), advanced: true },
                { id: "parseCompatibilityMode", type: "select", label: L("File JSON che non si leggono così come sono", "JSON files that cannot be read as they are"), targets: both("parseCompatibilityMode"), advanced: true,
                    help: L("Un secondo tentativo, solo per i JSON non validi; se fallisce anche quello, il testo intero viene salvato come [{\"data\": \"...\"}]", "A second try, only for the invalid JSON files; if that fails too, the whole text is stored as [{\"data\": \"...\"}]"),
                    options: [{ value: 0, label: L("Salta ciò che c'è prima della prima { (0, predefinito)", "Skip what comes before the first { (0, default)") }, { value: 1, label: L("Salta solo il primo carattere, es. un BOM (1)", "Skip only the first character, e.g. a BOM (1)") }] },
                { group: L("Dati di Orion", "Orion data"), advanced: true },
                { id: "upsertRecords", type: "checkbox", label: L("Aggiorna i datapoint invece di svuotare e riempire di nuovo il survey", "Update the datapoints instead of emptying and filling the survey again"), targets: [["sc", "upsertRecords"]], advanced: true },
                { group: L("Backup dei dati delle API", "Backups of the API data"), advanced: true },
                { id: "apiBackupDb", type: "text", label: L("Database MongoDB dei backup", "MongoDB database of the backups"), targets: [["sc", "apiBackup", "mongoDb"]], advanced: true, help: L("Vuoto: <database principale>_backups", "Empty: <main database>_backups") },
                { id: "apiBackupMax", type: "number", label: L("Backup tenuti al massimo", "At most backups kept"), targets: [["sc", "apiBackup", "maxBackups"]], advanced: true, help: L("I più vecchi vengono cancellati; 0: nessun limite", "The oldest are deleted; 0: no limit") },
                { group: L("Collezioni MongoDB e tabelle PostgreSQL dei connettori", "MongoDB collections and PostgreSQL tables of the connectors"), advanced: true },
                ...allCollections().flatMap(id => [
                    { id: `coll_${id}_mongo`, type: "text", label: L(`${id}: collezione MongoDB`, `${id}: MongoDB collection`), targets: both("collections", id, "mongo"), advanced: true, when: collectionOn(id),
                        help: id == "api" ? L("Cambiale solo con una migrazione (scripts/migrateCollections.js): i dati già salvati restano dove sono. Ogni nome diverso dagli altri", "Change them only with a migration (scripts/migrateCollections.js): the data already stored stay where they are. Every name different from the others") : undefined },
                    { id: `coll_${id}_toMongo`, type: "checkbox", default: true, label: L(`${id}: scrivi in MongoDB`, `${id}: write to MongoDB`), targets: both("collections", id, "toMongo"), advanced: true, when: collectionOn(id) },
                    ...(id == "minio" ? [] : [{ id: `coll_${id}_postgres`, type: "text", label: L(`${id}: tabella PostgreSQL`, `${id}: PostgreSQL table`), targets: both("collections", id, "postgres"), advanced: true, when: collectionOn(id) }]),
                    { id: `coll_${id}_toPostgres`, type: "checkbox", label: L(`${id}: scrivi in PostgreSQL`, `${id}: write to PostgreSQL`), targets: both("collections", id, "toPostgres"), advanced: true, when: collectionOn(id),
                        help: id == "minio" ? L("Una tabella per bucket", "One table per bucket") : undefined }
                ])
            ]
        },
        {
            id: "summary",
            title: L("Riepilogo e salvataggio", "Summary and save"),
            intro: L("Ecco cosa verrà cambiato. Le password non vengono mostrate. Controlla e premi Salva: ogni file viene verificato prima di essere scritto.",
                "Here is what will change. The passwords are not shown. Check it and press Save: every file is verified before it is written."),
            fields: []
        }
    ]

    window.SETUP_MODEL = { STEPS, CONNECTORS }
})()
