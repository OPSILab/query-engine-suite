// What the wizard asks, step by step, and where each answer goes: the files sc (Source-Connector config.js), qe
// (Query-Engine config.js) and fe (frontend config.json), and the path in them. With a shared config.js (layout
// "shared": one file for both backends) sc and qe are the same file: the same path is written once.
//
// A field: { id, label: { it, en }, help?: { it, en }, type: text | password | number | url | checkbox | select | list |
// json, options?, targets: [[file, ...path]] (the value read from the first one that has it, written to all of them),
// read?(state) / write?(value, state) -> [{ file, path, value }] for the fields that are not one value in one place,
// check?: { kind, params(values) } (the Test button), when?(values): shown only then, secret?: masked in the summary }
//
// A list of entries (the APIs, the tables of the SQL connector...): { id, type: "entries", targets, entry: [fields of an
// entry, their paths inside it], title(entry) }: an entry keeps what the form does not show (functions too).

(function () {
    const L = (it, en) => ({ it, en })
    const both = (...path) => [["sc", ...path], ["qe", ...path]]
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
        { id: "sql", flag: "sqlConnector", label: L("Database relazionali (PostgreSQL, MySQL, SQL Server, Oracle, ClickHouse...)", "Relational databases (PostgreSQL, MySQL, SQL Server, Oracle, ClickHouse...)"), extra: true },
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

    const connection = (extra = []) => [
        { id: "host", path: ["connection", "host"], type: "text", required: true, label: L("Host", "Host") },
        { id: "port", path: ["connection", "port"], type: "number", label: L("Porta (vuota: quella predefinita)", "Port (empty: the default one)") },
        ...extra,
        { id: "user", path: ["connection", "user"], type: "text", label: L("Utente (solo lettura!)", "User (read only!)") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") }
    ]

    const SQL_ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "client", path: ["client"], type: "select", required: true, label: L("Database", "Database"), options: ["postgres", "redshift", "mysql", "mariadb", "mssql", "oracle", "clickhouse", "snowflake", "bigquery"].map(v => ({ value: v, label: L(v, v) })) },
        // Snowflake and BigQuery: their driver is not installed with the suite (POST /api/drivers installs it here)
        { id: "driver", type: "driver", when: e => ["snowflake", "bigquery"].includes(e.client) },
        ...connection([{ id: "database", path: ["connection", "database"], type: "text", required: true, label: L("Database (Oracle: service name; BigQuery: dataset)", "Database (Oracle: service name; BigQuery: dataset)") }]),
        { id: "table", path: ["table"], type: "text", label: L("Tabella (schema.tabella)", "Table (schema.table)"), help: L("Oppure una query qui sotto", "Or a query below") },
        { id: "query", path: ["query"], type: "text", label: L("Query (una SELECT, in alternativa alla tabella)", "Query (one SELECT, instead of the table)") },
        { id: "idColumn", path: ["idColumn"], type: "text", label: L("Colonna identificativa (facoltativa)", "Id column (optional)") },
        { id: "incrementalColumn", path: ["incrementalColumn"], type: "text", label: L("Colonna incrementale (facoltativa)", "Incremental column (optional)"), help: L("Una data di modifica o un numero crescente: legge solo le righe nuove", "A change date or a growing number: reads only the new rows") },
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

    // ---- the fields of the backends

    const dmmPaths = { mapEndpoint: "/api/map/transform", parseEndpoint: "/api/parse", getMapEndpoint: "/api/map", sessionEndpoint: "/api/output?" }
    const dmmScOnly = { reportEndpoint: "/api/reportSync", feedbackEndpoint: "/api/feedback" }
    const realmBase = v => `${String(v.idmHost || "").replace(/\/+$/, "")}/realms/${v.authRealm || "master"}`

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
                { id: "minioSecretKey", type: "password", label: L("Secret key", "Secret key"), targets: both("minioConfig", "secretKey"), secret: true }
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
                    write: (value, s) => [{ file: "sc", path: [s.layout == "shared" ? "sourceConnectorPort" : "port"], value: Number(value) }] },
                { id: "qePort", type: "number", label: L("Porta del Query-Engine", "Query-Engine port"), help: L("Di solito 3001", "Usually 3001"),
                    read: s => s.layout == "shared" ? s.get("qe", "queryEnginePort") ?? s.get("qe", "port") : s.get("qe", "port"),
                    write: (value, s) => [{ file: "qe", path: [s.layout == "shared" ? "queryEnginePort" : "port"], value: Number(value) }] },
                { group: L("Come il browser raggiunge la suite", "How the browser reaches the suite") },
                { id: "dashboardBaseURL", type: "url", label: L("Indirizzo del frontend", "Frontend address"), targets: [["fe", "dashboardBaseURL"]], help: L("Quello che gli utenti aprono, es. http://localhost:4300", "The one the users open, e.g. http://localhost:4300") },
                { id: "queryEngineBaseUrl", type: "url", label: L("Indirizzo del Query-Engine", "Query-Engine address"), targets: [["fe", "queryEngineBaseUrl"]], help: L("Es. http://localhost:3001", "E.g. http://localhost:3001"), check: { kind: "url", params: v => ({ url: v.queryEngineBaseUrl }) } },
                { id: "sourceConnectorBaseUrl", type: "url", label: L("Indirizzo del Source-Connector", "Source-Connector address"), targets: [["fe", "sourceConnectorBaseUrl"]], help: L("Es. http://localhost:3000", "E.g. http://localhost:3000") },
                { group: L("Data Model Mapper", "Data Model Mapper"), check: { kind: "url", params: v => ({ url: v.dmm, path: "/api/map" }) } },
                { id: "dmm", type: "url", label: L("Indirizzo del Data Model Mapper", "Data Model Mapper address"), help: L("Senza /api, es. http://localhost:5500 — gli indirizzi delle sue API vengono calcolati da qui", "Without /api, e.g. http://localhost:5500 — the addresses of its APIs are computed from it"),
                    read: s => String(s.get("sc", "mapEndpoint") || s.get("qe", "mapEndpoint") || "").replace(/\/api\/map\/transform$/, ""),
                    write: (value, s) => {
                        const base = String(value || "").replace(/\/+$/, "")
                        const out = []
                        for (const [key, suffix] of Object.entries(dmmPaths))
                            out.push({ file: "sc", path: [key], value: base + suffix }, { file: "qe", path: [key], value: base + suffix })
                        for (const [key, suffix] of Object.entries(dmmScOnly))
                            out.push({ file: "sc", path: [key], value: base + suffix })
                        return out
                    } },
                { group: L("Orion", "Orion"), check: { kind: "url", params: v => ({ url: v.orionBaseUrl, path: "/version" }) } },
                { id: "orionBaseUrl", type: "url", label: L("Indirizzo di Orion", "Orion address"), targets: both("orion", "orionBaseUrl"), help: L("Es. http://localhost:1026", "E.g. http://localhost:1026") },
                { id: "notificationUrl", type: "url", label: L("Indirizzo con cui Orion raggiunge il Source-Connector", "Address Orion reaches the Source-Connector at"), targets: [["sc", "orion", "notificationUrl"]], help: L("Es. http://source-connector:3000/api/orion/subscribe", "E.g. http://source-connector:3000/api/orion/subscribe") }
            ]
        },
        {
            id: "access",
            title: L("Accesso e login", "Access and login"),
            intro: L("Chi può usare la suite. Senza login chiunque raggiunga gli indirizzi vede i dati pubblici; con il login serve un server Keycloak.",
                "Who can use the suite. Without login anyone reaching the addresses sees the public data; the login needs a Keycloak server."),
            fields: [
                { id: "authMode", type: "select", label: L("Login", "Login"), options: LOGIN_OPTIONS,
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
                    read: () => "", write: (value, s, v) => v.idmHost ? [
                        { file: "fe", path: ["keycloak", "baseURL"], value: `${realmBase(v)}/protocol/openid-connect` },
                        { file: "fe", path: ["keycloak", "accountURL"], value: `${realmBase(v)}/account` },
                        { file: "fe", path: ["keycloak", "userURL"], value: `${realmBase(v)}/protocol/openid-connect/userinfo` }] : [] },
                { id: "userFromToken", type: "checkbox", label: L("Leggi l'utente dal token (consigliato per il frontend autonomo)", "Read the user from the token (recommended for the standalone frontend)"), targets: [["fe", "userFromToken"]] },
                { id: "userInfoBaseUrl", type: "url", label: L("Indirizzo base dell'API dell'utente (facoltativo, es. la dashboard BeOpen)", "Base address of the user API (optional, e.g. the BeOpen dashboard)"),
                    help: L("Il frontend chiede l'utente a {indirizzo}/api/user; vuoto: lo legge dal token", "The frontend asks the user to {address}/api/user; empty: read from the token"),
                    // beopenApiBaseUrl: its old name, in the configurations of the BeOpen project
                    read: s => s.get("fe", "userInfoBaseUrl") ?? s.get("fe", "beopenApiBaseUrl"),
                    write: value => [{ file: "fe", path: ["userInfoBaseUrl"], value: value || "" }],
                    when: v => !v.userFromToken },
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
                ...CONNECTORS.map(c => ({ id: "connector_" + c.id, type: "checkbox", label: c.label, connector: c,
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
                { id: "extensions", type: "multi", label: L("File di MinIO letti", "MinIO files read"), targets: both("queryAllowedExtensions"), options: ["csv", "json", "geojson", "parquet"], when: v => v.connector_minio }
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
                { id: "ssApi", type: "checkbox", label: L("Nelle API, in diretta", "In the APIs, live"),
                    read: s => { const a = s.get("qe", "simpleSearchOptions", "api"); return a && typeof a == "object" ? a.enabled !== false : a !== false },
                    write: (value, s) => { const a = s.get("qe", "simpleSearchOptions", "api"); return [{ file: "qe", path: ["simpleSearchOptions", "api"], value: a && typeof a == "object" ? { ...a, enabled: !!value } : !!value }] } },
                { id: "ssOrion", type: "checkbox", label: L("In Orion, in diretta", "In Orion, live"), targets: [["qe", "simpleSearchOptions", "orion"]],
                    help: L("Le entità di Orion sono metadati: a ogni ricerca vengono scaricati i dati a cui rimandano (fino a maxOrionEntities, trasformati dal mapper se hanno una mappa); il tempo dipende da quanto sono grandi", "The Orion entities are metadata: every search downloads the data they refer to (up to maxOrionEntities, mapped by the mapper when they have a map); the time depends on how large they are") },
                { id: "ssDatabases", type: "checkbox", label: L("Nei database delle sorgenti (SQL, Redis, Elasticsearch), in diretta", "In the databases of the sources (SQL, Redis, Elasticsearch), live"),
                    read: s => ["sql", "redis", "elasticsearch"].every(k => s.get("qe", "simpleSearchOptions", k) !== false),
                    write: value => ["sql", "redis", "elasticsearch"].map(k => ({ file: "qe", path: ["simpleSearchOptions", k], value: !!value })) },
                { group: L("Chiavi segrete (uguali nei due backend)", "Secret keys (the same in the two backends)") },
                { id: "managementSecret", type: "password", label: L("Password delle operazioni distruttive", "Password of the destructive operations"), targets: both("managementSecret"), generate: true, secret: true, help: L("Chiesta per cancellare i backup della cache e per ripartire da zero con le API; vuota: operazioni disattivate", "Asked to delete the cache backups and to restart the APIs from scratch; empty: those operations are off") },
                { id: "hideFieldsSecret", type: "password", label: L("Chiave degli pseudonimi (campi nascosti)", "Pseudonym key (hidden fields)"), targets: both("hideFieldsSecret"), generate: true, secret: true, help: L("Serve se nascondi dati personali delle API; non cambiarla dopo, cambierebbero gli pseudonimi", "Needed if you hide personal data of the APIs; do not change it later, the pseudonyms would change") },
                { group: L("Aspetto del frontend", "Frontend look") },
                { id: "defaultTheme", type: "select", label: L("Tema", "Theme"), targets: [["fe", "defaultTheme"]], options: [{ value: "system", label: L("Come il sistema", "As the system") }, { value: "light", label: L("Chiaro", "Light") }, { value: "dark", label: L("Scuro", "Dark") }] },
                { id: "fontScale", type: "number", label: L("Dimensione del testo (1 = normale)", "Text size (1 = normal)"), targets: [["fe", "fontScale"]] },
                { id: "welcomePage", type: "checkbox", label: L("Pagina di benvenuto con la configurazione guidata (una volta per browser)", "Welcome page with the guided setup (once per browser)"), targets: [["fe", "setup", "enabled"]], help: L("Utile alla prima installazione; toglila quando la suite è pronta per gli utenti", "Useful at the first installation; turn it off when the suite is ready for the users") }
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
