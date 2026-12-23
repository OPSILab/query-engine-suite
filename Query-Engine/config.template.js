module.exports = {
  minioConfig: {
    endPoint: 'play.min.io',
    port: 9000,
    useSSL: true,
    accessKey: 'Q3AM3UQ867SPQQA43P2F',
    secretKey: 'zuf+tfteSlswRu7BJ86wekitnifILbZam1KYY3TG',
    defaultInputFolderName: "data model mapper",
    defaultBucket: "default",
    subscribe: {
      all: true,
      buckets: []
    },
    ownerInfoEndpoint: "" // who uploaded each file (e.g. https://dashboard.example.org/api/owner); empty: none
  },
  postgreConfig: {
    user: '',
    host: 'localhost',
    database: '',
    password: '',
    port: 5432
  },
  postgreReaderConfig: {
    user: '',
    host: 'localhost',
    database: '',
    password: '',
    port: 5432, // Porta di default per PostgreSQL
  },
  // The Data Model Mapper (utils/dmmEndpoints.js): its APIs are dmmBaseUrl + /api/map/transform (mapEndpoint),
  // /api/parse (parseEndpoint), /api/map (getMapEndpoint) and /api/output? (sessionEndpoint). One of those keys written
  // here wins over dmmBaseUrl, e.g. behind a proxy with other paths: mapEndpoint: "https://proxy.example.org/dmm/transform",
  dmmBaseUrl: "http://localhost:5500",
  mapID: "",
  orion: {
    subscribe: true,
    deleteAllDuplicateSubscriptions: true,
    attrWithUrl: "datasetUrl",
    orionBaseUrl: "http://localhost:1026",
    ngsiBrokerUrl: "", // with useNgsiBroker: where the entities are read instead of Orion
    notificationUrl: "http://localhost:3000/api/orion/subscribe",
    fiwareService: "",
    fiwareServicePath: "",
    checkSubscriptionInterval: 0,
    recreateSubscriptionAtInterval: 0,
    useNgsiBroker: false
  },
  syncInterval: 86400000,
  doNotSyncAtStart: false,
  upsertRecords: true,
  delays: 1,
  queryAllowedExtensions: ["csv", "json", "geojson"], // also "parquet": the Parquet files (utils/parquetFiles.js)
  parseCompatibilityMode: 0,
  port: 3000,
  // One config.js for both services on the same machine: queryEnginePort is the port of the Query-Engine (it wins over port),
  // sourceConnectorPort that of the other one. Not set: port.
  // queryEnginePort: 3000,
  // sourceConnectorPort: 3001,
  updateOwner: "later",
  mongo: "mongodb://localhost:22000/Minio-Mongo", // mongo url
  authConfig: {
    idmHost: "https://keycloak.example.org/auth",
    clientId: "",
    username: "",
    password: "",
    userInfoEndpoint: "", // with the login: the pilot of the user, i.e. their MinIO bucket (e.g. https://dashboard.example.org/api/user); empty: defaultBucket
    disableAuth: false,
    authRealm: "",
    introspect: false,
    publicKey: "",
    // Cache reset / backup / restore endpoints: roles required besides a valid token (Keycloak realm roles or roles of
    // clientId). [] = any authenticated user. Not checked with disableAuth.
    adminRoles: [],
    // With disableAuth the cache endpoints are closed, unless this token is set and sent in the X-Admin-Token header
    adminToken: "", // don't push it
    secret: "" // don't push it
  },
  sourceConnectors: {
    minioConnector: true,
    orionConnector: true,
    apiConnector: true
  },
  queryOptions: {
    simpleSearch: true,
    advancedSearch: true,
    SQLQuery: true,
    graphQLQuery: true,
    graphQLDefaultLimit: 100, // GraphQL sources: documents returned when the query has no limit
    graphQLMaxLimit: 1000,    // GraphQL sources: highest accepted limit
    advancedSearchMaxResults: 1000, // Advanced search: highest page size, and results without page
    suggestionsMaxResults: 500,     // keys / values / entries suggestions: highest page size, and results without page
    // Advanced search ?extract=b.c: the fields of the top of the document copied into onTopLevel of each result (the
    // dates of the request of an incremental API are added to them). Default:
    // ["source", "sourceId", "fromUrl", "name", "datePolled"]
    // onTopLevelFields: ["source", "sourceId", "fromUrl", "name", "datePolled"],
    // Collections searched by the requests without `collections` (clients older than the collections): Advanced
    // search, keys / values / entries suggestions, GraphQL sources. Default: what the old `sources` collection held,
    // no datapoints. Ids: api, orion, minio and the others declared in `collections` (e.g. sql). The Simple search
    // does not read these collections.
    defaultCollections: ["api", "minio"],
    // Advanced search, suggestions and GraphQL: MongoDB stops a query after this time (ms) and the request gets 504.
    // Generous: some legitimate queries are slow. 0: no limit.
    mongoMaxTimeMS: 900000,
    // Advanced search aggregation pipelines (body.aggregate type "pipeline", api/services/aggregate.js): "logged"
    // (default: only with authentication on, every request then has a user), true (also with disableAuth), false
    // (never). Count, distinct and stats are always available.
    advancedSearchPipeline: "logged",
    // Advanced search sort and aggregations: MongoDB may write to disk to sort or group more than its memory limit
    // (100 MB) instead of failing (400). Off by default: such queries are heavy for the server.
    allowDiskUse: false
  },
  // Cache of the GraphQL datapoints queries: one collection (the datapoints of every version of every query) and the
  // queriesmap collection (one row per version). keepVersions: versions kept per query, the active one included;
  // the versions saved by backupCache are kept until resetBackup.
  cache: {
    collection: "querycache",
    keepVersions: 3,
    // highest number of cached datapoints (all versions of all queries); beyond it the results are not cached. 0: no limit
    maxDatapoints: 5000000
  },
  // The MongoDB collections of the Source-Connector, one per connector: same values as in its config (only mongo /
  // toMongo / toPostgres are used here). The frontend lets the user choose which ones to search, and warns that the
  // SQL queries don't find the ones with toPostgres false (GET /api/collections).
  // api, orion and minio are always there. The other connectors of the Source-Connector are searched only when
  // declared here, with their collection (api/services/collections.js), e.g. the rows of external databases, of
  // Cassandra tables, the keys and streams of Redis, the messages of Kafka topics:
  //   sql: { mongo: "sql", toMongo: true, postgres: "sql_records", toPostgres: false },
  //   cassandra: { mongo: "cassandra", toMongo: true, postgres: "cassandra_records", toPostgres: false },
  //   redis: { mongo: "redis", toMongo: true, postgres: "redis_records", toPostgres: false },
  //   mongodb: { mongo: "mongodb", toMongo: true, postgres: "mongodb_records", toPostgres: false },
  //   elasticsearch: { mongo: "elasticsearch", toMongo: true, postgres: "elasticsearch_records", toPostgres: false },
  //   kafka: { mongo: "kafka", toMongo: true, postgres: "kafka_records", toPostgres: false }
  collections: {
    api: { mongo: "sources", toMongo: true, postgres: "sources", toPostgres: true },
    orion: { mongo: "datapoints", toMongo: true, postgres: "datapoints", toPostgres: false },
    minio: { mongo: "minio", toMongo: true, toPostgres: true }
  },
  // GET /api/statuslog (the requests of the Source-Connector, failed and successful): the urls whose requests are left
  // out unless filtered by url, besides those ignored from the frontend (collection statuslogignored). Compared with
  // the `url` field of the records (the url without the query params added by the connector), case sensitive:
  // ignoredUrls exact values, ignoredPrefixes the beginning (at least scheme and host, e.g. "https://data.example.org/"
  // for the whole domain). They cannot be restored from the frontend: remove them here.
  // The password that the destructive operations require besides the login: deleting cache backups (POST
  // /api/resetBackup, the frontend sends it in X-Management-Secret). Empty: disabled. The same value as
  // managementSecret in the config of the Source-Connector (reset of the incremental APIs).
  managementSecret: "",
  statusLog: {
    ignoredUrls: [],
    ignoredPrefixes: []
  },
  // The key of the pseudonyms of the hideFields of the APIs (apiConnectorConfig.apiUrls[].hideFields): the same value as
  // hideFieldsSecret in the config of the Source-Connector, so that the live Simple search shows the pseudonyms stored.
  // Empty: the APIs with hideFields are not searched live.
  hideFieldsSecret: "",
  // The LLM of the AI features: the assistant of the guided setup (setup.cmd / setup.sh), which proposes the values of the
  // fields from a request in words, and the AI search of the frontend (below). Off with provider "". provider: "openai" (any
  // API compatible with OpenAI's chat completions: OpenAI, Azure OpenAI, Mistral, Ollama, LM Studio, vLLM...), "anthropic"
  // or "gemini" (Google AI Studio). url: the base of the API (empty: the one of the provider; Ollama:
  // http://localhost:11434/v1). apiKey: never committed (empty for a local model). Passwords, keys and tokens are never sent
  // to the LLM.
  ai: {
    provider: "",
    url: "",
    model: "",
    apiKey: "",
    timeout: 60000,        // ms, per request
    // AI search (fifth card of the frontend): a request in words -> a search proposed by the LLM, that the user checks and
    // runs. The LLM gets the names of the fields the user can see, never the data. Off unless enabled.
    search: {
      enabled: false,
      // true: a user may also bring its own provider (openai / anthropic / gemini), model and key: sent with each request,
      // never kept. The address of the provider is always the default one, never chosen by the user.
      personalKeys: false,
      maxKeys: 300,        // field names per collection given to the LLM
      perMinute: 20        // requests of each user in a minute
    }
  },
  // Simple search: besides the MinIO files, the APIs of apiConnectorConfig.apiUrls (same format as in the
  // Source-Connector config; an API with simpleSearch: false is skipped) and Orion are searched live.
  // What is left out is reported to the frontend, which shows it as a warning.
  // The plugins turned off (plugins/<id>, the name of the folder; e.g. ["db2", "hana"]): their databases are not
  // read. The same list in the config of both backends. To remove a plugin for good, delete its folder in both.
  plugins: { disabled: [] },
  simpleSearchOptions: {
    minio: true,
    api: true,             // or { enabled: true, mappedApis: "live" | "mapped" }: the APIs with a mapID searched in their answer as it is (live, default) or mapped by the Data Model Mapper
    orion: false,          // the Orion entities are metadata: every search downloads the data they refer to (mapped, with a mapID); the time depends on their size
    maxPages: 20,          // pages read from a paginated API
    maxOrionEntities: 20,  // Orion entities downloaded per search
    maxResults: 1000,      // results of the live sources (APIs, Orion, databases)
    timeout: 30000,        // ms, per request
    minioConcurrency: 1,   // MinIO files read at the same time (1-64; the results keep the order of the listing)
    // the databases of sqlConnectorConfig / redisConnectorConfig / cassandraConnectorConfig / mongodbConnectorConfig /
    // elasticsearchConnectorConfig / kafkaConnectorConfig (below), read live; their collection must be declared in
    // `collections` too (sql, redis, cassandra, mongodb, elasticsearch, kafka)
    sql: true,             // the database searches (LIKE on every column), at most maxResults rows per table
    redis: true,           // the keys of the pattern / the latest entries of a stream, compared here
    cassandra: false,      // every row read and compared here (no LIKE in Cassandra): heavy, off by default
    mongodb: false,        // the documents read and compared here (no search in every field): off by default
    elasticsearch: true,   // the index searches (full text, and *value*), at most maxResults hits per index
    kafka: false,          // the latest messages of each partition, compared here (a consumer group of its own at every search): off by default
    maxRedisKeys: 10000,      // keys read per Redis pattern
    maxStreamEntries: 1000,   // latest entries read per Redis stream
    maxCassandraRows: 10000,  // rows read per Cassandra table
    maxMongoDocs: 10000,      // documents read per MongoDB source
    maxKafkaMessages: 1000,   // latest messages read per partition of a Kafka topic
    maxTableRows: 10000       // rows read per table of the sql connector that is not SQL (Google Sheets, Delta Lake, Iceberg, Hudi, Hive), compared here
  },
  // The databases of the Source-Connector, as in its config (the same blocks: one config.js can serve both): the
  // Simple search reads them live. Only the tables / sources and their connections are used here; a table or source
  // with simpleSearch: false is not searched. Use database users that can only read.
  sqlConnectorConfig: { tables: [] },
  cassandraConnectorConfig: { tables: [] },
  redisConnectorConfig: { sources: [] },
  mongodbConnectorConfig: { sources: [] },
  elasticsearchConnectorConfig: { indices: [] },
  kafkaConnectorConfig: { topics: [] },
  apiConnectorConfig: {
    upsertRecords: false,
    pollInterval: 1000 * 60 * 60 * 24/*,
    apiUrls: [
      {
        name: "Example API",
        url: "https://example.com/api/data",
        headers: {
          "Authorization": {
            type: "bearerToken",
            authProfile: "basic",
            credentials: {
              username: "username",
              password: "password"
            },
            authUrl: {
              value: "https://example.com/api/token",
              requestType: "POST"
            }
          },
          "Authorization": {
            type: "bearerToken",
            authProfile: "OAuth 2.0 Client Credentials Grant",
            credentials: {
              client_id: "username",
              client_secret: "password"
            },
            authUrl: {
              value: "https://example.com/api/token",
              requestType: "POST"
            }
          }
        }
      },            
      {
                name: "Orion pagination test",
                pagination: {
                    offsetParam: "offset",
                    limitParam: "limit",
                    limit: 2,
                    offset: 0,
                    condition: (response) => (response.data.length > 0)
                },
                url: "http://localhost:1026/ngsi-ld/v1/entities?type=DistributionDCAT-AP",
      },
      {
                name: "Get batch example",
                batch: {
                    from: "http://url-to-get-batch.com/api/batch",
                    param: "id"
                },
                url: "https://url-to-use-batch/{batch}"
            }
    ]*/
  }
}