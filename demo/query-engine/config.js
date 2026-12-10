// Query-Engine of the demo: MongoDB only (no MinIO, Orion, PostgreSQL, Keycloak). Mounted on /app/config.js.
// The keys left out here take the values of config.template.js (common.checkConfig).
module.exports = {
  mongo: "mongodb://mongo:27017/QueryEngineDemo",
  port: 3000,
  logLevel: "info",
  writeLogsOnFile: false,
  queryAllowedExtensions: ["csv", "json", "geojson"],

  // No login: every document is visible (visibility.js) and the frontend has enableAuthentication false
  authConfig: {
    disableAuth: true,
    idmHost: "",
    clientId: "",
    userInfoEndpoint: "",
    authRealm: "",
    adminRoles: [],
    adminToken: "",
    secret: ""
  },

  // Not used by the demo (no MinIO): placeholders, so that the values of the template are not taken
  minioConfig: {
    endPoint: "localhost",
    port: 9000,
    useSSL: false,
    accessKey: "demo",
    secretKey: "demo-demo",
    location: "us-east-1",
    defaultOutputFolderName: "private generic data",
    defaultInputFolderName: "data model mapper",
    defaultBucket: "public-data",
    subscribe: { all: false, buckets: [] },
    ownerInfoEndpoint: ""
  },

  queryOptions: {
    simpleSearch: true,
    advancedSearch: true,
    SQLQuery: false,              // no PostgreSQL in the demo
    graphQLQuery: true,
    graphQLDefaultLimit: 100,
    graphQLMaxLimit: 1000,
    advancedSearchMaxResults: 1000,
    suggestionsMaxResults: 500,
    // the three collections searched by default (the frontend preselects them)
    defaultCollections: ["api", "orion", "minio"],
    mongoMaxTimeMS: 60000,
    // the Pipeline result also without login (the demo has authentication disabled)
    advancedSearchPipeline: true,
    allowDiskUse: false
  },

  collections: {
    api: { mongo: "sources", toMongo: true, postgres: "sources", toPostgres: false },
    orion: { mongo: "datapoints", toMongo: true, postgres: "datapoints", toPostgres: false },
    minio: { mongo: "minio", toMongo: true, toPostgres: false }
  },

  // Simple search: live sources only (APIs, MinIO, Orion), none in the demo
  simpleSearchOptions: {
    minio: false,
    api: false,
    orion: false,
    maxPages: 1,
    maxOrionEntities: 0,
    maxResults: 100,
    timeout: 5000,
    minioConcurrency: 1
  },

  managementSecret: "",
  hideFieldsSecret: "",
  statusLog: { ignoredUrls: [], ignoredPrefixes: [] },

  // Only to tell the Query-Engine that the bookings API is incremental: ?extract adds the dates of the request
  // (from / to, written by the Source-Connector in each record) to onTopLevel. Never called (simpleSearch false).
  apiConnectorConfig: {
    upsertRecords: false,
    pollInterval: 86400000,
    apiUrls: [
      {
        name: "Demo bookings (incremental)",
        url: "https://api.demo.example/v1/bookings",
        incremental: true,
        simpleSearch: false,
        incrementalParams: { startDateParam: "from", endDateParam: "to" }
      }
    ]
  }
}
