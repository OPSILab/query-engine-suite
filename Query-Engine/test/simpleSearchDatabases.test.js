// The Simple search on the databases of the Source-Connector's connectors, live (services/simpleSearchDatabases.js),
// through GET /api/query. Real PostgreSQL (PG_TEST_URL), MariaDB (MYSQL_TEST_URL), Redis (REDIS_TEST_URL) and MongoDB
// (MONGO_TEST_URL, another database of the test server) of docker-compose.test.yml; without them their tests are
// skipped. Cassandra: a fake client with the driver's types; Elasticsearch / OpenSearch: helpers/fakeSearch.js.
const { stub, load, config, resetConfig } = require("./helpers/env")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")
// a test of a database of a plugin (plugins/<id>): skipped without it
const needs = (...ids) => ({ skip: !ids.every(id => fs.existsSync(path.join(__dirname, "..", "plugins", id, "index.js"))) && `needs the plugins ${ids.join(", ")}` })
const withoutPlugin = (t, id) => !fs.existsSync(path.join(__dirname, "..", "plugins", id, "index.js")) && (t.skip(`needs the plugin ${id}`), true)
const express = require("express")
const { types } = require("cassandra-driver")

stub("inputConnectors/minioConnector.js", { listObjects: async () => [], getObject: async () => null })
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const PG_URL = process.env.PG_TEST_URL || "postgres://postgres:postgres@127.0.0.1:5435/postgres"
const MYSQL_URL = process.env.MYSQL_TEST_URL || "mysql://root:test@127.0.0.1:3308"
const REDIS_URL = process.env.REDIS_TEST_URL || "redis://127.0.0.1:6381"
const CLICKHOUSE_URL = process.env.CLICKHOUSE_TEST_URL || "http://default:@127.0.0.1:8125"
const SOURCE_DB = "qes_qe_simple_search"
const { MONGO_URL } = require("./helpers/db")
const { startFakeSearch } = require("./helpers/fakeSearch")
const { createFakeKafka } = require("./helpers/fakeKafka")

let server, baseUrl, databases, pg, mysql, redis, mongoClient, fakeSearch, clickhouse
const available = {}

const connectionOf = (url, extra = {}) => {
    const u = new URL(url)
    return { host: u.hostname, port: Number(u.port), user: decodeURIComponent(u.username) || undefined, password: decodeURIComponent(u.password) || undefined, ...extra }
}

before(async () => {
    databases = load("api/services/simpleSearchDatabases.js")
    const app = express()
    app.use(express.json())
    app.use("/api", load("api/routes/router.js"))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    baseUrl = `http://127.0.0.1:${server.address().port}/api`
    fakeSearch = await startFakeSearch()
    fakeSearch.put("events", [
        { _id: 1, name: "Truffle fair", city: "Trento", status: "published" },
        { _id: 2, name: "Christmas market", city: "Rome", status: "published" },
        { _id: 3, name: "Rome marathon", city: "Rome", status: "draft" }
    ])
    // PostgreSQL: a database of its own with a table
    try {
        const { Client } = require("pg")
        const admin = new Client({ connectionString: PG_URL, connectionTimeoutMillis: 3000 })
        await admin.connect()
        await admin.query(`DROP DATABASE IF EXISTS ${SOURCE_DB} WITH (FORCE)`)
        await admin.query(`CREATE DATABASE ${SOURCE_DB}`)
        await admin.end()
        pg = connectionOf(PG_URL, { database: SOURCE_DB })
        const client = new Client(pg)
        await client.connect()
        await client.query("CREATE TABLE events (id INTEGER PRIMARY KEY, name TEXT, city TEXT, discount TEXT, starts TIMESTAMPTZ, tags JSONB)")
        await client.query(`INSERT INTO events VALUES
            (1, 'Truffle fair', 'Trento', NULL, '2026-11-14T09:00:00Z', '["food"]'),
            (2, 'Rose festival', 'Plovdiv', '50% off', '2026-06-06T10:00:00Z', NULL),
            (3, 'Film festival', 'Sarajevo', '500 seats', '2026-08-14T18:00:00Z', '["film", "festival"]'),
            (4, 'Christmas market', 'Rome', NULL, '2026-12-05T10:00:00Z', NULL)`)
        await client.end()
        available.pg = true
    }
    catch { }
    try {
        const m = require("mysql2/promise")
        const conn = await m.createConnection({ ...connectionOf(MYSQL_URL), connectTimeout: 3000 })
        await conn.query(`DROP DATABASE IF EXISTS ${SOURCE_DB}`)
        await conn.query(`CREATE DATABASE ${SOURCE_DB}`)
        await conn.query(`CREATE TABLE ${SOURCE_DB}.orders (id INT PRIMARY KEY, item VARCHAR(50), price DECIMAL(8,2))`)
        await conn.query(`INSERT INTO ${SOURCE_DB}.orders VALUES (1, 'tent', 120.50), (2, 'Tent pegs', 9.90), (3, 'boots', 80)`)
        await conn.end()
        mysql = connectionOf(MYSQL_URL, { database: SOURCE_DB })
        available.mysql = true
    }
    catch { }
    try {
        const IORedis = require("ioredis")
        redis = new IORedis({ ...connectionOf(REDIS_URL), db: 6, lazyConnect: true, retryStrategy: () => null, maxRetriesPerRequest: 1 })
        redis.on("error", () => { })
        await redis.connect()
        await redis.flushdb()
        await redis.hset("sensor:1", { city: "Rome", temperature: "21.5" })
        await redis.hset("sensor:2", { city: "Sofia", temperature: "9" })
        await redis.set("sensor:3", JSON.stringify({ city: "Rome", note: "roof" }))
        for (let i = 1; i <= 5; i++)
            await redis.xadd("readings", `1700000000000-${i}`, "sensor", "S" + i, "city", i % 2 ? "Rome" : "Sofia")
        available.redis = true
    }
    catch { }
    try {
        const u = new URL(CLICKHOUSE_URL)
        const ch = require("@clickhouse/client").createClient({ url: `http://${u.host}`, username: decodeURIComponent(u.username) || "default", password: decodeURIComponent(u.password), request_timeout: 3000 })
        try {
            for (const query of [
                `DROP DATABASE IF EXISTS ${SOURCE_DB}`, `CREATE DATABASE ${SOURCE_DB}`,
                `CREATE TABLE ${SOURCE_DB}.readings (id UInt32, sensor String, city String, note String) ENGINE = MergeTree ORDER BY id`,
                `INSERT INTO ${SOURCE_DB}.readings VALUES (1, 'S1', 'Rome', '100% sure'), (2, 'S2', 'Sofia', 'a_b'), (3, 'S3', 'rome', '')`
            ])
                await ch.command({ query })
        }
        finally {
            await ch.close()
        }
        clickhouse = { host: u.hostname, port: Number(u.port), user: decodeURIComponent(u.username) || "default", password: decodeURIComponent(u.password), database: SOURCE_DB }
        available.clickhouse = true
    }
    catch { }
    try {
        const { MongoClient } = require("mongoose").mongo
        mongoClient = new MongoClient(MONGO_URL, { serverSelectionTimeoutMS: 3000 })
        await mongoClient.connect()
        const events = mongoClient.db(SOURCE_DB).collection("events")
        await events.deleteMany({})
        await events.insertMany([
            { _id: 1, name: "Truffle fair", city: "Trento", status: "published" },
            { _id: 2, name: "Christmas market", city: "Rome", status: "published" },
            { _id: 3, name: "Rome marathon", city: "Rome", status: "draft" }
        ])
        available.mongodb = true
    }
    catch { }
})
after(async () => {
    server?.close()
    await fakeSearch?.close()
    if (available.redis) {
        await redis.flushdb()
        redis.disconnect()
    }
    if (available.pg) {
        const { Client } = require("pg")
        const admin = new Client({ connectionString: PG_URL })
        await admin.connect()
        await admin.query(`DROP DATABASE IF EXISTS ${SOURCE_DB} WITH (FORCE)`)
        await admin.end()
    }
    if (available.mongodb) {
        await mongoClient.db(SOURCE_DB).dropDatabase().catch(() => { })
        await mongoClient.close()
    }
    if (available.mysql) {
        const conn = await require("mysql2/promise").createConnection(connectionOf(MYSQL_URL))
        await conn.query(`DROP DATABASE IF EXISTS ${SOURCE_DB}`)
        await conn.end()
    }
})
beforeEach(() => {
    resetConfig()
    console.debug = () => { }
    config.authConfig.disableAuth = true
    config.apiConnectorConfig.apiUrls = []
    // the collections of the connectors, declared
    Object.assign(config.collections, { sql: { mongo: "sql" }, redis: { mongo: "redis" }, cassandra: { mongo: "cassandra" }, mongodb: { mongo: "mongodb" }, elasticsearch: { mongo: "elasticsearch" }, kafka: { mongo: "kafka" } })
    databases.setClientFactory("cassandra")
    databases.setClientFactory("kafka")
})

async function simpleSearch(value, collections = "sql,redis,cassandra,mongodb,elasticsearch,kafka") {
    const res = await fetch(`${baseUrl}/query?value=${encodeURIComponent(value)}` + (collections ? "&collections=" + collections : ""), { headers: { isRawQuery: "yes", visibility: "public" } })
    const header = res.headers.get("x-query-warnings")
    return { status: res.status, body: res.status == 200 ? await res.json() : undefined, warnings: header ? JSON.parse(decodeURIComponent(header)) : [] }
}
const codes = warnings => warnings.map(w => w.code).sort()
// true when skipped (t.skip only marks the test: the caller returns)
const skipWithout = (t, what) => !available[what] && (t.skip(`no ${what} for the tests (npm run test:db, or its *_TEST_URL)`), true)

describe("SQL tables", () => {
    test("the database searches every column (dates and JSON too, % as a character); each result with its source", async t => {
        if (skipWithout(t, "pg")) return
        config.sqlConnectorConfig.tables = [{ name: "Events", client: "postgres", connection: pg, table: "events" }]
        const { status, body, warnings } = await simpleSearch("festival")
        assert.equal(status, 200)
        // "Rose festival" (name), "Film festival" (name and tags); the text filter of the Simple search is exact case
        assert.deepEqual(body.map(r => r.raw.id).sort(), [2, 3])
        const origin = `postgres://${pg.host}:${pg.port}/${SOURCE_DB}/events`
        assert.deepEqual([body[0].name, body[0].source, body[0].record], ["Events", origin, { from: origin, sql: "Events" }])
        assert.deepEqual(codes(warnings), [])
        assert.deepEqual((await simpleSearch("2026-12-05")).body.map(r => r.raw.city), ["Rome"]) // a date as text
        assert.deepEqual((await simpleSearch("50%")).body.map(r => r.raw.id), [2]) // % searched as a character
        assert.equal((await simpleSearch("")).body.length, 4) // no value: every row
    })

    test("maxResults: the first rows, with a warning; off, excluded, failing: warnings, the others searched", async t => {
        if (skipWithout(t, "pg")) return
        const events = { name: "Events", client: "postgres", connection: pg, table: "events" }
        config.sqlConnectorConfig.tables = [events]
        config.simpleSearchOptions.maxResults = 2
        const truncated = await simpleSearch("")
        assert.equal(truncated.body.length, 2)
        assert.ok(codes(truncated.warnings).includes("SQL_TRUNCATED"))
        config.simpleSearchOptions.maxResults = 1000

        config.simpleSearchOptions.sql = false
        const off = await simpleSearch("festival")
        assert.deepEqual([off.body.length, codes(off.warnings)], [0, ["SQL_DISABLED"]])
        config.simpleSearchOptions.sql = true

        config.sqlConnectorConfig.tables = [
            { ...events, name: "Hidden", simpleSearch: false },
            { ...events, name: "Down", connection: { ...pg, port: 1 } },
            { ...events, name: "Bad", table: "events; DROP TABLE events" },
            events
        ]
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual(body.map(r => r.name), ["Events"])
        assert.deepEqual(codes(warnings), ["SQL_CONFIG", "SQL_ERROR", "SQL_EXCLUDED"])
    })

    test("not among the collections asked: not searched", async t => {
        if (skipWithout(t, "pg")) return
        config.sqlConnectorConfig.tables = [{ name: "Events", client: "postgres", connection: pg, table: "events" }]
        assert.deepEqual((await simpleSearch("festival", "api")).body, [])
    })

    test("MariaDB / MySQL", async t => {
        if (withoutPlugin(t, "mysql") || skipWithout(t, "mysql")) return
        config.sqlConnectorConfig.tables = [{ name: "Orders", client: "mariadb", connection: mysql, table: "orders" }]
        assert.deepEqual((await simpleSearch("Tent")).body.map(r => [r.raw.item, r.raw.price]), [["Tent pegs", "9.90"]])
        assert.deepEqual((await simpleSearch("120.5")).body.map(r => r.raw.id), [1])
    })

    test("ClickHouse: LIKE without ESCAPE, the wildcards of the value escaped with a backslash", async t => {
        if (withoutPlugin(t, "clickhouse") || skipWithout(t, "clickhouse")) return
        config.sqlConnectorConfig.tables = [{ name: "Readings", client: "clickhouse", connection: clickhouse, table: "readings" }]
        // the database finds Rome and rome (any case), then the comparison of every source keeps the exact case
        assert.deepEqual((await simpleSearch("Rome")).body.map(r => [r.raw.id, r.raw.sensor, r.source]), [[1, "S1", `clickhouse://${clickhouse.host}:${clickhouse.port}/${SOURCE_DB}/readings`]])
        assert.deepEqual((await simpleSearch("0%")).body.map(r => r.raw.id), [1])
        assert.deepEqual((await simpleSearch("a_b")).body.map(r => r.raw.id), [2])
        assert.deepEqual((await simpleSearch("_")).body.map(r => r.raw.id), [2])
    })
})

describe("Redis sources", needs("redis"), () => {
    test("the keys of a pattern and the latest entries of a stream (maxStreamEntries); off: a warning", async t => {
        if (skipWithout(t, "redis")) return
        const connection = { ...connectionOf(REDIS_URL), db: 6 }
        config.redisConnectorConfig.sources = [{ name: "Sensors", connection, match: "sensor:*" }, { name: "Readings", connection, stream: "readings" }]
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual(body.map(r => [r.name, r.raw.key || r.raw.streamId]).sort(), [
            ["Readings", "1700000000000-1"], ["Readings", "1700000000000-3"], ["Readings", "1700000000000-5"],
            ["Sensors", "sensor:1"], ["Sensors", "sensor:3"]
        ])
        assert.deepEqual(body.find(r => r.raw.key == "sensor:1").raw, { city: "Rome", temperature: 21.5, key: "sensor:1", redisType: "hash" })
        assert.equal(body.find(r => r.raw.key == "sensor:1").source, `redis://${connection.host}:${connection.port}/6/keys/sensor:*`)
        assert.deepEqual(codes(warnings), [])

        config.simpleSearchOptions.maxStreamEntries = 2
        const latest = await simpleSearch("S")
        assert.deepEqual(latest.body.filter(r => r.name == "Readings").map(r => r.raw.sensor), ["S5", "S4"])
        assert.ok(codes(latest.warnings).includes("REDIS_TRUNCATED"))
        config.simpleSearchOptions.redis = false
        assert.deepEqual(codes((await simpleSearch("Rome")).warnings), ["REDIS_DISABLED"])
    })
})

describe("MongoDB sources", needs("mongodb"), () => {
    test("off by default; on: the documents of the filter read and compared, at most maxMongoDocs", async t => {
        if (skipWithout(t, "mongodb")) return
        const source = { name: "Events", connection: { uri: MONGO_URL }, database: SOURCE_DB, collection: "events", filter: { status: "published" } }
        config.mongodbConnectorConfig.sources = [source]
        const off = await simpleSearch("Rome")
        assert.deepEqual([off.body.length, codes(off.warnings)], [0, ["MONGODB_DISABLED"]])
        config.simpleSearchOptions.mongodb = true
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual(body.map(r => [r.raw.name, r.name, r.record.mongodb]), [["Christmas market", "Events", "Events"]])
        assert.equal(body[0].source, `mongodb://${new URL(MONGO_URL).host}/${SOURCE_DB}/events`)
        assert.deepEqual(codes(warnings), [])
        config.simpleSearchOptions.maxMongoDocs = 1
        const truncated = await simpleSearch("Rome")
        assert.deepEqual([truncated.body.length, codes(truncated.warnings)], [0, ["MONGODB_TRUNCATED"]])
        config.mongodbConnectorConfig.sources = [{ ...source, filter: { $where: "true" } }]
        assert.deepEqual(codes((await simpleSearch("Rome")).warnings), ["MONGODB_CONFIG"])
    })
})

describe("Elasticsearch / OpenSearch indices", needs("elasticsearch"), () => {
    test("the index searches (the query of the source with the value); maxResults; a server that fails", async () => {
        const index = { name: "Events", connection: { url: fakeSearch.url, apiKey: "S2V5" }, index: "events", query: { term: { status: "published" } } }
        config.elasticsearchConnectorConfig.indices = [index]
        fakeSearch.requests.length = 0
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual(body.map(r => [r.raw.name, r.raw.esIndex, r.record.elasticsearch]), [["Christmas market", "events", "Events"]])
        assert.equal(body[0].source, `elasticsearch://127.0.0.1:${new URL(fakeSearch.url).port}/events`)
        assert.deepEqual(codes(warnings), [])
        const [request] = fakeSearch.requests
        assert.equal(request.headers.authorization, "ApiKey S2V5")
        assert.deepEqual(request.body.query.bool.filter[0], { term: { status: "published" } })
        assert.equal(request.body.query.bool.filter[1].bool.should[1].query_string.query, "*Rome*")
        // a value with reserved characters: escaped
        await simpleSearch("a:b (c)")
        assert.equal(fakeSearch.requests.at(-1).body.query.bool.filter[1].bool.should[1].query_string.query, "*a\\:b\\ \\(c\\)*")
        config.simpleSearchOptions.maxResults = 1
        assert.ok(codes((await simpleSearch("")).warnings).includes("ELASTICSEARCH_TRUNCATED"))
        config.simpleSearchOptions.maxResults = 1000
        config.elasticsearchConnectorConfig.indices = [{ ...index, connection: { url: "http://127.0.0.1:1" } }, index]
        const failing = await simpleSearch("Trento")
        assert.deepEqual([failing.body.map(r => r.raw.name), codes(failing.warnings)], [["Truffle fair"], ["ELASTICSEARCH_ERROR"]])
        config.simpleSearchOptions.elasticsearch = false
        assert.deepEqual(codes((await simpleSearch("Rome")).warnings), ["ELASTICSEARCH_DISABLED"])
    })
})

describe("Kafka topics", needs("kafka"), () => {
    const connection = { brokers: ["kafka.example:9092"], sasl: { mechanism: "plain", username: "reader", password: "secret" } }
    let fake
    beforeEach(() => {
        fake = createFakeKafka()
        databases.setClientFactory("kafka", fake.client)
        config.simpleSearchOptions.kafka = true
    })

    test("the latest messages of every partition; a group of its own, nothing committed; off by default", async () => {
        fake.produce("readings", [{ value: { sensor: "S1", city: "Rome" } }, { value: { sensor: "S2", city: "Milan" } }, { value: "Rome, as text" }], { partition: 0 })
        fake.produce("readings", [{ value: { sensor: "S3", city: "Rome" } }], { partition: 1 })
        config.kafkaConnectorConfig.topics = [{ name: "Readings", connection, topic: "readings" }]
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual(body.map(r => [r.raw.sensor ?? r.raw.value, r.raw.kafkaPartition, r.record.kafka]), [["S1", 0, "Readings"], ["Rome, as text", 0, "Readings"], ["S3", 1, "Readings"]])
        assert.equal(body[0].source, "kafka://kafka.example:9092/readings")
        assert.deepEqual(codes(warnings), [])
        assert.deepEqual(fake.committed, {})
        assert.equal(fake.consumers.size, 0) // disconnected
        assert.equal(fake.clients[0].options.clientId, "query-engine-search")

        config.simpleSearchOptions.maxKafkaMessages = 1
        const latest = await simpleSearch("")
        assert.deepEqual([latest.body.map(r => r.raw.value ?? r.raw.sensor), codes(latest.warnings)], [["Rome, as text", "S3"], ["KAFKA_TRUNCATED"]])

        delete config.simpleSearchOptions.kafka
        assert.deepEqual(codes((await simpleSearch("Rome")).warnings), ["KAFKA_DISABLED"])
    })

    test("debezium / upsert: the latest of each key, the deleted ones left out; a missing topic, a bad entry, a timeout: warnings", async () => {
        const event = (op, before, after) => ({ payload: { op, before, after, source: { db: "city", table: "events" } }, schema: {} })
        fake.produce("cdc", [
            { key: { id: 1 }, value: event("r", null, { id: 1, city: "Rome", v: 1 }) },
            { key: { id: 2 }, value: event("c", null, { id: 2, city: "Rome" }) },
            { key: { id: 1 }, value: event("u", null, { id: 1, city: "Rome", v: 2 }) },
            { key: { id: 2 }, value: event("d", { id: 2, city: "Rome" }, null) },
            { key: { id: 2 }, value: null }
        ])
        config.kafkaConnectorConfig.topics = [{ name: "CDC", connection, topic: "cdc", format: "debezium" }]
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual([body.map(r => [r.raw.id, r.raw.v, r.raw.debeziumOp, r.raw.debeziumTable]), codes(warnings)], [[[1, 2, "u", "city.events"]], []])

        config.kafkaConnectorConfig.topics = [{ name: "Missing", connection, topic: "missing" }, { name: "Bad", connection: {}, topic: "x" }]
        assert.deepEqual(codes((await simpleSearch("Rome")).warnings), ["KAFKA_CONFIG", "KAFKA_ERROR"])

        // a consumer that never receives anything: what was read (nothing) after the timeout, the consumer closed
        const silent = createFakeKafka()
        silent.produce("cdc", [{ value: { city: "Rome" } }])
        databases.setClientFactory("kafka", (conn, options) => {
            const client = silent.client(conn, options)
            return { ...client, consumer: opts => Object.assign(client.consumer(opts), { run: async () => { } }) }
        })
        config.simpleSearchOptions.timeout = 50
        config.kafkaConnectorConfig.topics = [{ name: "CDC", connection, topic: "cdc" }]
        const slow = await simpleSearch("Rome")
        assert.deepEqual([slow.body.length, codes(slow.warnings)], [0, ["KAFKA_TRUNCATED"]])
    })
})

// A real Elasticsearch (ELASTICSEARCH_TEST_URL, e.g. http://127.0.0.1:9202) and a real Kafka (KAFKA_TEST_BROKERS, e.g.
// 127.0.0.1:9095): the servers of docker-compose.test-heavy.yml (npm run test:db:heavy)
describe("a real Elasticsearch and a real Kafka", needs("elasticsearch", "kafka"), () => {
    test("Elasticsearch (ELASTICSEARCH_TEST_URL): the documents of the index with the value", async t => {
        const url = process.env.ELASTICSEARCH_TEST_URL?.replace(/\/+$/, "")
        if (!url)
            return t.skip("no ELASTICSEARCH_TEST_URL")
        const INDEX = "qes_qe_test_events"
        const call = async (method, path, body) => {
            const ndjson = typeof body == "string"
            const res = await fetch(url + path, { method, headers: { "Content-Type": ndjson ? "application/x-ndjson" : "application/json" }, body: body === undefined ? undefined : ndjson ? body : JSON.stringify(body) })
            if (!res.ok && !(method == "DELETE" && res.status == 404))
                throw new Error(`${method} ${path}: ${res.status} ${await res.text()}`)
            return res.json()
        }
        await call("DELETE", "/" + INDEX)
        await call("POST", "/_bulk?refresh=true", [["1", { name: "Christmas market", city: "Rome" }], ["2", { name: "Truffle fair", city: "Trento" }]]
            .map(([id, source]) => JSON.stringify({ index: { _index: INDEX, _id: id } }) + "\n" + JSON.stringify(source)).join("\n") + "\n")
        try {
            config.elasticsearchConnectorConfig.indices = [{ name: "Events", connection: { url }, index: INDEX }]
            const { body, warnings } = await simpleSearch("Rome", "elasticsearch")
            assert.deepEqual([body.map(r => [r.raw.name, r.raw.esIndex]), codes(warnings)], [[["Christmas market", INDEX]], []])
        }
        finally {
            await call("DELETE", "/" + INDEX)
        }
    })

    test("Kafka (KAFKA_TEST_BROKERS): the latest messages of every partition with the value", async t => {
        if (!process.env.KAFKA_TEST_BROKERS)
            return t.skip("no KAFKA_TEST_BROKERS")
        const brokers = process.env.KAFKA_TEST_BROKERS.split(",")
        const { Kafka, logLevel } = require("kafkajs")
        const client = new Kafka({ clientId: "qes-qe-test", brokers, logLevel: logLevel.NOTHING })
        const topic = `qes-qe-test-${Date.now()}`
        const admin = client.admin()
        const producer = client.producer()
        await admin.connect()
        await admin.createTopics({ topics: [{ topic, numPartitions: 2 }], waitForLeaders: true })
        await producer.connect()
        try {
            await producer.send({ topic, messages: [{ value: JSON.stringify({ sensor: "S1", city: "Rome" }), partition: 0 }, { value: JSON.stringify({ sensor: "S2", city: "Milan" }), partition: 0 }, { value: JSON.stringify({ sensor: "S3", city: "Rome" }), partition: 1 }] })
            config.simpleSearchOptions.kafka = true
            config.kafkaConnectorConfig.topics = [{ name: "Readings", connection: { brokers }, topic }]
            const { body, warnings } = await simpleSearch("Rome", "kafka")
            assert.deepEqual([body.map(r => r.raw.sensor).sort(), codes(warnings)], [["S1", "S3"], []])
        }
        finally {
            await producer.disconnect()
            await admin.deleteTopics({ topics: [topic] }).catch(() => { })
            await admin.disconnect()
        }
    })
})

describe("Cassandra tables", needs("cassandra"), () => {
    const connection = { host: "cass.example", localDataCenter: "dc1" }
    const ROWS = [
        { sensor: "S1", city: "Rome", id: types.Uuid.fromString("6b1af90b-44c9-4da5-a114-d2296aaa0001"), total: types.Long.fromNumber(7) },
        { sensor: "S2", city: "Sofia" },
        { sensor: "S3", city: "Rome" }
    ]
    const fake = () => databases.setClientFactory("cassandra", () => ({
        connect: async () => { },
        shutdown: async () => { },
        execute: async (cql, params, options) => {
            const offset = Number(options.pageState || 0)
            const next = offset + options.fetchSize
            return { rows: ROWS.slice(offset, next), pageState: next < ROWS.length ? String(next) : undefined }
        }
    }))

    test("off by default (a warning); on: the rows read and compared, at most maxCassandraRows", async () => {
        fake()
        config.cassandraConnectorConfig.tables = [{ name: "Readings", connection, table: "iot.readings" }]
        const off = await simpleSearch("Rome")
        assert.deepEqual([off.body.length, codes(off.warnings)], [0, ["CASSANDRA_DISABLED"]])
        config.simpleSearchOptions.cassandra = true
        const { body, warnings } = await simpleSearch("Rome")
        assert.deepEqual(body.map(r => [r.raw.sensor, r.source]), [["S1", "cassandra://cass.example:9042/iot/readings"], ["S3", "cassandra://cass.example:9042/iot/readings"]])
        assert.deepEqual([body[0].raw.id, body[0].raw.total], ["6b1af90b-44c9-4da5-a114-d2296aaa0001", 7])
        assert.deepEqual(codes(warnings), [])
        config.simpleSearchOptions.maxCassandraRows = 2
        const truncated = await simpleSearch("Rome")
        assert.deepEqual(truncated.body.map(r => r.raw.sensor), ["S1"])
        assert.ok(codes(truncated.warnings).includes("CASSANDRA_TRUNCATED"))
    })

    test("GET /api/collections: which collections the Simple search reads", needs("redis", "mongodb", "elasticsearch", "kafka"), async () => {
        const listed = async () => (await (await fetch(`${baseUrl}/collections`)).json()).collections.filter(c => ["sql", "redis", "cassandra", "mongodb", "elasticsearch", "kafka"].includes(c.id)).map(c => [c.id, c.simpleSearch])
        assert.deepEqual(await listed(), [["sql", true], ["redis", true], ["cassandra", false], ["mongodb", false], ["elasticsearch", true], ["kafka", false]])
        Object.assign(config.simpleSearchOptions, { sql: false, cassandra: true, mongodb: true, elasticsearch: false, kafka: true })
        assert.deepEqual(await listed(), [["sql", false], ["redis", true], ["cassandra", true], ["mongodb", true], ["elasticsearch", false], ["kafka", true]])
    })
})
