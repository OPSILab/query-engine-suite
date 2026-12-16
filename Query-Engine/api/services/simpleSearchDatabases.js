// The Simple search on the databases the Source-Connector copies (its sqlConnector, cassandraConnector,
// redisConnector, mongodbConnector, elasticsearchConnector, kafkaConnector), read live like the APIs: the same
// configuration (sqlConnectorConfig.tables, cassandraConnectorConfig.tables, redisConnectorConfig.sources,
// mongodbConnectorConfig.sources, elasticsearchConnectorConfig.indices, kafkaConnectorConfig.topics, in this config too), the same code to connect and
// read (utils/sqlClients.js, utils/nosqlClients.js, utils/sourceOrigins.js: the same files as in the Source-Connector).
// A table / source with `simpleSearch: false` is never searched.
//
//   sql        the database searches: LIKE %value% on every column as text (any case: the rows found are then
//              compared by add(), exact case, as every source), at most maxResults rows; the columns read first with a
//              SELECT of no row
//   redis      the keys of the pattern (SCAN, at most maxRedisKeys keys), the latest maxStreamEntries entries of a
//              stream, read and compared here
//   cassandra  the rows of the table (or query), at most maxCassandraRows, read and compared here: Cassandra has no
//              LIKE. Off by default (simpleSearchOptions.cassandra)
//   mongodb    the documents of the collection (its filter), at most maxMongoDocs, read and compared here: MongoDB
//              has no search in every field without a text index. Off by default (simpleSearchOptions.mongodb)
//   elasticsearch  the index searches (its own full-text search in every field, and *value* for a part of a word), at
//              most maxResults hits
//   kafka      the latest maxKafkaMessages messages of every partition of the topic, read and compared here (upsert,
//              debezium: the latest of each key, without the deleted ones). Off by default (simpleSearchOptions.kafka):
//              a consumer joins a group of its own at every search (a few seconds)
//
// Each function calls add(raw, name, origin, extra) for every row / key / entry read (add() compares it with the value
// searched and stops at maxResults: full() then says so) and pushes its warnings (truncated, failed). Every request
// has simpleSearchOptions.timeout.

const sqlClients = require("../../utils/sqlClients")
const nosql = require("../../utils/nosqlClients")
const { sqlOrigin, cassandraOrigin, redisOrigin, mongodbOrigin, searchOrigin, kafkaOrigin, plainValue } = require("../../utils/sourceOrigins")

const config = require("../../config")

const warning = (kind, code, message, source) => source === undefined ? { kind, code, message } : { kind, code, source, message }

// The sources of a connector in the configuration
const SOURCES = {
    sql: () => config.sqlConnectorConfig?.tables,
    cassandra: () => config.cassandraConnectorConfig?.tables,
    redis: () => config.redisConnectorConfig?.sources,
    mongodb: () => config.mongodbConnectorConfig?.sources,
    elasticsearch: () => config.elasticsearchConnectorConfig?.indices,
    kafka: () => config.kafkaConnectorConfig?.topics
}
const entriesOf = connector => (Array.isArray(SOURCES[connector]()) ? SOURCES[connector]() : []).filter(entry => entry && typeof entry == "object")

// A promise that fails after `ms` (the request itself is not stopped: its answer is ignored)
function withTimeout(promise, ms, what) {
    if (!(ms > 0))
        return promise
    let timer
    return Promise.race([
        promise.finally(() => clearTimeout(timer)),
        new Promise((_, reject) => { timer = setTimeout(() => reject(new Error(`${what}: no answer in ${ms} ms`)), ms) })
    ])
}

const errorText = error => error?.message || String(error)

// ---- SQL: the database searches

async function searchSql(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.table
    const origin = sqlOrigin(entry)
    const errors = sqlClients.checkTable(entry)
    if (errors.length)
        return warnings.push(warning("config", "SQL_CONFIG", `SQL table "${name}" is not searched: ${errors.join("; ")}`, name))
    let session
    try {
        session = await withTimeout(sqlClients.open(entry.client, entry.connection), options.timeout, "connection")
        if (sqlClients.clientOf(entry.client).rows) {
            // not SQL (Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki): the rows read, at most maxTableRows, compared here
            const max = options.maxTableRows
            let read = 0
            const pages = session.pages(entry, Math.min(1000, max))
            for (; ;) {
                const next = await withTimeout(pages.next(), options.timeout, "rows")
                if (next.done)
                    break
                for (const row of next.value)
                    add(plainValue(row), name, origin, { sql: name })
                read += next.value.length
                if (full())
                    break
                if (read >= max) {
                    warnings.push(warning("runtime", "SQL_TRUNCATED", `SQL table "${name}": only its first ${read} rows are searched (simpleSearchOptions.maxTableRows)`, name))
                    break
                }
            }
            return
        }
        const columns = await withTimeout(session.columns(sqlClients.columnsSelect(entry)), options.timeout, "columns")
        const { sql, params } = sqlClients.searchSelect(entry, columns, value, options.maxResults)
        const rows = await withTimeout(session.query(sql, params), options.timeout, "search")
        for (const row of rows) {
            if (full())
                break
            add(plainValue(row), name, origin, { sql: name })
        }
        if (rows.length >= options.maxResults)
            warnings.push(warning("runtime", "SQL_TRUNCATED", `SQL table "${name}": only the first ${options.maxResults} rows found are searched (simpleSearchOptions.maxResults)`, name))
    }
    catch (error) {
        warnings.push(warning("runtime", "SQL_ERROR", `SQL table "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        if (session)
            Promise.resolve(session.close()).catch(() => { })
    }
}

// ---- Redis: the keys of a pattern, the latest entries of a stream

async function searchRedis(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.match || entry.stream
    const origin = redisOrigin(entry)
    const errors = nosql.checkRedisSource(entry)
    if (errors.length)
        return warnings.push(warning("config", "REDIS_CONFIG", `Redis source "${name}" is not searched: ${errors.join("; ")}`, name))
    const redis = nosql.redisClient(entry.connection)
    const parse = nosql.parseOf(entry)
    try {
        await withTimeout(redis.connect(), options.timeout, "connection")
        if (entry.stream) {
            const max = options.maxStreamEntries
            const entries = await withTimeout(redis.xrevrange(entry.stream, "+", "-", "COUNT", max), options.timeout, "stream")
            for (const [id, pairs] of entries) {
                if (full())
                    break
                add(plainValue(nosql.entryFields(id, pairs, parse)), name, origin, { redis: name })
            }
            if (entries.length >= max)
                warnings.push(warning("runtime", "REDIS_TRUNCATED", `Redis stream "${name}": only its latest ${max} entries are searched (simpleSearchOptions.maxStreamEntries)`, name))
            return
        }
        const max = options.maxRedisKeys
        let read = 0
        const pages = nosql.redisKeyPages(redis, { match: entry.match, batch: Math.min(500, max), types: entry.types || nosql.REDIS_TYPES, parse })
        for (; ;) {
            const next = await withTimeout(pages.next(), options.timeout, "keys")
            if (next.done)
                break
            for (const { fields } of next.value)
                add(plainValue(fields), name, origin, { redis: name })
            read += next.value.length
            if (full())
                break
            if (read >= max) {
                warnings.push(warning("runtime", "REDIS_TRUNCATED", `Redis source "${name}": only ${read} keys are searched (simpleSearchOptions.maxRedisKeys)`, name))
                break
            }
        }
    }
    catch (error) {
        warnings.push(warning("runtime", "REDIS_ERROR", `Redis source "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        redis.disconnect()
    }
}

// ---- Cassandra: the rows read and compared here

async function searchCassandra(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.table
    const origin = cassandraOrigin(entry)
    const errors = nosql.checkCassandraTable(entry)
    if (errors.length)
        return warnings.push(warning("config", "CASSANDRA_CONFIG", `Cassandra table "${name}" is not searched: ${errors.join("; ")}`, name))
    const client = cassandraClientFactory(entry.connection)
    try {
        await withTimeout(client.connect(), options.timeout, "connection")
        const max = options.maxCassandraRows
        let read = 0
        const pages = nosql.cassandraPages(client, entry, Math.min(1000, max))
        for (; ;) {
            const next = await withTimeout(pages.next(), options.timeout, "rows")
            if (next.done)
                break
            for (const fields of next.value)
                add(plainValue(fields), name, origin, { cassandra: name })
            read += next.value.length
            if (full())
                break
            if (read >= max) {
                warnings.push(warning("runtime", "CASSANDRA_TRUNCATED", `Cassandra table "${name}": only its first ${read} rows are searched (simpleSearchOptions.maxCassandraRows)`, name))
                break
            }
        }
    }
    catch (error) {
        warnings.push(warning("runtime", "CASSANDRA_ERROR", `Cassandra table "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        Promise.resolve(client.shutdown?.()).catch(() => { })
    }
}

let cassandraClientFactory = nosql.cassandraClient

// ---- MongoDB: the documents read and compared here

async function searchMongodb(entry, value, { add, full, warnings, options }) {
    const name = entry.name || `${entry.database}.${entry.collection}`
    const origin = mongodbOrigin(entry)
    const errors = nosql.checkMongoSource(entry)
    if (errors.length)
        return warnings.push(warning("config", "MONGODB_CONFIG", `MongoDB source "${name}" is not searched: ${errors.join("; ")}`, name))
    const client = nosql.mongoClient({ ...entry.connection, options: { serverSelectionTimeoutMS: options.timeout, ...(entry.connection.options || {}) } })
    try {
        await withTimeout(client.connect(), options.timeout, "connection")
        const max = options.maxMongoDocs
        let read = 0
        const pages = nosql.mongoPages(client, entry, Math.min(1000, max), { limit: max })
        for (; ;) {
            const next = await withTimeout(pages.next(), options.timeout, "documents")
            if (next.done)
                break
            for (const doc of next.value)
                add(plainValue(doc), name, origin, { mongodb: name })
            read += next.value.length
            if (full())
                break
        }
        if (read >= max && !full())
            warnings.push(warning("runtime", "MONGODB_TRUNCATED", `MongoDB source "${name}": only its first ${read} documents are searched (simpleSearchOptions.maxMongoDocs)`, name))
    }
    catch (error) {
        warnings.push(warning("runtime", "MONGODB_ERROR", `MongoDB source "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        client.close().catch(() => { })
    }
}

// ---- Elasticsearch / OpenSearch: the index searches

// A value for query_string: its reserved characters and its spaces escaped (one term: the words are the
// simple_query_string's)
const escapeQueryString = value => String(value).replace(/[+\-=&|><!(){}[\]^"~*?:\\/\s]/g, "\\$&")

async function searchElasticsearch(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.index
    const origin = searchOrigin(entry)
    const errors = nosql.checkSearchIndex(entry)
    if (errors.length)
        return warnings.push(warning("config", "ELASTICSEARCH_CONFIG", `Elasticsearch index "${name}" is not searched: ${errors.join("; ")}`, name))
    try {
        // the words of the value (full text, any case), or the value inside a word (*value*, on the text fields)
        const query = value
            ? nosql.searchQuery(entry, {
                bool: {
                    should: [
                        { simple_query_string: { query: String(value), fields: ["*"], default_operator: "and", lenient: true } },
                        { query_string: { query: "*" + escapeQueryString(value) + "*", fields: ["*"], lenient: true, analyze_wildcard: true } }
                    ],
                    minimum_should_match: 1
                }
            })
            : nosql.searchQuery(entry)
        const answer = await withTimeout(nosql.searchPost(entry, "/_search", { size: options.maxResults, query }, options.timeout), options.timeout, "search")
        const hits = answer.hits?.hits || []
        for (const hit of hits) {
            if (full())
                break
            add(plainValue(nosql.hitFields(hit)), name, origin, { elasticsearch: name })
        }
        if (hits.length >= options.maxResults)
            warnings.push(warning("runtime", "ELASTICSEARCH_TRUNCATED", `Elasticsearch index "${name}": only the first ${options.maxResults} documents found are searched (simpleSearchOptions.maxResults)`, name))
    }
    catch (error) {
        const status = error?.response?.status
        warnings.push(warning("runtime", "ELASTICSEARCH_ERROR", `Elasticsearch index "${name}" could not be searched (${status ? "HTTP " + status : errorText(error)})`, name))
    }
}

// ---- Kafka: the latest messages of the topic

let kafkaClientFactory = nosql.kafkaClient

async function searchKafka(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.topic
    const origin = kafkaOrigin(entry)
    const errors = nosql.checkKafkaTopic(entry)
    if (errors.length)
        return warnings.push(warning("config", "KAFKA_CONFIG", `Kafka topic "${name}" is not searched: ${errors.join("; ")}`, name))
    try {
        const kafka = kafkaClientFactory({ ...entry.connection, connectionTimeout: Math.min(options.timeout, entry.connection.connectionTimeout || 10000) }, { clientId: "query-engine-search" })
        // in their order; per key only the latest (a deleted key: none)
        const latest = new Map()
        const { complete, older } = await nosql.kafkaLatestMessages(kafka, entry.topic, options.maxKafkaMessages, (message, partition) => {
            const record = nosql.kafkaRecord(message, partition, entry)
            if (record.action == "truncate")
                return latest.clear()
            if (record.action == "skip")
                return
            const id = nosql.kafkaSourceId(record, partition, message.offset)
            latest.delete(id)
            if (record.action != "delete")
                latest.set(id, record.fields)
        }, { timeout: options.timeout })
        for (const fields of latest.values()) {
            if (full())
                break
            add(plainValue(fields), name, origin, { kafka: name })
        }
        if (!complete)
            warnings.push(warning("runtime", "KAFKA_TRUNCATED", `Kafka topic "${name}": not every message read in ${options.timeout} ms, only those read are searched (simpleSearchOptions.timeout)`, name))
        else if (older)
            warnings.push(warning("runtime", "KAFKA_TRUNCATED", `Kafka topic "${name}": only the latest ${options.maxKafkaMessages} messages of each partition are searched (simpleSearchOptions.maxKafkaMessages)`, name))
    }
    catch (error) {
        warnings.push(warning("runtime", "KAFKA_ERROR", `Kafka topic "${name}" could not be searched (${errorText(error)})`, name))
    }
}

const SEARCH = { sql: searchSql, redis: searchRedis, cassandra: searchCassandra, mongodb: searchMongodb, elasticsearch: searchElasticsearch, kafka: searchKafka }
const LABEL = { sql: "SQL tables", redis: "Redis sources", cassandra: "Cassandra tables", mongodb: "MongoDB sources", elasticsearch: "Elasticsearch indices", kafka: "Kafka topics" }
const ONE = { sql: "SQL table", redis: "Redis source", cassandra: "Cassandra table", mongodb: "MongoDB source", elasticsearch: "Elasticsearch index", kafka: "Kafka topic" }

// The searches of a connector: one per table / source (simpleSearch: false left out)
function searches(connector, value, context) {
    return entriesOf(connector).filter(entry => entry.simpleSearch !== false).map(entry => SEARCH[connector](entry, value, context))
}

// What the configuration leaves out: the connector off (with sources), a table / source with simpleSearch: false
function configWarnings(connector, enabled) {
    const entries = entriesOf(connector)
    const prefix = connector.toUpperCase()
    if (!enabled)
        return entries.length ? [warning("config", prefix + "_DISABLED", `${LABEL[connector]} are not searched (simpleSearchOptions.${connector} = ${["cassandra", "mongodb", "kafka"].includes(connector) ? "false, the default" : "false"})`)] : []
    return entries.filter(entry => entry.simpleSearch === false)
        .map(entry => {
            const name = entry.name || entry.table || entry.match || entry.stream || entry.collection || entry.index || entry.topic
            return warning("config", prefix + "_EXCLUDED", `${ONE[connector]} "${name}" is not searched (simpleSearch: false)`, name)
        })
}

module.exports = {
    CONNECTORS: Object.keys(SEARCH), searches, configWarnings, entriesOf, withTimeout,
    // tests: another Cassandra client (none: the real one again)
    setCassandraClientFactory: (factory = nosql.cassandraClient) => { cassandraClientFactory = factory },
    // tests: another Kafka client
    setKafkaClientFactory: (factory = nosql.kafkaClient) => { kafkaClientFactory = factory }
}
