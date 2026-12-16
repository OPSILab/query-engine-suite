// Simple search on the tables of the sql connector that are not SQL (utils/tableSources.js): their rows read, at most
// simpleSearchOptions.maxTableRows, and given to the comparison like those of Cassandra. A Google sheet of a fake API.
const { load, config, resetConfig } = require("./helpers/env")
const { test, before, after } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const fs = require("fs")
const path = require("path")
// the tests of a table of a plugin (plugins/<id>): skipped without it
const needs = id => ({ skip: !fs.existsSync(path.join(__dirname, "..", "plugins", id, "index.js")) && `needs the plugin ${id}` })

let server, databases
const values = [["name", "city"], ...Array.from({ length: 5 }, (_, i) => [`row ${i}`, i % 2 ? "Rome" : "Milan"])]
before(async () => {
    server = http.createServer((req, res) => { res.setHeader("Content-Type", "application/json"); res.end(JSON.stringify({ values })) })
    await new Promise(r => server.listen(0, "127.0.0.1", r))
    databases = load("api/services/simpleSearchDatabases.js")
})
after(() => { server.close(); resetConfig() })

async function search(options) {
    const found = [], warnings = []
    const context = { add: (record, name, origin, extra) => found.push({ record, name, origin, extra }), full: () => false, warnings, options: { timeout: 5000, maxResults: 1000, maxTableRows: 10000, ...options } }
    await Promise.all(databases.searches("sql", "Rome", context))
    return { found, warnings }
}

test("the rows of a Google sheet, with the origin of the table; at most maxTableRows, with a warning", needs("googlesheets"), async () => {
    config.sqlConnectorConfig.tables = [{ name: "Cities", client: "googlesheets", connection: { host: `http://127.0.0.1:${server.address().port}`, database: "abc", apiKey: "k" }, table: "Sheet1" }]
    const all = await search({})
    assert.equal(all.found.length, 5)
    assert.deepEqual(all.found[0], { record: { name: "row 0", city: "Milan" }, name: "Cities", origin: "googlesheets:///abc/Sheet1", extra: { sql: "Cities" } })
    assert.deepEqual(all.warnings, [])
    const some = await search({ maxTableRows: 3 })
    assert.equal(some.found.length, 3)
    assert.deepEqual(some.warnings.map(w => w.code), ["SQL_TRUNCATED"])
})

test("a table that is not SQL with a query: a configuration warning", needs("iceberg"), async () => {
    config.sqlConnectorConfig.tables = [{ name: "Bad", client: "iceberg", connection: { host: "m", database: "b" }, query: "SELECT 1" }]
    const { found, warnings } = await search({})
    assert.equal(found.length, 0)
    assert.deepEqual(warnings.map(w => w.code), ["SQL_CONFIG"])
})

test("Prometheus: the points of the last range, a row each, with the origin of the query", needs("prometheus"), async () => {
    const prometheus = http.createServer((req, res) => {
        res.setHeader("Content-Type", "application/json")
        res.end(JSON.stringify({ status: "success", data: { resultType: "matrix", result: [{ metric: { job: "api", city: "Rome" }, values: [[1797400000, "3"], [1797400060, "4"]] }, { metric: { job: "db", city: "Milan" }, values: [[1797400000, "1"]] }] } }))
    })
    await new Promise(r => prometheus.listen(0, "127.0.0.1", r))
    try {
        config.sqlConnectorConfig.tables = [{ name: "Requests", client: "prometheus", connection: { host: "127.0.0.1", port: prometheus.address().port }, query: "requests", range: "1h" }]
        const { found, warnings } = await search({})
        assert.deepEqual(warnings, [])
        assert.equal(found.length, 3)
        assert.deepEqual(found[0], { record: { job: "api", city: "Rome", timestamp: new Date(1797400000 * 1000), value: 3 }, name: "Requests", origin: `prometheus://127.0.0.1:${prometheus.address().port}/query/Requests`, extra: { sql: "Requests" } })
    }
    finally {
        prometheus.close()
    }
})
