// inputConnectors/postgresConnector.js with queryOptions.SQLQuery false (e.g. the demo, without PostgreSQL): no
// connection is opened, and the SQL query answers 400 instead of waiting for (or crashing on) a missing client.
const { stub, load, config } = require("./helpers/env")
const { test } = require("node:test")
const assert = require("node:assert/strict")

stub("inputConnectors/minioConnector.js", {})

test("SQLQuery false: no PostgreSQL connection; the SQL query refused (400)", async () => {
    config.queryOptions.SQLQuery = false
    let connected = false
    const pg = require("pg")
    const originalConnect = pg.Client.prototype.connect
    pg.Client.prototype.connect = function (...args) { connected = true; return originalConnect.apply(this, args) }
    try {
        const getReaderClient = load("inputConnectors/postgresConnector.js")
        assert.equal(process.postgreInit, "done")
        assert.equal(getReaderClient(), undefined)
        const service = load("api/services/service.js")
        const answer = {}
        const response = { status: code => { answer.status = code; return response }, send: body => { answer.body = body }, json: body => { answer.body = body } }
        await service.querySQL(response, "SELECT 1")
        assert.deepEqual(answer, { status: 400, body: "SQL queries are disabled (queryOptions.SQLQuery = false)" })
        assert.equal(connected, false)
    }
    finally {
        pg.Client.prototype.connect = originalConnect
    }
})
