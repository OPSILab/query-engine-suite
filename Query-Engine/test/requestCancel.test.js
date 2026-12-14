// The cancel of a request (api/services/requestCancel.js): when the client goes away before the answer (the Cancel
// of the frontend), its MongoDB queries are killed (killOp, by their comment: MongoDB 4.4 too), no other starts, its
// PostgreSQL query is cancelled. Real MongoDB (helpers/db.js) and PostgreSQL (PG_TEST_URL, skipped without it).
const { stub, load, config, resetConfig } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")
const http = require("http")
const { Client } = require("pg")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const PG_URL = process.env.PG_TEST_URL || "postgres://postgres:postgres@127.0.0.1:5435/postgres"

let requestCancel, guards, collectionModel, service, server, base
const outcomes = []

before(async () => {
    await db.setup(__filename)
    requestCancel = load("api/services/requestCancel.js")
    guards = load("api/services/queryGuards.js")
    collectionModel = load("api/services/collections.js").collectionModel
    service = load("api/services/service.js")
    await collectionModel("api").collection.insertMany(Array.from({ length: 30 }, (_, i) => ({ name: "Item " + i, i })))
    // routes that run a slow query (100 ms per document: 3 s) the way the services do, with timeLimit()
    const slow = { $where: "sleep(100) || true" }
    // $where is not allowed in an aggregation: $function (MongoDB 4.4 and later)
    const slowStage = { $expr: { $function: { body: "function () { sleep(100); return true }", args: [], lang: "js" } } }
    const run = query => async (req, res) => {
        const started = Date.now()
        try {
            const result = await query()
            outcomes.push({ ok: true, ms: Date.now() - started })
            res.send({ result })
        }
        catch (error) {
            outcomes.push({ ok: false, cancelled: requestCancel.isCancelError(error), status: guards.httpStatus(error), ms: Date.now() - started })
            if (!requestCancel.isCancelError(error))
                res.status(500).send(error.message)
        }
    }
    const app = express()
    app.use(requestCancel.middleware)
    app.get("/find", run(() => collectionModel("api").find(slow, null, guards.timeLimit()).lean()))
    app.get("/count", run(() => collectionModel("api").countDocuments(slowStage, guards.timeLimit())))
    app.get("/aggregate", run(() => collectionModel("api").aggregate([{ $match: slowStage }, { $count: "n" }]).option(guards.timeLimit())))
    // several queries one after the other: the second one never starts
    app.get("/two", run(async () => {
        await collectionModel("api").find(slow, null, guards.timeLimit()).lean()
        outcomes.push({ second: true })
        return collectionModel("api").find({}, null, guards.timeLimit()).lean()
    }))
    app.get("/fast", run(() => collectionModel("api").find({ i: { $lt: 3 } }, null, guards.timeLimit()).lean()))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    base = `http://127.0.0.1:${server.address().port}`
})
after(async () => {
    server?.close()
    await db.teardown()
})
beforeEach(() => {
    resetConfig()
    outcomes.length = 0
})

// a request given up by its client after `ms`
function giveUp(path, ms = 300) {
    const req = http.get(base + path)
    req.on("error", () => { })
    setTimeout(() => req.destroy(), ms)
}
const get = path => new Promise((resolve, reject) => http.get(base + path, res => {
    let text = ""
    res.on("data", c => { text += c })
    res.on("end", () => resolve({ status: res.statusCode, body: text }))
}).on("error", reject))
const waitFor = async (check, ms = 5000) => {
    const end = Date.now() + ms
    while (!check() && Date.now() < end)
        await new Promise(resolve => setTimeout(resolve, 50))
}
const left = async () => (await collectionModel("api").db.db.client.db("admin").aggregate([
    { $currentOp: { allUsers: true } }, { $match: { "command.comment": { $regex: "^" + requestCancel.PREFIX } } }
]).toArray()).length

describe("timeLimit and httpStatus", () => {
    test("outside a request: only maxTimeMS, as before", () => {
        assert.deepEqual(guards.timeLimit(), { maxTimeMS: 900000 })
        assert.equal(requestCancel.comment(), undefined)
        assert.equal(requestCancel.signal(), undefined)
        assert.equal(requestCancel.cancelled(), false)
    })

    test("in a request: its comment; cancelled: no query starts (499)", () => {
        const controller = new AbortController()
        requestCancel._storage.run({ id: "abc", controller, onAbort: new Set() }, () => {
            assert.deepEqual(guards.timeLimit(), { maxTimeMS: 900000, comment: "qe-request:abc" })
            controller.abort()
            assert.throws(() => guards.timeLimit(), error => error.cancelled && guards.httpStatus(error) == 499)
            assert.equal(guards.httpStatus({ code: 11601 }), 499) // a killed operation of this request
        })
        assert.equal(guards.httpStatus({ code: 11601 }), 500) // outside a cancelled request: an error as any other
    })
})

describe("MongoDB queries of a request whose client goes away", () => {
    for (const path of ["/find", "/count", "/aggregate"])
        test(`${path}: killed on the server, not left running`, async () => {
            giveUp(path)
            await waitFor(() => outcomes.length)
            assert.equal(outcomes.length, 1)
            assert.equal(outcomes[0].cancelled, true, JSON.stringify(outcomes))
            assert.equal(outcomes[0].status, 499)
            assert.ok(outcomes[0].ms < 2000, `stopped after ${outcomes[0].ms} ms (the query takes 3 s)`)
            assert.equal(await left(), 0)
        })

    test("the next query of the request does not start", async () => {
        giveUp("/two")
        await waitFor(() => outcomes.some(o => o.ok === false))
        assert.deepEqual(outcomes.filter(o => o.second), [])
        assert.equal(outcomes.find(o => o.ok === false).cancelled, true)
    })

    test("a request answered normally is not touched", async () => {
        const answer = await get("/fast")
        assert.equal(answer.status, 200)
        assert.equal(JSON.parse(answer.body).result.length, 3)
        assert.deepEqual(outcomes.map(o => o.ok), [true])
    })
})

describe("PostgreSQL query of a cancelled request", () => {
    let pg, available = true
    before(async () => {
        pg = new Client({ connectionString: PG_URL, connectionTimeoutMillis: 3000 })
        try {
            await pg.connect()
        }
        catch {
            available = false
        }
    })
    after(async () => { if (available) await pg.end() })
    const sleepQuery = callback => new (require("pg").Query)("SELECT pg_sleep(3)", undefined, callback)

    test("running: cancelled on the server (pg_cancel_backend); queued: taken out of the queue", async t => {
        if (!available)
            return t.skip("no PostgreSQL for the tests (npm run test:db, or PG_TEST_URL)")
        const results = []
        const running = sleepQuery(error => results.push(["running", error?.code]))
        const queued = sleepQuery(error => results.push(["queued", error?.code]))
        const started = Date.now()
        pg.query(running)
        pg.query(queued)
        await new Promise(resolve => setTimeout(resolve, 300))
        assert.equal(await service._cancelSql(pg, queued, { connectionString: PG_URL }), "dequeued")
        assert.equal(await service._cancelSql(pg, running, { connectionString: PG_URL }), "cancelled")
        await waitFor(() => results.length)
        assert.deepEqual(results, [["running", "57014"]]) // query_canceled; the queued one never ran
        assert.ok(Date.now() - started < 2000)
        assert.equal((await pg.query("SELECT 1 AS one")).rows[0].one, 1) // the client goes on
    })
})
