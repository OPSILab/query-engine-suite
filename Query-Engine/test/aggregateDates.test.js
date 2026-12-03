// Date filters in the aggregations of the Advanced search (service.aggregateQuery, dateFilter.mongoDateCondition):
// MongoDB checks the dates of the documents found, so a count, the distinct values, the statistics and a pipeline
// count exactly the documents the list of documents returns (checked here, by dateFilter.documentMatches): every
// form of date of the data (BSON Date, YYYY-MM-DD, with a time, Z, offsets with or without colon, without zone: the
// time zone of the Query-Engine, here Europe/Rome), arrays and arrays inside arrays, both bounds on the same value, the
// rows of a JSON file, every kind of bound. On a real MongoDB (helpers/db.js).
process.env.TZ = "Europe/Rome"
const { stub, load, resetConfig, config } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const doc = (name, fields) => ({ source: "https://api.example.org/dates", name, ...fields })
const DOCS = [
    doc("date-only", { created: "2026-11-16" }),
    doc("utc", { created: "2026-11-16T23:30:00Z" }),
    doc("utc-lower-z", { created: "2026-11-17T00:30:00z" }),
    doc("fraction", { created: "2026-11-15T23:59:59.999Z" }),
    doc("micro", { created: "2026-11-16T00:00:00.000001Z" }),
    doc("offset", { created: "2026-11-17T00:30:00+02:00" }),            // 2026-11-16T22:30Z
    doc("offset-no-colon", { created: "2026-11-16T01:30:00+0200" }),    // 2026-11-15T23:30Z
    doc("local", { created: "2026-11-16T00:30:00" }),                   // Rome: 2026-11-15T23:30Z
    doc("local-space", { created: "2026-11-17 00:30" }),                // Rome: 2026-11-16T23:30Z
    doc("bson", { created: new Date("2026-11-16T12:00:00Z") }),
    doc("bson-before", { created: new Date("2026-11-15T23:59:59Z") }),
    doc("not-a-date", { created: "16/11/2026" }),
    doc("number", { created: 20261116 }),
    doc("next-day", { created: "2026-11-17T10:00:00Z" }),
    doc("two-days-after", { created: "2026-11-18" }),
    doc("day-before", { created: "2026-11-15" }),
    doc("array", { data: [{ created: "2026-11-10" }, { created: "2026-11-16T08:00:00Z" }] }),
    // both bounds on the same value: one before the 16th, one after it, none on it
    doc("array-around", { data: [{ created: "2026-11-14" }, { created: "2026-11-18" }] }),
    doc("nested-arrays", { data: [[{ created: "2026-11-16T09:00:00Z" }], [[{ created: "2026-11-01" }]]] }),
    doc("array-of-dates", { data: { created: ["2026-11-01", "2026-11-16T10:00:00Z"] } }),
    doc("json-rows", { json: [{ created: "2026-11-16T11:00:00Z" }, { created: "2026-10-01" }] }),
    doc("json-top", { created: "2026-11-16T13:00:00Z", json: [{ created: "2026-01-01" }] })
]

let server, baseUrl
before(async () => {
    await db.setup(__filename)
    const collections = load("api/services/collections.js")
    await collections.collectionModel("api").collection.insertMany(DOCS.map(d => ({ ...d })))
    const app = express()
    app.use(express.json())
    app.use("/api", load("api/routes/router.js"))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    baseUrl = `http://127.0.0.1:${server.address().port}/api`
})
after(async () => {
    server?.close()
    await db.teardown()
})
beforeEach(() => {
    resetConfig()
    console.debug = () => { }
    config.authConfig.disableAuth = true
    config.queryOptions.advancedSearchPipeline = true // the pipeline too, without authentication
})

async function search(mongoQuery, body = {}, format) {
    const res = await fetch(`${baseUrl}/query${format ? "?format=" + format : ""}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", visibility: "public" },
        body: JSON.stringify({ mongoQuery, collections: ["api"], ...body })
    })
    const header = res.headers.get("x-query-warnings")
    assert.equal(res.status, 200, await res.clone().text())
    return { body: await res.json(), warnings: header ? JSON.parse(decodeURIComponent(header)) : [] }
}

// The names of the documents found: by the list of documents (exact), and by count / distinct / stats / pipeline
async function compare(key, range, format) {
    const filter = { [key]: JSON.stringify(range) } // as the frontend sends a Date filter
    const listed = (await search(filter, {}, format)).body.map(d => d.name).sort()
    const count = await search(filter, { aggregate: { type: "count" } }, format)
    const distinct = await search(filter, { aggregate: { type: "distinct", field: "name", sort: "value", limit: 1000 } }, format)
    const stats = await search(filter, { aggregate: { type: "stats", by: ["name"], limit: 1000 } }, format)
    const pipeline = await search(filter, { aggregate: { type: "pipeline", stages: [{ $project: { _id: 0, name: 1 } }] } }, format)
    for (const answer of [count, distinct, stats, pipeline])
        assert.deepEqual(answer.warnings, [], JSON.stringify(answer.warnings))
    assert.equal(count.body.total, listed.length, `${key} ${JSON.stringify(range)}: count`)
    assert.deepEqual(distinct.body.values.map(v => v.value), listed, `${key} ${JSON.stringify(range)}: distinct`)
    assert.deepEqual(stats.body.groups.map(g => g.name).sort(), listed, `${key} ${JSON.stringify(range)}: stats`)
    assert.deepEqual(pipeline.body.results.map(r => r.name).sort(), listed, `${key} ${JSON.stringify(range)}: pipeline`)
    return listed
}

describe("date filters in the aggregations: the documents of the list of documents", () => {
    test("one day (UTC): every form of date, the days around left out", async () => {
        const listed = await compare("created", { $gte: "2026-11-16T00:00:00.000Z", $lt: "2026-11-17T00:00:00.000Z" })
        assert.deepEqual(listed, ["bson", "date-only", "json-top", "local-space", "micro", "offset", "utc"].sort())
    })

    test("one day of the time zone of the browser (+01:00), only a start, only an end, $gt / $lte", async () => {
        await compare("created", { $gte: "2026-11-15T23:00:00.000Z", $lt: "2026-11-16T23:00:00.000Z" })
        await compare("created", { $gte: "2026-11-16T12:00:00.000Z" })
        await compare("created", { $lt: "2026-11-16T00:00:00.000Z" })
        await compare("created", { $gt: "2026-11-16T12:00:00.000Z", $lte: "2026-11-17T00:30:00.000Z" })
        await compare("created", { $gte: "2026-11-16" })
    })

    test("arrays, arrays inside arrays, arrays of dates: one value in the range, both bounds on it", async () => {
        // arrays inside arrays: MongoDB does not look into them for data.created, neither in the list of documents
        // nor here (the same $match): not found, the same in both
        const listed = await compare("data.created", { $gte: "2026-11-16T00:00:00.000Z", $lt: "2026-11-17T00:00:00.000Z" })
        assert.deepEqual(listed, ["array", "array-of-dates"])
        assert.deepEqual(await compare("data.created", { $gte: "2026-11-15T00:00:00.000Z", $lt: "2026-11-17T00:00:00.000Z" }), ["array", "array-of-dates"])
        assert.ok((await compare("data.created", { $gte: "2026-11-10T00:00:00.000Z", $lt: "2026-11-30T00:00:00.000Z" })).includes("array-around"))
    })

    test("JSON file type: the field at the top level or in the rows", async () => {
        const listed = await compare("created", { $gte: "2026-11-16T00:00:00.000Z", $lt: "2026-11-17T00:00:00.000Z" }, "JSON")
        assert.ok(listed.includes("json-rows") && listed.includes("json-top"), listed.join())
    })

    test("with another filter, and two date filters", async () => {
        const range = JSON.stringify({ $gte: "2026-11-16T00:00:00.000Z", $lt: "2026-11-17T00:00:00.000Z" })
        const filter = { created: range, name: "utc" }
        assert.equal((await search(filter, { aggregate: { type: "count" } })).body.total, 1)
        const two = { created: range, "data.created": range }
        assert.equal((await search(two, { aggregate: { type: "count" } })).body.total, (await search(two)).body.length)
    })
})
