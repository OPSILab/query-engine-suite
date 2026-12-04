// Advanced search: the other filters of the form (number range, one of, not equal, contains, starts with, missing:
// MongoDB operators sent as JSON text, as the frontend does), at least one filter (body.match "any"), filters on the
// same element of an array (body.sameElement), statistics by period of a date field, stdDev / distinct measures, the
// fields of the documents (aggregate "fields") and a random sample (aggregate "sample"). On a real MongoDB.
process.env.TZ = "Europe/Rome"
const { stub, load, config, resetConfig } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const api = (name, fields) => ({ source: "https://api.example.org/logs", name, ...fields })
const DOCS = {
    api: [
        api("a", { value: 5, geo: "IT", code: "200", created: "2026-11-16T10:00:00Z", data: [{ status: "error", code: 500 }, { status: "ok", code: 200 }] }),
        api("b", { value: 15, geo: "FR", code: 404, created: "2026-11-16T23:30:00Z", data: [{ status: "error", code: 404 }, { status: "ok", code: 500 }] }),
        api("c", { value: 25, geo: "it", created: "2026-11-17", tags: ["x", "y"] }),
        api("d", { value: "30", geo: "DE", created: new Date("2026-12-01T08:00:00Z") }),
        api("e", { value: 7, geo: "Italia", created: "not a date", json: [{ city: "Rome", n: 1 }, { city: "Milan", n: 2 }] })
    ],
    orion: [
        { source: "EUROSTAT", survey: "S", geo: "IT", value: 10, created: "2026-11-16T12:00:00Z" },
        { source: "EUROSTAT", survey: "S", geo: "DE", value: 20, created: "2026-11-20T12:00:00Z" }
    ]
}

let server, baseUrl
before(async () => {
    await db.setup(__filename)
    const collections = load("api/services/collections.js")
    for (const [c, docs] of Object.entries(DOCS))
        await collections.collectionModel(c).collection.insertMany(docs.map(d => ({ ...d })))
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
})

// the filters as the frontend sends them: operators as JSON text
const json = value => JSON.stringify(value)
async function search(mongoQuery, body = {}, { collections = ["api"], format } = {}) {
    const res = await fetch(`${baseUrl}/query${format ? "?format=" + format : ""}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", visibility: "public" },
        body: JSON.stringify({ mongoQuery, collections, ...body })
    })
    const header = res.headers.get("x-query-warnings")
    return { status: res.status, body: res.status == 200 ? await res.json() : await res.text(), warnings: header ? JSON.parse(decodeURIComponent(header)) : [] }
}
const names = answer => (Array.isArray(answer.body) ? answer.body : answer.body.results).map(d => d.name).sort()

describe("the filters of the form", () => {
    test("number range, one of (text and numbers), not equal, contains / starts with (any case), missing", async () => {
        assert.deepEqual(names(await search({ value: json({ $gte: 6, $lte: 20 }) })), ["b", "e"])
        assert.deepEqual(names(await search({ code: json({ $in: ["404", 404, "200", 200] }) })), ["a", "b"])
        assert.deepEqual(names(await search({ geo: json({ $nin: ["IT", "FR"] }) })), ["c", "d", "e"])
        assert.deepEqual(names(await search({ geo: json({ $regex: "it", $options: "i" }) })), ["a", "c", "e"])
        assert.deepEqual(names(await search({ geo: json({ $regex: "^it", $options: "i" }) })), ["a", "c", "e"])
        assert.deepEqual(names(await search({ geo: json({ $regex: "^it$", $options: "i" }) })), ["a", "c"])
        assert.deepEqual(names(await search({ tags: json({ $exists: false }) })), ["a", "b", "d", "e"])
    })
})

describe("an empty line of the form", () => {
    test("a filter without a key ({ \"\": \"\" }) is no filter: everything found, in the aggregations too", async () => {
        assert.deepEqual(names(await search({ "": "" })), ["a", "b", "c", "d", "e"])
        assert.deepEqual(names(await search({ "": "", geo: "FR" })), ["b"])
        assert.equal((await search({ "": "" }, { aggregate: { type: "count" } })).body.total, 5)
    })
})

describe("at least one filter (match any)", () => {
    test("one or the other; every filter by default", async () => {
        const filters = { geo: "FR", value: json({ $gte: 20 }) }
        assert.deepEqual(names(await search(filters)), [])
        assert.deepEqual(names(await search(filters, { match: "any" })), ["b", "c"])
        assert.deepEqual(names(await search(filters, { match: "all" })), [])
    })

    test("with a date filter: exact, by MongoDB; in the aggregations too", async () => {
        const filters = { geo: "DE", created: json({ $gte: "2026-11-16T00:00:00.000Z", $lt: "2026-11-17T00:00:00.000Z" }) }
        assert.deepEqual(names(await search(filters, { match: "any" })), ["a", "b", "d"])
        const count = await search(filters, { match: "any", aggregate: { type: "count" } }, { collections: ["api", "orion"] })
        assert.equal(count.body.total, 5) // api a, b, d; orion IT (16th), DE
        assert.deepEqual(count.warnings, [])
    })

    test("with the JSON file type: each filter at the top level or in the rows", async () => {
        assert.deepEqual(names(await search({ city: "Milan", geo: "FR" }, { match: "any" }, { format: "JSON" })), ["b", "e"])
    })

    test("a date filter with an index in its path: 400; a bad match: 400", async () => {
        assert.equal((await search({ geo: "IT", "data.0.created": json({ $gte: "2026-11-16" }) }, { match: "any" })).status, 400)
        assert.equal((await search({ geo: "IT" }, { match: "some" })).status, 400)
    })
})

describe("on the same element of an array (sameElement)", () => {
    test("status and code of the same element of data, not of two", async () => {
        const filters = { "data.status": "error", "data.code": "500" }
        assert.deepEqual(names(await search(filters)), ["a", "b"]) // b: error 404, ok 500
        assert.deepEqual(names(await search(filters, { sameElement: "data" })), ["a"])
        assert.deepEqual(names(await search({ ...filters, geo: "IT" }, { sameElement: "data" })), ["a"])
        assert.equal((await search(filters, { sameElement: "data", aggregate: { type: "count" } })).body.total, 1)
        // with match any: the element is one condition
        assert.deepEqual(names(await search({ ...filters, geo: "DE" }, { sameElement: "data", match: "any" })), ["a", "d"])
    })

    test("not with GeoJSON; a bad path: 400", async () => {
        assert.equal((await search({ "data.status": "error" }, { sameElement: "data" }, { format: "GeoJSON" })).status, 400)
        assert.equal((await search({ "data.status": "error" }, { sameElement: "$data" })).status, 400)
    })
})

describe("statistics: by period of a date field, stdDev and distinct", () => {
    const stats = (aggregate, collections = ["api", "orion"]) => search({}, { aggregate: { type: "stats", ...aggregate } }, { collections })

    test("by day in UTC and in a time zone; by month, week, year; not a date: null", async () => {
        const byDay = await stats({ by: ["created:day"], sort: { by: "created:day", order: "asc" } })
        assert.deepEqual(byDay.body.groups.map(g => [g["created:day"], g.count]),
            [[null, 1], ["2026-11-16", 3], ["2026-11-17", 1], ["2026-11-20", 1], ["2026-12-01", 1]])
        assert.deepEqual(byDay.body.by, ["created:day"])
        // 23:30Z of the 16th is the 17th in Rome; 2026-11-17 (no time) is UTC midnight, the 17th at 01:00 in Rome
        const rome = await stats({ by: [{ field: "created", period: "day" }], timezone: "Europe/Rome", sort: { by: "created:day", order: "asc" } })
        assert.deepEqual(rome.body.groups.map(g => [g["created:day"], g.count]),
            [[null, 1], ["2026-11-16", 2], ["2026-11-17", 2], ["2026-11-20", 1], ["2026-12-01", 1]])
        assert.deepEqual((await stats({ by: ["created:month"], sort: { by: "created:month" } })).body.groups.map(g => [g["created:month"], g.count]),
            [[null, 1], ["2026-11", 5], ["2026-12", 1]])
        assert.deepEqual((await stats({ by: ["created:week"], sort: { by: "created:week" } })).body.groups.map(g => g["created:week"]),
            [null, "2026-W47", "2026-W49"])
        // count 2: DE (api d, orion) and IT (api a, orion); same count: by the values of `by`
        assert.deepEqual((await stats({ by: ["created:year", "geo"], limit: 1 })).body.groups[0], { "created:year": "2026", geo: "DE", count: 2 })
    })

    test("stdDev (population) and distinct, merged across collections", async () => {
        const { body } = await stats({ measures: [{ op: "stdDev", field: "value" }, { op: "distinct", field: "geo" }, { op: "avg", field: "value" }] })
        // numbers: 5, 15, 25, 7 (api; "30" is text), 10, 20 (orion)
        const numbers = [5, 15, 25, 7, 10, 20]
        const mean = numbers.reduce((a, b) => a + b) / numbers.length
        const std = Math.sqrt(numbers.reduce((a, b) => a + (b - mean) ** 2, 0) / numbers.length)
        assert.equal(body.groups.length, 1)
        assert.ok(Math.abs(body.groups[0]["stdDev(value)"] - std) < 1e-9)
        assert.equal(body.groups[0]["distinct(geo)"], 5) // IT, FR, it, DE, Italia (IT and DE of orion again)
        assert.deepEqual(body.measures, ["count", "stdDev(value)", "distinct(geo)", "avg(value)"])
        const sorted = await stats({ by: ["source"], measures: [{ op: "distinct", field: "geo" }], sort: { by: "distinct(geo)", order: "desc" } })
        assert.deepEqual(sorted.body.groups.map(g => [g.source, g["distinct(geo)"]]), [["https://api.example.org/logs", 5], ["EUROSTAT", 2]])
    })

    test("a bad period or time zone: 400", async () => {
        assert.equal((await stats({ by: [{ field: "created", period: "hour" }] })).status, 400)
        assert.equal((await stats({ by: ["created:day"], timezone: "Mars/Olympus" })).status, 400)
    })
})

describe("the fields of the documents", () => {
    test("paths with how many documents and their types, through arrays and objects", async () => {
        const { body } = await search({}, { aggregate: { type: "fields" } })
        const field = path => body.fields.find(f => f.path == path)
        assert.equal(body.documents, 5)
        assert.equal(body.sampled, false)
        assert.deepEqual(field("name"), { path: "name", count: 5, types: { string: 5 } })
        assert.deepEqual(field("value"), { path: "value", count: 5, types: { number: 4, string: 1 } })
        assert.deepEqual(field("created").types, { string: 4, date: 1 })
        assert.deepEqual(field("data"), { path: "data", count: 2, types: { array: 2 } })
        assert.deepEqual(field("data.code"), { path: "data.code", count: 2, types: { number: 2 } })
        assert.deepEqual(field("json.city"), { path: "json.city", count: 1, types: { string: 1 } })
        assert.equal(field("tags").count, 1)
        assert.equal(body.fields[0].count, 5)
    })

    test("of the documents found only; at most `documents` per collection (sampled); limit", async () => {
        assert.deepEqual((await search({ geo: "FR" }, { aggregate: { type: "fields" } })).body.fields.find(f => f.path == "data.status").count, 1)
        const few = await search({}, { aggregate: { type: "fields", documents: 2, limit: 3 } }, { collections: ["api", "orion"] })
        assert.equal(few.body.documents, 4)
        assert.equal(few.body.sampled, true)
        assert.equal(few.body.fields.length, 3)
        assert.equal(few.body.hasMore, true)
        assert.equal((await search({}, { aggregate: { type: "fields", documents: 0 } })).status, 400)
    })
})

describe("a random sample", () => {
    test("size documents of those found, from every collection, with _collection", async () => {
        const { body } = await search({ geo: json({ $in: ["IT", "DE"] }) }, { aggregate: { type: "sample", size: 3 } }, { collections: ["api", "orion"] })
        assert.equal(body.type, "sample")
        assert.equal(body.results.length, 3)
        for (const row of body.results)
            assert.ok(["IT", "DE"].includes(row.geo) && ["api", "orion"].includes(row._collection))
        const all = await search({}, { aggregate: { type: "sample", size: 100 } }, { collections: ["api", "orion"] })
        assert.equal(all.body.results.length, 7)
        assert.equal((await search({}, { aggregate: { type: "sample", size: 0 } })).status, 400)
    })
})
