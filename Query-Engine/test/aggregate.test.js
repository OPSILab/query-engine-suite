// Advanced search beyond the list of documents (services/aggregate.js, service.aggregateQuery): body.sort, and
// body.aggregate count / distinct / stats / pipeline, through the real router on a real MongoDB (helpers/db.js), with
// the same search, file types, visibility and collections as the list of documents. Then the checks alone.
const { stub, load, config, resetConfig } = require("./helpers/env")
const db = require("./helpers/db")
const { publicKey, makeToken } = require("./helpers/jwt")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const PREFIX = "anna@demetrix.it/data model mapper"
const datapoint = (geo, time, value, survey = "NAMA") => ({ source: "EUROSTAT", fromUrl: "https://eurostat/" + survey, survey, dimensions: { geo, time }, value })
const DOCS = {
    orion: [
        datapoint("IT", "2020", 10), datapoint("IT", "2021", 20), datapoint("IT", "2022", "n/a"),
        datapoint("FR", "2020", 5), datapoint("FR", "2021", 7),
        datapoint("DE", "2020", 1, "OTHER"),
        { ...datapoint("ES", "2020", 3), tags: ["a", "b"], created: "2024-05-10T10:00:00Z" }
    ],
    api: [
        { source: "https://api.example.org/items", name: "Item 1", kind: "item", n: 1, tags: ["b", "c"], created: "2024-05-11" },
        { source: "https://api.example.org/items", name: "Item 2", kind: "item", n: 2, tags: ["c"] },
        { source: "https://api.example.org/items", name: "Item 3", kind: "other", n: 3 }
    ],
    minio: [
        { name: PREFIX + "/mine.json", record: { bucketName: "pilot" }, kind: "item", n: 100 },
        { name: "public-a.json", record: { bucketName: "public-data" }, kind: "item", n: 4 }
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
    Object.assign(config.authConfig, { disableAuth: true, clientId: "query-engine", publicKey, userInfoEndpoint: "", introspect: false })
})

// as the frontend sends it (see advancedSearch.test.js), with body.aggregate / body.sort
async function search(mongoQuery, { body = {}, collections = ["orion"], format, visibility = "public", token, query = {} } = {}) {
    const params = new URLSearchParams({ ...(format ? { format } : {}), ...query })
    const res = await fetch(`${baseUrl}/query?${params}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", visibility, ...(token ? { Authorization: "Bearer " + token } : {}) },
        body: JSON.stringify({ mongoQuery, collections, ...body })
    })
    const header = res.headers.get("x-query-warnings")
    return { status: res.status, body: res.status == 200 ? await res.json() : await res.text(), warnings: header ? JSON.parse(decodeURIComponent(header)) : [] }
}
const aggregate = (mongoQuery, aggregation, options = {}) => search(mongoQuery, { ...options, body: { aggregate: aggregation } })

describe("sort (the list of documents)", () => {
    test("by a field, then by _id; also descending; with pages", async () => {
        const values = r => r.body.map(d => d.dimensions.time + d.dimensions.geo)
        assert.deepEqual(values(await search({ survey: "NAMA" }, { body: { sort: [{ field: "dimensions.time", order: "desc" }, { field: "dimensions.geo" }] } })),
            ["2022IT", "2021FR", "2021IT", "2020ES", "2020FR", "2020IT"])
        assert.deepEqual(values(await search({ survey: "NAMA" }, { body: { sort: { "dimensions.geo": 1, "dimensions.time": -1 } } })),
            ["2020ES", "2021FR", "2020FR", "2022IT", "2021IT", "2020IT"])
        const page = skip => search({ survey: "NAMA" }, { body: { sort: [{ field: "value", order: "desc" }], page: { limit: 2, skip } } }).then(r => r.body.results.map(d => d.value))
        // strings after numbers (BSON order): "n/a" first descending
        assert.deepEqual([await page(0), await page(2), await page(4)], [["n/a", 20], [10, 7], [5, 3]])
    })

    test("a bad sort: 400", async () => {
        for (const sort of [[{ field: "$where" }], [{ field: "a..b" }], [{ field: "a", order: "up" }], "value", [{}, {}, {}, {}].map((_, i) => ({ field: "f" + i }))])
            assert.equal((await search({}, { body: { sort } })).status, 400, JSON.stringify(sort))
    })
})

describe("count", () => {
    test("the documents found, per collection and in total", async () => {
        const { status, body } = await aggregate({ kind: "item" }, { type: "count" }, { collections: ["api", "orion", "minio"] })
        assert.equal(status, 200)
        // disableAuth: everything visible (the private file too, see the visibility below)
        assert.deepEqual(body, { type: "count", total: 4, collections: { api: 2, orion: 0, minio: 2 } })
        assert.deepEqual((await aggregate({ survey: "NAMA" }, { type: "count" })).body.total, 6)
    })

    test("a date filter: exact, as the list of documents (more in aggregateDates.test.js)", async () => {
        const { body, warnings } = await aggregate({ created: { $gte: "2024-05-11", $lte: "2024-05-11" } }, { type: "count" }, { collections: ["api", "orion"] })
        // only Item 1: 2024-05-10 (asked to MongoDB in the range one day wider) checked out by the stage of the dates
        assert.equal(body.total, 1)
        assert.deepEqual(warnings, [])
        assert.equal((await search({ created: { $gte: "2024-05-11", $lte: "2024-05-11" } }, { collections: ["api", "orion"] })).body.length, 1)
    })

    test("a date filter with an index in its path: the wider range, with the warning", async () => {
        const { body, warnings } = await aggregate({ "tags.0": { $gte: "2024-05-11" } }, { type: "count" }, { collections: ["api"] })
        // "b" and "c" are after "2024-05-10" as text: counted; the list of documents checks them as dates (none)
        assert.equal(body.total, 2)
        assert.deepEqual(warnings.map(w => w.code), ["DATE_FILTER_APPROXIMATE"])
        assert.equal((await search({ "tags.0": { $gte: "2024-05-11" } }, { collections: ["api"] })).body.length, 0)
    })
})

describe("distinct", () => {
    test("the values of a field with their counts, most first; by value", async () => {
        const { body } = await aggregate({}, { type: "distinct", field: "dimensions.geo" })
        assert.deepEqual(body, { type: "distinct", field: "dimensions.geo", values: [{ value: "IT", count: 3 }, { value: "FR", count: 2 }, { value: "DE", count: 1 }, { value: "ES", count: 1 }], hasMore: false })
        const byValue = (await aggregate({}, { type: "distinct", field: "dimensions.geo", sort: "value", limit: 2 })).body
        assert.deepEqual([byValue.values.map(v => v.value), byValue.hasMore], [["DE", "ES"], true])
    })

    test("only in the documents found; arrays opened; merged across collections; missing values left out", async () => {
        const { body } = await aggregate({}, { type: "distinct", field: "tags" }, { collections: ["api", "orion"] })
        assert.deepEqual(body.values, [{ value: "b", count: 2 }, { value: "c", count: 2 }, { value: "a", count: 1 }])
        assert.deepEqual((await aggregate({ survey: "OTHER" }, { type: "distinct", field: "dimensions.geo" })).body.values, [{ value: "DE", count: 1 }])
        // numbers and text: both kept as they are
        assert.deepEqual((await aggregate({ "dimensions.geo": "IT" }, { type: "distinct", field: "value", sort: "value" })).body.values.map(v => v.value), [10, 20, "n/a"])
    })

    test("more values than advancedSearchMaxResults in a collection: hasMore, and with more collections the warning", async () => {
        config.queryOptions.advancedSearchMaxResults = 2
        const one = await aggregate({}, { type: "distinct", field: "dimensions.geo", limit: 2 })
        assert.deepEqual([one.body.values.length, one.body.hasMore, one.warnings], [2, true, []])
        const two = await aggregate({}, { type: "distinct", field: "n", limit: 2 }, { collections: ["api", "minio"] })
        assert.equal(two.body.hasMore, true)
        assert.deepEqual(two.warnings.map(w => w.code), ["GROUPS_TRUNCATED"])
    })
})

describe("stats", () => {
    test("grouped by a field: count, sum / avg of the numbers, min / max; sorted by count", async () => {
        const { body } = await aggregate({ survey: "NAMA" }, {
            type: "stats", by: ["dimensions.geo"],
            measures: [{ op: "avg", field: "value" }, { op: "sum", field: "value" }, { op: "min", field: "value" }, { op: "max", field: "value" }, { op: "count" }]
        })
        assert.deepEqual(body.measures, ["count", "avg(value)", "sum(value)", "min(value)", "max(value)"])
        assert.deepEqual(body.groups, [
            // "n/a" is not a number: left out of sum and avg, the highest value for max (BSON order)
            { "dimensions.geo": "IT", count: 3, "avg(value)": 15, "sum(value)": 30, "min(value)": 10, "max(value)": "n/a" },
            { "dimensions.geo": "FR", count: 2, "avg(value)": 6, "sum(value)": 12, "min(value)": 5, "max(value)": 7 },
            { "dimensions.geo": "ES", count: 1, "avg(value)": 3, "sum(value)": 3, "min(value)": 3, "max(value)": 3 }
        ])
        assert.equal(body.hasMore, false)
    })

    test("several fields, sorted by a measure or a field, limit; no field: one group of all", async () => {
        const byAvg = (await aggregate({}, { type: "stats", by: ["survey", "dimensions.time"], measures: [{ op: "avg", field: "value" }], sort: { by: "avg(value)", order: "desc" }, limit: 2 })).body
        assert.deepEqual([byAvg.groups, byAvg.hasMore], [[
            { survey: "NAMA", "dimensions.time": "2021", count: 2, "avg(value)": 13.5 },
            { survey: "NAMA", "dimensions.time": "2020", count: 3, "avg(value)": 6 }
        ], true])
        const byTime = (await aggregate({}, { type: "stats", by: ["dimensions.time"], sort: { by: "dimensions.time" } })).body
        assert.deepEqual(byTime.groups.map(g => [g["dimensions.time"], g.count]), [["2020", 4], ["2021", 2], ["2022", 1]])
        const all = (await aggregate({}, { type: "stats", measures: [{ op: "sum", field: "n" }] }, { collections: ["api", "minio"] })).body
        // merged across collections: the 3 records and the 2 files
        assert.deepEqual(all.groups, [{ count: 5, "sum(n)": 110 }])
    })

    test("merged across collections by group", async () => {
        const { body } = await aggregate({ kind: { $exists: true } }, { type: "stats", by: ["kind"], measures: [{ op: "avg", field: "n" }, { op: "max", field: "n" }] }, { collections: ["api", "minio"] })
        assert.deepEqual(body.groups, [{ kind: "item", count: 4, "avg(n)": 107 / 4, "max(n)": 100 }, { kind: "other", count: 1, "avg(n)": 3, "max(n)": 3 }])
    })

    test("a group without numbers: sum / avg null", async () => {
        const { body } = await aggregate({ value: "n/a" }, { type: "stats", by: ["dimensions.geo"], measures: [{ op: "avg", field: "value" }, { op: "sum", field: "value" }] })
        assert.deepEqual(body.groups, [{ "dimensions.geo": "IT", count: 1, "avg(value)": null, "sum(value)": null }])
    })
})

describe("pipeline", () => {
    beforeEach(() => { config.queryOptions.advancedSearchPipeline = true })

    test("run after the $match of the search (fields and visibility), _collection added, capped", async () => {
        const stages = [{ $group: { _id: "$kind", total: { $sum: "$n" } } }]
        const { status, body } = await aggregate({ kind: "item" }, { type: "pipeline", stages }, { collections: ["api", "minio"] })
        assert.equal(status, 200)
        assert.deepEqual(body, { type: "pipeline", results: [{ _id: "item", total: 3, _collection: "api" }, { _id: "item", total: 104, _collection: "minio" }], hasMore: false })
        // with authentication, public: the private file (n: 100) is not in it
        config.authConfig.disableAuth = false
        const token = makeToken({ azp: "query-engine", email: PREFIX })
        assert.deepEqual((await aggregate({ kind: "item" }, { type: "pipeline", stages }, { collections: ["minio"], token })).body.results, [{ _id: "item", total: 4, _collection: "minio" }])
        config.authConfig.disableAuth = true
        config.queryOptions.advancedSearchMaxResults = 2
        const capped = await aggregate({}, { type: "pipeline", stages: [{ $project: { _id: 0, geo: "$dimensions.geo" } }] })
        assert.deepEqual([capped.body.results.length, capped.body.hasMore, capped.warnings.map(w => w.code)], [2, true, ["RESULTS_TRUNCATED"]])
    })

    test("$facet, $unwind, $sortByCount, $expr in a $match", async () => {
        const { body } = await aggregate({}, {
            type: "pipeline", stages: [{
                $facet: {
                    tags: [{ $unwind: "$tags" }, { $sortByCount: "$tags" }],
                    big: [{ $match: { $expr: { $gt: ["$n", 1] } } }, { $count: "n" }]
                }
            }]
        }, { collections: ["api"] })
        assert.deepEqual(body.results, [{ tags: [{ _id: "c", count: 2 }, { _id: "b", count: 1 }], big: [{ n: 2 }], _collection: "api" }])
    })

    test("forbidden stages and operators, at any depth: 400, nothing run", async () => {
        const bad = [
            [{ $out: "stolen" }], [{ $merge: { into: "stolen" } }], [{ $lookup: { from: "users", as: "u", pipeline: [] } }],
            [{ $unionWith: "users" }], [{ $facet: { x: [{ $lookup: { from: "users", as: "u", pipeline: [] } }] } }],
            [{ $match: { $where: "sleep(1000)" } }], [{ $project: { x: { $function: { body: "function(){}", args: [], lang: "js" } } } }],
            [{ $group: { _id: null, x: { $accumulator: {} } } }], [{ $collStats: {} }], [{ $currentOp: {} }],
            [{ $project: { roles: "$$USER_ROLES" } }], [], "not a list", [{ $match: {}, $limit: 1 }]
        ]
        for (const stages of bad)
            assert.equal((await aggregate({}, { type: "pipeline", stages })).status, 400, JSON.stringify(stages))
    })

    test("an invalid pipeline for MongoDB: 400 with its message", async () => {
        const { status, body } = await aggregate({}, { type: "pipeline", stages: [{ $group: { total: { $sum: 1 } } }] })
        assert.equal(status, 400)
        assert.match(body, /^MongoDB: /)
    })

    test("queryOptions.advancedSearchPipeline: logged (default), true, false", async () => {
        const stages = [{ $count: "n" }]
        delete config.queryOptions.advancedSearchPipeline
        // default "logged": not with disableAuth (no user)
        assert.equal((await aggregate({}, { type: "pipeline", stages })).status, 403)
        config.queryOptions.advancedSearchPipeline = true
        assert.equal((await aggregate({}, { type: "pipeline", stages })).status, 200)
        // with authentication: every request has a user
        delete config.queryOptions.advancedSearchPipeline
        config.authConfig.disableAuth = false
        const token = makeToken({ azp: "query-engine", email: PREFIX })
        assert.equal((await aggregate({}, { type: "pipeline", stages }, { token })).status, 200)
        config.queryOptions.advancedSearchPipeline = false
        assert.equal((await aggregate({}, { type: "pipeline", stages }, { token })).status, 403)
    })
})

describe("aggregations and visibility, options", () => {
    test("with authentication: the private files of the user only", async () => {
        config.authConfig.disableAuth = false
        const token = makeToken({ azp: "query-engine", email: PREFIX })
        const count = visibility => aggregate({ kind: "item" }, { type: "count" }, { collections: ["api", "minio"], visibility, token }).then(r => r.body.collections)
        assert.deepEqual(await count("private"), { api: 0, minio: 1 })
        assert.deepEqual(await count("public"), { api: 2, minio: 1 })
        assert.equal((await aggregate({}, { type: "count" })).status, 401)
    })

    test("not with page, unwrap, select / extract / narrow, sort; a bad aggregation: 400", async () => {
        const count = { type: "count" }
        assert.equal((await search({}, { body: { aggregate: count, page: { limit: 1, skip: 0 } } })).status, 400)
        assert.equal((await search({}, { body: { aggregate: count }, query: { unwrap: "true" } })).status, 400)
        assert.equal((await search({}, { body: { aggregate: count }, query: { select: "a" } })).status, 400)
        assert.equal((await search({}, { body: { aggregate: count, sort: { a: 1 } } })).status, 400)
        for (const bad of [{}, { type: "sum" }, { type: "distinct" }, { type: "distinct", field: "$x" }, { type: "distinct", field: "a", limit: 0 },
            { type: "distinct", field: "a", sort: "x" }, { type: "stats", measures: [{ op: "median", field: "a" }] }, { type: "stats", measures: [{ op: "avg" }] },
            { type: "stats", by: ["a"], sort: { by: "b" } }, { type: "stats", by: "a", sort: { by: "a", order: "up" } }])
            assert.equal((await aggregate({}, bad)).status, 400, JSON.stringify(bad))
    })

    test("the searched fields keep their guards: $where... 400", async () => {
        assert.equal((await aggregate({ $where: "1" }, { type: "count" })).status, 400)
    })

    test("GET /collections: the aggregations offered", async () => {
        const offered = async () => (await (await fetch(`${baseUrl}/collections`)).json()).aggregations
        assert.deepEqual(await offered(), ["count", "distinct", "stats", "fields", "sample"])
        config.queryOptions.advancedSearchPipeline = true
        assert.deepEqual(await offered(), ["count", "distinct", "stats", "fields", "sample", "pipeline"])
    })
})

describe("the checks alone", () => {
    const { sortOption, aggregationOption, checkPipeline, compareValues } = load("api/services/aggregate.js")

    test("sortOption", () => {
        assert.equal(sortOption(undefined), undefined)
        assert.equal(sortOption([]), undefined)
        assert.deepEqual(sortOption([{ field: " a.b ", order: "desc" }, { field: "c" }]), { "a.b": -1, c: 1 })
        assert.deepEqual(sortOption({ a: "asc", b: -1 }), { a: 1, b: -1 })
    })

    test("aggregationOption: defaults", () => {
        assert.deepEqual(aggregationOption({ aggregate: { type: "distinct", field: "a" } }), { type: "distinct", field: "a", limit: 100, sort: "count" })
        assert.deepEqual(aggregationOption({ aggregate: { type: "stats", by: "a", measures: [{ op: "count" }, { op: "avg", field: "v" }, { op: "avg", field: "v" }] } }),
            { type: "stats", by: ["a"], byFields: [{ label: "a", path: "a" }], measures: [{ op: "avg", field: "v" }], sort: { by: "count", order: -1 }, limit: 100, timezone: "UTC" })
        assert.deepEqual(aggregationOption({ aggregate: { type: "stats", by: ["a"], sort: { by: "a" } } }).sort, { by: "a", order: 1 })
        assert.equal(aggregationOption({}), undefined)
    })

    test("checkPipeline: the allowed stages pass", () => {
        checkPipeline([{ $match: { a: { $gt: 1 } } }, { $set: { b: { $add: ["$a", 1] } } }, { $unset: "c" }, { $bucket: { groupBy: "$a", boundaries: [0, 10] } },
            { $replaceWith: "$x" }, { $sample: { size: 3 } }, { $skip: 1 }, { $limit: 2 }, { $sort: { a: 1 } }, { $project: { a: "$$ROOT" } }])
        assert.throws(() => checkPipeline(Array.from({ length: 31 }, () => ({ $limit: 1 }))), /at most 30/)
    })

    test("compareValues: BSON order across types", () => {
        assert.deepEqual([3, "a", null, 1, "B"].sort(compareValues), [null, 1, 3, "B", "a"])
    })
})
