// services/extract.js: the fields of the Advanced search results - ?select, ?extract, ?narrow
const { load, config, resetConfig } = require("./helpers/env")
const { test, describe, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const { fieldsOption, fieldsAnswer } = load("api/services/extract.js")

const apply = (docs, query) => fieldsAnswer(docs, fieldsOption(query))
const DATA = [{ a: 1, b: { c: [1, 2, 3], d: 3 } }, { a: 2, b: { c: [3, 2, 1], d: 6 } }]

beforeEach(() => resetConfig())

describe("options", () => {
    test("one of select / extract / narrow; paths comma-separated or repeated; bad paths: 400", () => {
        assert.equal(fieldsOption({}), undefined)
        assert.equal(fieldsOption({ select: " , " }), undefined)
        assert.deepEqual(fieldsOption({ select: "b.c, b.e" }).paths, [["b", "c"], ["b", "e"]])
        assert.deepEqual(fieldsOption({ narrow: ["b.c", "a"] }).paths, [["b", "c"], ["a"]])
        const status = query => { try { fieldsOption(query) } catch (error) { return error.status } }
        for (const bad of [{ select: "b..c" }, { narrow: ".b" }, { extract: "b." }, { select: ["b", { c: 1 }] },
            { select: "a", narrow: "b" }, { extract: "b.c,b.e" }])
            assert.equal(status(bad), 400, JSON.stringify(bad))
    })
})

describe("narrow", () => {
    test("the example: b.c leaves out b.d only", () => {
        assert.deepEqual(apply(DATA, { narrow: "b.c" }), [{ a: 1, b: { c: [1, 2, 3] } }, { a: 2, b: { c: [3, 2, 1] } }])
        assert.equal(DATA[0].b.d, 3) // the results are new objects
    })

    test("several paths, a path below another one, the top level (the fields of the Query-Engine stay)", () => {
        const doc = { a: 1, b: { c: { x: 1, y: 2 }, d: 3, e: 4 }, f: 5 }
        assert.deepEqual(apply([doc], { narrow: "b.c,b.e" }), [{ a: 1, b: { c: { x: 1, y: 2 }, e: 4 }, f: 5 }])
        assert.deepEqual(apply([doc], { narrow: "b.c.x, b.d" }), [{ a: 1, b: { c: { x: 1 }, d: 3 }, f: 5 }])
        assert.deepEqual(apply([doc], { narrow: "b,b.c" }), [{ b: { c: { x: 1, y: 2 } } }])
        assert.deepEqual(apply([{ a: 1, k: 2, _collection: "api", unWrappedFrom: "rows", "../n": 1 }], { narrow: "a" }), [{ a: 1, _collection: "api", unWrappedFrom: "rows" }])
    })

    test("through arrays; without the field: siblings left out; without the object leading to it: as it is", () => {
        const doc = { name: "f.json", json: [{ a: 1, b: { c: 1, d: 2 } }, "text", { a: 3 }] }
        assert.deepEqual(apply([doc], { narrow: "json.b.c" }), [{ name: "f.json", json: [{ a: 1, b: { c: 1 } }, "text", { a: 3 }] }])
        assert.deepEqual(apply([{ a: 1, b: { d: 3 } }, { a: 1 }, { b: 7 }], { narrow: "b.c" }), [{ a: 1, b: {} }, { a: 1 }, { b: 7 }])
    })
})

describe("select", () => {
    test("the example: only b.c, with its structure", () => {
        assert.deepEqual(apply(DATA, { select: "b.c" }), [{ b: { c: [1, 2, 3] } }, { b: { c: [3, 2, 1] } }])
    })

    test("several paths; a path below another one; paths not there; the fields of the Query-Engine", () => {
        const doc = { _collection: "api", _id: "i1", a: 1, b: { c: { x: 1, y: 2 }, d: 3 }, f: 5 }
        assert.deepEqual(apply([doc], { select: "b.c.x,f" }), [{ b: { c: { x: 1 } }, f: 5, _id: "i1", _collection: "api" }])
        assert.deepEqual(apply([doc], { select: "b,b.c.x" }), [{ b: { c: { x: 1, y: 2 }, d: 3 }, _id: "i1", _collection: "api" }])
        assert.deepEqual(apply([doc], { select: "z,a.q,b.d.q" }), [{ b: {}, _id: "i1", _collection: "api" }])
    })

    test("through arrays: each object with only the path, the other elements left out", () => {
        const doc = { name: "f.json", json: [{ a: 1, b: { c: 1, d: 2 } }, "text", { a: 3 }, [{ b: { c: 9 } }]] }
        assert.deepEqual(apply([doc], { select: "json.b.c" }), [{ json: [{ b: { c: 1 } }, {}, [{ b: { c: 9 } }]] }])
    })

    test("a page: its results; the rest of the answer as it is", () => {
        assert.deepEqual(apply({ results: [{ b: { c: 1, d: 2 } }], hasMore: true, next: { api: 1 } }, { select: "b.c" }),
            { results: [{ b: { c: 1 } }], hasMore: true, next: { api: 1 } })
    })
})

describe("extract", () => {
    test("the example: the value of b.c, the important fields of the document in onTopLevel", () => {
        const docs = DATA.map((doc, i) => ({ _collection: "api", _id: "id" + i, source: "https://api/x", datePolled: "2026-11-30T00:00:00.000Z", ...doc }))
        assert.deepEqual(apply(docs, { extract: "b.c" }), [
            { value: [1, 2, 3], extractedFrom: "b.c", onTopLevel: { source: "https://api/x", datePolled: "2026-11-30T00:00:00.000Z" }, _collection: "api" },
            { value: [3, 2, 1], extractedFrom: "b.c", onTopLevel: { source: "https://api/x", datePolled: "2026-11-30T00:00:00.000Z" }, _collection: "api" }
        ])
    })

    test("an object: its fields; without the field: left out; through arrays: the list of the values", () => {
        assert.deepEqual(apply([{ name: "f", b: { c: { x: 1 } } }, { a: 1 }, { b: { c: null } }], { extract: "b.c" }), [
            { x: 1, extractedFrom: "b.c", onTopLevel: { name: "f" } },
            { value: null, extractedFrom: "b.c", onTopLevel: {} }
        ])
        assert.deepEqual(apply([{ json: [{ b: { c: 1 } }, { b: {} }, { b: { c: [2] } }] }], { extract: "json.b.c" }),
            [{ value: [1, [2]], extractedFrom: "json.b.c", onTopLevel: {} }])
    })

    test("the dates of the request of an incremental API (by source, batch APIs too); queryOptions.onTopLevelFields", () => {
        config.apiConnectorConfig.apiUrls = [
            { name: "Inc", url: "https://api/inc", incremental: true, incrementalParams: { startDateParam: "from", endDateParam: "to" } },
            { name: "Batch", url: "https://api/b/{batch}/x", incremental: true, incrementalParams: { startDateParam: "since", endDateParam: "since" } },
            { name: "Plain", url: "https://api/plain", incrementalParams: { startDateParam: "nope" } }
        ]
        const docs = [
            { source: "https://api/inc", from: "2026-11-01", to: "2026-11-02", other: 1, b: { c: 1 } },
            { source: "https://api/b/7/x", since: ["2026-11-01", "2026-11-02"], from: "x", b: { c: 2 } },
            { source: "https://api/plain", nope: 1, b: { c: 3 } }
        ]
        assert.deepEqual(apply(docs, { extract: "b.c" }).map(r => r.onTopLevel), [
            { source: "https://api/inc", from: "2026-11-01", to: "2026-11-02" },
            { source: "https://api/b/7/x", since: ["2026-11-01", "2026-11-02"] },
            { source: "https://api/plain" }
        ])
        config.queryOptions.onTopLevelFields = ["other"]
        assert.deepEqual(apply(docs, { extract: "b.c" })[0].onTopLevel, { other: 1, from: "2026-11-01", to: "2026-11-02" })
    })

    test("after unwrap: the path of the row, onTopLevel from the fields of the document (the most ../)", () => {
        const row = { b: { c: 1 }, unWrappedFrom: "data.items", "../k": 1, "../../name": "doc", "../../source": "s", _collection: "api" }
        assert.deepEqual(apply([row], { extract: "b.c" }), [{ value: 1, extractedFrom: "b.c", onTopLevel: { source: "s", name: "doc" }, _collection: "api", unWrappedFrom: "data.items" }])
    })
})
