// services/extract.js: only the selected field at its level, its siblings left out (?extract=b.c)
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const { extractTree, extractDocument, extractAnswer } = require("../api/services/extract")

const extract = (docs, raw) => extractAnswer(docs, extractTree(raw))

describe("extract", () => {
    test("the example: b.c leaves out b.d only", () => {
        const data = [{ a: 1, b: { c: [1, 2, 3], d: 3 } }, { a: 2, b: { c: [3, 2, 1], d: 6 } }]
        assert.deepEqual(extract(data, "b.c"), [{ a: 1, b: { c: [1, 2, 3] } }, { a: 2, b: { c: [3, 2, 1] } }])
        assert.deepEqual(data[0].b.d, 3) // the results are new objects
    })

    test("several paths: the fields of all the paths ending at a level; a path below another one", () => {
        const doc = { a: 1, b: { c: { x: 1, y: 2 }, d: 3, e: 4 }, f: 5 }
        assert.deepEqual(extract([doc], "b.c,b.e"), [{ a: 1, b: { c: { x: 1, y: 2 }, e: 4 }, f: 5 }])
        assert.deepEqual(extract([doc], ["b.c", "b.e"]), [{ a: 1, b: { c: { x: 1, y: 2 }, e: 4 }, f: 5 }])
        assert.deepEqual(extract([doc], "b.c.x, b.d"), [{ a: 1, b: { c: { x: 1 }, d: 3 }, f: 5 }])
        assert.deepEqual(extract([doc], "b,b.c"), [{ b: { c: { x: 1, y: 2 } } }])
        // the top level: the fields of the Query-Engine stay
        assert.deepEqual(extract([{ a: 1, k: 2, _collection: "api", unWrappedFrom: "rows", "../n": 1 }], "a"), [{ a: 1, _collection: "api", unWrappedFrom: "rows" }])
    })

    test("arrays along the path: each element (the rows of a JSON file)", () => {
        const doc = { name: "f.json", json: [{ a: 1, b: { c: 1, d: 2 } }, { a: 2, b: { c: 3, d: 4 } }, "text", { a: 3 }] }
        assert.deepEqual(extract([doc], "json.b.c"), [{ name: "f.json", json: [{ a: 1, b: { c: 1 } }, { a: 2, b: { c: 3 } }, "text", { a: 3 }] }])
        assert.deepEqual(extract([{ m: [[{ c: 1, d: 2 }]] }], "m.c"), [{ m: [[{ c: 1 }]] }])
    })

    test("without the selected field: its siblings left out all the same; without the object leading to it: as it is", () => {
        assert.deepEqual(extract([{ a: 1, b: { d: 3 } }], "b.c"), [{ a: 1, b: {} }])
        assert.deepEqual(extract([{ a: 1 }, { a: 1, b: 7 }, { b: null }], "b.c"), [{ a: 1 }, { a: 1, b: 7 }, { b: null }])
        const date = new Date("2026-11-30T00:00:00Z")
        assert.deepEqual(extract([{ b: date }], "b.c"), [{ b: date }]) // not a plain object
    })

    test("a page: its results; no paths: the answer as it is; a bad path: 400", () => {
        assert.deepEqual(extract({ results: [{ b: { c: 1, d: 2 } }], hasMore: true, next: { api: 1 } }, "b.c"),
            { results: [{ b: { c: 1 } }], hasMore: true, next: { api: 1 } })
        const answer = [{ a: 1 }]
        for (const none of [undefined, "", " , "])
            assert.equal(extract(answer, none), answer)
        for (const bad of ["b..c", ".b", "b.", ["b", { c: 1 }]])
            assert.throws(() => extractTree(bad), error => error.status == 400)
        assert.deepEqual(extractDocument({ a: 1 }, undefined), { a: 1 })
    })
})
