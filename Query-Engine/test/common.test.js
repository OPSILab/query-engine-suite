const { load } = require("./helpers/env")
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")

const common = load("utils/common.js")

function runBodyCheck(body, query = {}) {
    const req = { body, query }
    let nextCalled = false
    return common.bodyCheck(req, {}, () => { nextCalled = true }).then(() => ({ req, nextCalled }))
}

describe("bodyCheck", () => {
    test("parses the JSON operators of mongoQuery (and of the query string)", async () => {
        const { req, nextCalled } = await runBodyCheck(
            { mongoQuery: { age: '{"$gte":18}', city: '{"$in":["IT",2020]}', list: "[1,2]", quoted: '"v"', name: "Anna" } },
            { range: ' {"$lt":5}' }
        )
        assert.equal(nextCalled, true)
        assert.deepEqual(req.body.mongoQuery, { age: { $gte: 18 }, city: { $in: ["IT", 2020] }, list: [1, 2], quoted: "v", name: "Anna" })
        assert.deepEqual(req.query, { range: { $lt: 5 } })
    })

    test("leaves numbers, booleans and null as text (service.textOrNumber matches both)", async () => {
        const { req } = await runBodyCheck(
            { mongoQuery: { count: "3", year: "2020", active: "false", ok: "true", none: "null", code: "007" } },
            { limit: "10", unwrap: "true", value: "0" }
        )
        assert.deepEqual(req.body.mongoQuery, { count: "3", year: "2020", active: "false", ok: "true", none: "null", code: "007" })
        assert.deepEqual(req.query, { limit: "10", unwrap: "true", value: "0" })
    })

    test("keeps as text what only looks like JSON", async () => {
        const { req } = await runBodyCheck({ mongoQuery: { a: "{not json", b: "[x" } })
        assert.deepEqual(req.body.mongoQuery, { a: "{not json", b: "[x" })
    })

    test("drops the empty range produced by the form", async () => {
        const { req } = await runBodyCheck({ mongoQuery: { "": '{"$gte":null,"$lte":null}', k: '"v"' } })
        assert.deepEqual(req.body.mongoQuery, { k: "v" })
    })

    test("leaves SQL requests (body.query) alone", async () => {
        const { req } = await runBodyCheck({ query: "SELECT 1", mongoQuery: { a: "1" } })
        assert.deepEqual(req.body.mongoQuery, { a: "1" })
    })
})

describe("checkConfig", () => {
    test("fills missing keys from the template, keeps the existing ones", () => {
        assert.deepEqual(
            common.checkConfig({ a: 1, n: { x: 1 } }, { a: 2, b: 3, n: { x: 2, y: 2 } }),
            { a: 1, b: 3, n: { x: 1, y: 2 } }
        )
    })
})

describe("json2csv / parseJwt / urlEncode", () => {
    test("helpers", () => {
        assert.equal(common.json2csv({ a: 1 }), '[{"a":1}]')
        assert.equal(common.urlEncode("public-data"), "publicdata")
        const payload = Buffer.from(JSON.stringify({ azp: "c" })).toString("base64")
        assert.deepEqual(common.parseJwt(`h.${payload}.s`), { azp: "c" })
    })
})

describe("queryEnginePort", () => {
    test("queryEnginePort wins over port (one config.js for both services); else port, else 3000", () => {
        assert.equal(common.queryEnginePort({ port: 3000, queryEnginePort: 3001, sourceConnectorPort: 3002 }), 3001)
        assert.equal(common.queryEnginePort({ port: 3005 }), 3005)
        assert.equal(common.queryEnginePort({ queryEnginePort: "bad", port: 3005 }), 3005)
        assert.equal(common.queryEnginePort({ sourceConnectorPort: 3002 }), 3000)
    })
})
