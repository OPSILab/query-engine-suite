// AI search (services/aiSearch.js): what the LLM is told, what is kept of its proposal, the settings, and the endpoints
// through the real router with a fake LLM (a local server: never a real provider).
const { stub, load, config, resetConfig } = require("./helpers/env")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const express = require("express")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const db = require("./helpers/db")
const llmClient = require("../utils/llm")
const ai = () => load("api/services/aiSearch.js")
const KEYS = { api: ["name", "kind", "n", "tags", "dimensions.geo", "created"], orion: ["survey", "dimensions.geo", "dimensions.time", "value"], minio: ["name", "record.bucketName"] }
const keysOf = async id => ({ items: (KEYS[id] || []).map(key => ({ key })), hasMore: false })
const sections = ["api", "orion"].map(id => ({ id, advanced: true, sql: id == "api", table: id == "api" ? "sources" : undefined, keys: KEYS[id], truncated: false }))

let fake, fakeUrl, lastRequest, answer
before(async () => {
    fake = http.createServer((req, res) => {
        let body = ""
        req.on("data", chunk => body += chunk)
        req.on("end", () => {
            lastRequest = { url: req.url, headers: req.headers, body: JSON.parse(body) }
            res.setHeader("content-type", "application/json")
            if (typeof answer == "number")
                return res.writeHead(answer).end(JSON.stringify({ error: { message: "bad key sk-secret-123" } }))
            res.end(JSON.stringify({ choices: [{ message: { content: typeof answer == "string" ? answer : JSON.stringify(answer) } }] }))
        })
    })
    await new Promise(resolve => fake.listen(0, "127.0.0.1", resolve))
    fakeUrl = `http://127.0.0.1:${fake.address().port}`
})
after(() => fake.close())
beforeEach(() => {
    resetConfig()
    ai()._resetLimits()
    lastRequest = undefined
})
const turnOn = (extra = {}) => Object.assign(config.ai, { provider: "openai", url: fakeUrl, model: "fake", apiKey: "server-key", search: { enabled: true, ...extra } })

describe("settings", () => {
    test("off by default; on with the model of the server and / or the keys of the users", () => {
        assert.equal(ai().info().enabled, false)
        config.ai.search.enabled = true
        assert.equal(ai().info().enabled, false) // no model, no own keys
        config.ai.search.personalKeys = true
        assert.deepEqual(ai().info(), { enabled: true, server: null, personalKeys: true, providers: ["openai", "anthropic", "gemini"] })
        Object.assign(config.ai, { provider: "anthropic", model: "m", apiKey: "never shown" })
        const info = ai().info()
        assert.deepEqual(info.server, { provider: "anthropic", model: "m" })
        assert.ok(!JSON.stringify(info).includes("never shown"))
    })

    test("the llm of a request: the server's, or the user's with the address of its provider", () => {
        turnOn()
        assert.equal(ai().llmOf().apiKey, "server-key")
        assert.throws(() => ai().llmOf({ provider: "openai", model: "m", apiKey: "k" }), { status: 403 })
        config.ai.search.personalKeys = true
        const own = ai().llmOf({ provider: "gemini", model: "gemini-x", apiKey: " k ", url: "http://169.254.169.254/" })
        assert.deepEqual({ ...own, timeout: undefined }, { provider: "gemini", model: "gemini-x", apiKey: "k", timeout: undefined })
        for (const bad of [{ provider: "evil", model: "m", apiKey: "k" }, { provider: "openai", model: "", apiKey: "k" }, { provider: "openai", model: "m" }, "x"])
            assert.throws(() => ai().llmOf(bad), { status: 400 })
        config.ai.provider = ""
        assert.throws(() => ai().llmOf(), /no model/)
    })

    test("a limit of requests a minute for each user", () => {
        config.ai.search.perMinute = 2
        const now = 1000000
        assert.deepEqual([ai().limited("a", now), ai().limited("a", now + 1), ai().limited("a", now + 2), ai().limited("b", now + 2)], [false, false, true, false])
        assert.equal(ai().limited("a", now + 61000), false)
    })
})

describe("what the LLM is told", () => {
    test("the fields of each collection, the four searches, the language; no data", async () => {
        const prompt = ai().systemPrompt(sections, "en")
        assert.match(prompt, /- api \[advanced, sql \(table sources\)\] fields: name, kind, n, tags, dimensions\.geo, created/)
        assert.match(prompt, /- orion \[advanced\] fields: survey/)
        for (const mode of ["advanced", "simple", "sql", "graphql"])
            assert.ok(prompt.includes(`"mode": "${mode}"`), mode)
        assert.match(prompt, /answer in English/)
        assert.match(ai().systemPrompt(sections, "it"), /answer in Italian/)
        assert.match(ai().systemPrompt([{ ...sections[0], truncated: true }], "en"), /more, not listed/)
    })

    test("the catalog: the keys of the collections asked, odd names left out, the table of each one", async () => {
        const odd = async () => ({ items: [{ key: "ok.field" }, { key: "line\nbreak" }, { key: "x".repeat(500) }, { key: 7 }, {}], hasMore: true })
        const [api] = await ai().catalog(["api"], odd)
        assert.deepEqual(api, { id: "api", advanced: true, sql: true, table: "sources", keys: ["ok.field"], truncated: true })
        const ids = (await ai().catalog(undefined, keysOf)).map(c => c.id)
        assert.deepEqual(ids, config.queryOptions.defaultCollections)
        const [minio] = await ai().catalog(["minio"], keysOf, "public-data")
        assert.equal(minio.table, "publicdata")
    })

    test("the schema of the prompt is the one of GraphQL", () => {
        const typeDefs = load("api/graphql/typeDefs.js")
        const query = typeDefs.definitions.find(d => d.name?.value == "Query")
        const names = query.fields.map(f => f.name.value)
        const prompt = ai().systemPrompt(sections, "en")
        for (const name of names)
            assert.ok(prompt.includes(name + "("), `${name} is not in the prompt`)
    })
})

describe("the proposal", () => {
    const check = (query, s = sections) => ai().validate(query, s)

    test("advanced: filters, fields, result, collections", () => {
        const { query, warnings, dropped } = check({
            mode: "advanced", label: "Italian values", collections: ["orion", "nope", "minio"],
            filters: [{ key: "dimensions.geo", value: "IT" }, { key: "value", min: 10, max: "100" }, { key: "dimensions.time", from: "2020-01-01", to: "2021-01-01" },
                { key: "survey", in: "NAMA, OTHER" }, { key: "survey", not: "X" }, { key: "name", contains: "a" }, { key: "name", startsWith: "b" }, { key: "kind", exists: false }],
            fields: { mode: "select", paths: ["value", "dimensions.time"] },
            result: { type: "stats", by: ["dimensions.geo", "dimensions.time:year"], measures: ["avg(value)"], sort: "avg(value)", order: "desc" },
            match: "any"
        })
        assert.equal(query.mode, "advanced")
        assert.deepEqual(query.search.filters, [{ key: "dimensions.geo", value: "IT" }, { key: "value", min: 10, max: 100 }, { key: "dimensions.time", from: "2020-01-01", to: "2021-01-01" },
            { key: "survey", in: ["NAMA", "OTHER"] }, { key: "survey", not: "X" }, { key: "name", contains: "a" }, { key: "name", startsWith: "b" }, { key: "kind", exists: false }])
        assert.deepEqual(query.search.collections, ["orion"])
        assert.deepEqual(query.search.fields, { mode: "select", paths: ["value", "dimensions.time"] })
        assert.equal(query.search.result.type, "stats")
        assert.equal(query.search.match, "any")
        assert.equal(query.search.label, "Italian values")
        assert.deepEqual(warnings, [])
        // minio is a collection, but the LLM was not told about it (not in the sections): left out too
        assert.equal(dropped.length, 1)
        assert.match(dropped[0], /collections: only api, orion can be searched/)
    })

    test("advanced: what is wrong is left out, with the reason; no valid filter: nothing", () => {
        const { query, dropped } = check({ mode: "advanced", filters: [{ key: "$where", value: "1" }, { key: "n", min: "x" }, { key: "n", from: "yesterday" }, { key: "", value: 1 }, "x", { key: "name", value: { $ne: 1 } }, { key: "kind", value: "item" }],
            result: { type: "pipeline", stages: [{ $out: "x" }] }, fields: { mode: "bad", paths: ["a"] }, sameElement: "$x" })
        assert.deepEqual(query.search.filters, [{ key: "kind", value: "item" }])
        assert.equal(query.search.result, undefined)
        assert.equal(query.search.fields, undefined)
        assert.equal(query.search.sameElement, undefined)
        assert.equal(dropped.length, 9)
        assert.ok(dropped.some(d => /result: /.test(d)))
        const none = check({ mode: "advanced", filters: [{ key: "x" }] })
        assert.equal(none.query, undefined)
    })

    test("advanced: a field that is in no collection is a warning, when the lists are complete", () => {
        const search = { mode: "advanced", filters: [{ key: "dimensions.geo", value: "IT" }, { key: "invented.field", value: "x" }] }
        assert.deepEqual(check(search).warnings, [{ code: "UNKNOWN_FIELD", field: "invented.field" }])
        assert.deepEqual(check(search, [{ ...sections[0], truncated: true }]).warnings, [])
    })

    test("result: the checks of the Advanced search; a pipeline only when allowed", () => {
        const stage = { $group: { _id: "$dimensions.geo", n: { $sum: 1 } } }
        const pipeline = { mode: "advanced", filters: [{ key: "survey", value: "NAMA" }], result: { type: "pipeline", stages: [stage] } }
        config.queryOptions.advancedSearchPipeline = true
        assert.equal(check(pipeline).query.search.result.type, "pipeline")
        for (const stages of [[{ $lookup: {} }], [{ $merge: "x" }], [{ $group: { _id: 1, f: { $function: {} } } }], "no", []])
            assert.equal(check({ ...pipeline, result: { type: "pipeline", stages } }).query.search.result, undefined, JSON.stringify(stages))
        config.queryOptions.advancedSearchPipeline = false
        assert.equal(check(pipeline).query.search.result, undefined)
        assert.equal(check({ ...pipeline, result: { type: "distinct", field: "dimensions.geo", sort: "value", limit: 5 } }).query.search.result.type, "distinct")
        assert.equal(check({ ...pipeline, result: { type: "distinct" } }).query.search.result, undefined)
        assert.equal(check({ ...pipeline, result: { type: "documents", sort: "-created, value" } }).query.search.result.sort, "-created, value")
        assert.equal(check({ ...pipeline, result: { type: "documents", sort: "a,b,c,d" } }).query.search.result, undefined)
    })

    test("simple", () => {
        assert.deepEqual(check({ mode: "simple", text: " bike lane ", collections: ["api"] }).query, { mode: "simple", text: "bike lane", collections: ["api"] })
        assert.equal(check({ mode: "simple", text: "" }).query, undefined)
    })

    test("sql: one SELECT, nothing that writes or reads the server", () => {
        const ok = ["SELECT * FROM sources", "select * from sources where data->>'language' = 'IT';", "WITH a AS (SELECT * FROM sources) SELECT * FROM a",
            `SELECT * FROM sources WHERE data @? '$.** ? (@.x == "a;b -- c")'`]
        for (const sql of ok)
            assert.equal(ai().sqlProblem(sql), undefined, sql)
        const bad = ["DELETE FROM sources", "SELECT 1; DROP TABLE sources", "SELECT * FROM sources -- x", "SELECT * /* x */ FROM sources", "UPDATE sources SET name = 'x'",
            "SELECT * INTO copy FROM sources", "WITH x AS (DELETE FROM sources RETURNING *) SELECT * FROM x", "SELECT * FROM users", "SELECT * FROM credentials",
            "SELECT pg_sleep(100)", "SELECT pg_read_file('/etc/passwd')", "SELECT * FROM information_schema.tables", "SELECT current_setting('x')", "SELECT lo_import('/x')",
            "SELECT * FROM generate_series(1, 100000000)", "COPY sources TO '/tmp/x'", "", "x".repeat(5000), "SHOW ALL", "EXPLAIN ANALYZE SELECT 1", "SELECT * FROM sources FOR UPDATE"]
        for (const sql of bad)
            assert.ok(ai().sqlProblem(sql), sql)
        assert.deepEqual(check({ mode: "sql", sql: "SELECT * FROM sources;" }).query, { mode: "sql", sql: "SELECT * FROM sources" })
        assert.match(check({ mode: "sql", sql: "DROP TABLE x" }).dropped[0], /^sql: /)
    })

    test("graphql: queries that are valid for the schema", () => {
        const good = `{ sources(filter: """{"kind": "item"}""", limit: 10) { id name doc(fields: ["n"]) } sourcesCount }`
        assert.equal(ai().graphqlProblem(good), undefined)
        assert.equal(ai().graphqlProblem(`query Q { datapoints(survey: "NAMA", geo: "IT", limit: 5) { survey value dimensions } }`), undefined)
        for (const query of ["mutation { deleteSource(id: 1) }", "{ nothing }", "{ sources { notAField } }", "subscription { x }", "{ sources", "", "fragment F on Source { id } { sources { ...F } }"])
            assert.ok(ai().graphqlProblem(query), query)
        assert.deepEqual(check({ mode: "graphql", query: good }).query, { mode: "graphql", query: good })
        assert.match(check({ mode: "graphql", query: "{ nothing }" }).dropped[0], /^graphql: /)
    })

    test("no object, an unknown mode", () => {
        assert.equal(check(null).query, undefined)
        assert.match(check({ mode: "delete" }).dropped[0], /not one of/)
    })

    test("the text of the answer: JSON, fenced, with words around, or only words", () => {
        const q = { mode: "simple", text: "x" }
        for (const text of [JSON.stringify({ reply: "ok", query: q }), "```json\n" + JSON.stringify({ reply: "ok", query: q }) + "\n```", "Sure: " + JSON.stringify({ reply: "ok", query: q }) + " bye"])
            assert.deepEqual(ai().parseAnswer(text), { reply: "ok", query: q })
        assert.deepEqual(ai().parseAnswer("I do not know"), { reply: "I do not know", query: null })
        assert.deepEqual(ai().parseAnswer(JSON.stringify({ reply: "?", query: "x" })), { reply: "?", query: null })
    })

    test("the conversation: the last messages, starting with the user", () => {
        const messages = Array.from({ length: 30 }, (_, i) => ({ role: i % 2 ? "assistant" : "user", content: "m" + i }))
        messages.push({ role: "user", content: "last" })
        const kept = ai().history(messages)
        assert.ok(kept.length <= 12 && kept[0].role == "user" && kept.at(-1).content == "last")
        assert.equal(ai().history([{ role: "system", content: "x" }, { role: "user", content: "y".repeat(9000) }])[0].content.length, 4000)
        for (const bad of [undefined, [], [{ role: "assistant", content: "x" }], [{ role: "user", content: "x" }, { role: "assistant", content: "y" }], "x"])
            assert.throws(() => ai().history(bad), { status: 400 })
    })
})

describe("ask and the endpoints", () => {
    const who = { prefix: "anna@example.org/x", bucketName: "pilot", visibility: "private" }
    const request = (extra = {}) => ({ messages: [{ role: "user", content: "the Italian values" }], collections: ["orion"], lang: "en", ...extra })

    test("the LLM gets the fields, the request and no key in the text; the answer is checked", async () => {
        turnOn()
        answer = { reply: "Italian values.", query: { mode: "advanced", label: "IT", filters: [{ key: "dimensions.geo", value: "IT" }] } }
        const result = await ai().ask(request(), who, { keysOf })
        assert.equal(result.query.mode, "advanced")
        assert.equal(result.reply, "Italian values.")
        assert.equal(result.model, `openai: fake`)
        assert.equal(lastRequest.url, "/chat/completions")
        assert.equal(lastRequest.headers.authorization, "Bearer server-key")
        const [system, user] = lastRequest.body.messages
        assert.match(system.content, /orion \[advanced\] fields: survey, dimensions\.geo, dimensions\.time, value/)
        assert.ok(!system.content.includes("server-key"))
        assert.ok(!system.content.includes("fields: name, kind")) // only the collection asked
        assert.deepEqual(user, { role: "user", content: "the Italian values" })
    })

    test("the keys are read as the user sees them (prefix, bucket, visibility)", async () => {
        turnOn()
        answer = { reply: "?", query: null }
        const seen = []
        await ai().ask(request({ collections: ["api", "orion"] }), who, { keysOf: async (id, max) => (seen.push([id, max]), keysOf(id)) })
        assert.deepEqual(seen, [["api", 300], ["orion", 300]])
        const service = load("api/services/service.js")
        assert.equal(typeof service.getKeys, "function")
    })

    test("a proposal with a wrong part is returned without it; a question has no query", async () => {
        turnOn()
        answer = { reply: "Which year?", query: null }
        assert.deepEqual(await ai().ask(request(), who, { keysOf }), { reply: "Which year?", query: null, warnings: [], dropped: [], model: "openai: fake" })
        answer = { reply: "Deleting.", query: { mode: "sql", sql: "DELETE FROM sources" } }
        const r = await ai().ask(request(), who, { keysOf })
        assert.equal(r.query, null)
        assert.match(r.dropped[0], /sql: only a SELECT/)
    })

    test("the own model of the user: its provider and key, no address of its own, no model in the answer", async () => {
        turnOn({ personalKeys: true })
        answer = { reply: "ok", query: null }
        const own = { provider: "openai", model: "mine", apiKey: "user-key", url: "http://127.0.0.1:1" }
        // the fake LLM is reached by giving it the address here, in the test: the settings of the request have none
        const complete = (settings, system, messages) => {
            assert.deepEqual(Object.keys(settings).sort(), ["apiKey", "model", "provider", "timeout"])
            return llmClient.complete({ ...settings, url: fakeUrl }, system, messages)
        }
        const result = await ai().ask(request({ llm: own }), who, { keysOf, complete })
        assert.equal(result.model, undefined)
        assert.equal(lastRequest.headers.authorization, "Bearer user-key")
        assert.equal(lastRequest.body.model, "mine")
    })

    test("the error of the provider does not show the key", async () => {
        turnOn()
        answer = 401
        await assert.rejects(ai().ask(request(), who, { keysOf }), error => !error.message.includes("server-key") && /401/.test(error.message))
    })

    test("too many requests: 429", async () => {
        turnOn({ perMinute: 1 })
        answer = { reply: "ok", query: null }
        await ai().ask(request(), who, { keysOf })
        await assert.rejects(ai().ask(request(), who, { keysOf }), { status: 429 })
    })

    describe("through the router", () => {
        let server, base
        // the keys are read from the real collection (here empty)
        before(async () => {
            await db.setup(__filename)
            const app = express()
            app.use(express.json())
            app.use("/api", load("api/routes/router.js"))
            await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
            base = `http://127.0.0.1:${server.address().port}/api`
        })
        after(async () => {
            server.close()
            await db.teardown()
        })
        beforeEach(() => {
            console.debug = () => { }
            config.authConfig.disableAuth = true
        })
        const post = body => fetch(base + "/ai/search", { method: "POST", headers: { "content-type": "application/json", visibility: "public" }, body: JSON.stringify(body) })

        test("GET /ai/info: open, no secrets", async () => {
            turnOn()
            const res = await fetch(base + "/ai/info")
            assert.equal(res.status, 200)
            const text = await res.text()
            assert.deepEqual(JSON.parse(text), { enabled: true, server: { provider: "openai", model: "fake" }, personalKeys: false, providers: [] })
            assert.ok(!text.includes("server-key") && !text.includes(fakeUrl))
        })

        test("POST /ai/search: off 400; on: the answer; a bad request 400", async () => {
            const res = await post({ messages: [{ role: "user", content: "x" }] })
            assert.equal(res.status, 400)
            assert.match(await res.text(), /off/)
            turnOn()
            answer = { reply: "Looking for it.", query: { mode: "simple", text: "bike" } }
            const ok = await post({ messages: [{ role: "user", content: "bike" }], collections: [] })
            assert.equal(ok.status, 200)
            const body = await ok.json()
            assert.deepEqual(body.query, { mode: "simple", text: "bike" })
            assert.equal((await post({ messages: [] })).status, 400)
            assert.equal((await post({ messages: [{ role: "user", content: "x" }], collections: ["nope"] })).status, 400)
            assert.equal((await post({ messages: [{ role: "user", content: "x" }], llm: { provider: "openai", model: "m", apiKey: "k" } })).status, 403)
        })

        test("the fields given to the LLM are the keys of the suggestions of the collection asked", async () => {
            turnOn()
            const Key = load("api/models/Key.js")
            await Key.collection.insertMany([{ key: "dimensions.geo", connectors: ["orion"] }, { key: "only.api", connectors: ["api"] }, { key: "zz.orion", connectors: ["orion"] }])
            answer = { reply: "?", query: null }
            assert.equal((await post({ messages: [{ role: "user", content: "x" }], collections: ["orion"] })).status, 200)
            const prompt = lastRequest.body.messages[0].content
            assert.match(prompt, /- orion \[advanced\] fields: dimensions\.geo, zz\.orion\n/)
            assert.ok(!prompt.includes("only.api"))
        })

        test("it needs a login when authentication is on", async () => {
            turnOn()
            config.authConfig.disableAuth = false
            const res = await post({ messages: [{ role: "user", content: "x" }] })
            assert.equal(res.status, 401)
            assert.equal(lastRequest, undefined)
        })
    })
})
