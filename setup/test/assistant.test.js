// lib/assistant.js and POST /api/assistant: what reaches the LLM (no secrets), the requests of the two providers, the
// answer read and checked against the fields; the catalog the page makes from fields.js
const { test } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const os = require("os")
const path = require("path")
const http = require("http")
const vm = require("vm")
const assistant = require("../lib/assistant")
const plugins = require("../lib/plugins")
const { createServer, listen } = require("../server")

const ROOT = path.join(__dirname, "..", "..")
const opt = (...values) => values.map(value => ({ value, label: String(value) }))
const CATALOG = [
    { id: "connector_sql", type: "checkbox", label: "Databases and tables", step: "Data sources" },
    { id: "mongo", type: "text", label: "MongoDB", step: "Databases" },
    { id: "pgPassword", type: "password", label: "Password", step: "Databases" },
    { id: "managementSecret", type: "text", label: "Management password", step: "Search and security" },
    { id: "syncInterval", type: "number", label: "Every (minutes)", step: "Operations" },
    { id: "userFromToken", type: "checkbox", label: "User from the token" },
    { id: "loginMode", type: "select", label: "Login", options: [{ value: null, label: "Default" }, ...opt("required", "optional")] },
    { id: "extensions", type: "multi", label: "Files", options: opt("csv", "json") },
    { id: "ignored", type: "list", label: "Ignored" },
    { id: "presetSearches", type: "json", label: "Preset searches" },
    { id: "driver", type: "driver", label: "Driver" },
    {
        id: "sqlTables", type: "entries", label: "Database tables", step: "Data sources", active: false,
        entry: [{ path: "client", type: "select", label: "Database", options: opt("postgres", "hana") }, { path: "connection.host", type: "text", label: "Host", required: true },
            { path: "connection.password", type: "password", label: "Password" }, { path: "connection.hanaTenant", type: "text", label: "Tenant", only: "client: hana" }, { path: "connection.database", type: "text", label: "Database", except: "client: duckdb" }]
    }
]
const VALUES = {
    connector_sql: false, mongo: "mongodb://admin:S3CRET@db.example.org:27017/qes", pgPassword: "S3CRET2", managementSecret: "S3CRET3",
    syncInterval: 1440, presetSearches: [{ label: "x".repeat(3000) }],
    sqlTables: [{ name: "Orders", client: "postgres", connection: { host: "pg.example.org", user: "reader", password: "S3CRET4" }, table: "public.orders" }]
}

test("maskValues: passwords, secret-like keys, credentials in addresses and Kafka brokers hidden; long JSON left out; unknown fields dropped", () => {
    const masked = assistant.maskValues({ ...VALUES, other: "x" }, CATALOG)
    assert.equal(masked.mongo, "mongodb://***@db.example.org:27017/qes")
    assert.equal(masked.pgPassword, "***")
    assert.equal(masked.managementSecret, "***")
    assert.equal(masked.sqlTables[0].connection.password, "***")
    assert.equal(masked.sqlTables[0].connection.host, "pg.example.org")
    assert.equal(masked.presetSearches, "(long JSON, not shown)")
    assert.ok(!("other" in masked))
    assert.ok(!JSON.stringify(masked).includes("S3CRET"))
    assert.equal(assistant.maskString("admin:pw@k1:9092"), "***@k1:9092")
    assert.deepEqual(assistant.maskValues({ pgPassword: "", userFromToken: true }, CATALOG), { pgPassword: "", userFromToken: true })
    assert.deepEqual(assistant.validate([{ field: "userFromToken", value: false }], CATALOG).changes.map(c => c.value), [false])
})

test("the system prompt: the rules, every field and sub-field with its type, options and notes, the values without secrets", () => {
    const prompt = assistant.systemPrompt(CATALOG, assistant.maskValues(VALUES, CATALOG), "en")
    assert.match(prompt, /Answer ONLY with one JSON object/)
    assert.match(prompt, /answer in English/)
    assert.match(prompt, /- sqlTables \[entries\] "Database tables" \(step: Data sources; inactive now/)
    assert.match(prompt, /· connection.hanaTenant \[text\] "Tenant" \(only for client: hana\)/)
    assert.match(prompt, /· connection.database \[text\] "Database" \(not for client: duckdb\)/)
    assert.match(prompt, /- loginMode \[select\] "Login" options: null=Default, "required", "optional"/)
    assert.ok(!prompt.includes("S3CRET"))
    assert.match(assistant.systemPrompt([], {}, "it"), /answer in Italian/)
})

test("parseAnswer: plain JSON, in a code fence, with text around; not JSON: the text as the reply", () => {
    const good = { reply: "Done", changes: [{ field: "mongo", value: "x" }] }
    assert.deepEqual(assistant.parseAnswer(JSON.stringify(good)), good)
    assert.deepEqual(assistant.parseAnswer("```json\n" + JSON.stringify(good) + "\n```"), good)
    assert.deepEqual(assistant.parseAnswer("Here it is: " + JSON.stringify(good) + " bye"), good)
    assert.deepEqual(assistant.parseAnswer("I do not know"), { reply: "I do not know", changes: [] })
    assert.deepEqual(assistant.parseAnswer('{"reply": 3}'), { reply: "", changes: [] })
})

test("validate: values in the type of their field; unknown fields, secrets, hidden values, wrong types dropped; secrets removed from the entries", () => {
    const { changes, dropped } = assistant.validate([
        { field: "connector_sql", value: "true" },
        { field: "syncInterval", value: "60" },
        { field: "syncInterval", value: 30 },
        { field: "loginMode", value: null },
        { field: "extensions", value: "csv, json" },
        { field: "ignored", value: ["https://a.example.org/"] },
        { field: "presetSearches", value: [] },
        { field: "sqlTables", add: { client: "hana", connection: { host: "hana.example.org", password: "pw", hanaTenant: "T1" }, table: "S.T" } },
        { field: "sqlTables", index: 0, set: { connection: { host: "pg2.example.org", password: "***" } } },
        { field: "nope", value: 1 },
        { field: "pgPassword", value: "x" },
        { field: "managementSecret", value: "x" },
        { field: "mongo", value: "mongodb://***@db.example.org/qes" },
        { field: "syncInterval", value: "soon" },
        { field: "loginMode", value: "never" },
        { field: "extensions", value: ["xml"] },
        { field: "driver", value: "x" },
        { field: "sqlTables", index: 5, set: {} },
        { field: "sqlTables", value: [] },
        "nonsense"
    ], CATALOG, VALUES)
    assert.deepEqual(changes.map(c => [c.field, "value" in c ? c.value : c.add ?? c.set]), [
        ["connector_sql", true],
        ["syncInterval", 30],
        ["loginMode", null],
        ["extensions", ["csv", "json"]],
        ["ignored", ["https://a.example.org/"]],
        ["presetSearches", []],
        ["sqlTables", { client: "hana", connection: { host: "hana.example.org", hanaTenant: "T1" }, table: "S.T" }],
        ["sqlTables", { connection: { host: "pg2.example.org" } }]
    ])
    assert.deepEqual(changes.find(c => c.add).removed, ["connection.password"])
    assert.equal(changes.find(c => c.set).index, 0)
    assert.equal(changes[0].label, "Databases and tables")
    assert.deepEqual(dropped.map(d => d.field), ["nope", "pgPassword", "managementSecret", "mongo", "syncInterval", "loginMode", "extensions", "driver", "sqlTables", "sqlTables", "?"])
})

test("complete, OpenAI compatible: chat/completions with the system message and the key as Bearer; Azure: api-key too", async () => {
    const calls = []
    const fetch = async (url, init) => { calls.push({ url, init }); return new Response(JSON.stringify({ choices: [{ message: { content: "hi" } }] }), { status: 200 }) }
    const answer = await assistant.complete({ provider: "openai", url: "http://llm.example.org/v1/", model: "m1", apiKey: "K1", options: { temperature: 0 } }, "SYS", [{ role: "user", content: "Q" }], { fetch })
    assert.equal(answer, "hi")
    assert.equal(calls[0].url, "http://llm.example.org/v1/chat/completions")
    assert.equal(calls[0].init.headers.authorization, "Bearer K1")
    assert.deepEqual(JSON.parse(calls[0].init.body), { model: "m1", messages: [{ role: "system", content: "SYS" }, { role: "user", content: "Q" }], temperature: 0 })
    await assistant.complete({ provider: "openai", url: "https://r.openai.azure.com/openai/v1", model: "m", apiKey: "K2" }, "S", [], { fetch })
    assert.equal(calls[1].init.headers["api-key"], "K2")
    // no key (a local model): no authorization header; the default url
    await assistant.complete({ provider: "openai", model: "m" }, "S", [], { fetch })
    assert.equal(calls[2].url, "https://api.openai.com/v1/chat/completions")
    assert.ok(!("authorization" in calls[2].init.headers))
})

test("complete, Anthropic: v1/messages with system, max_tokens, x-api-key and anthropic-version; the text parts joined", async () => {
    let call
    const fetch = async (url, init) => { call = { url, init }; return new Response(JSON.stringify({ content: [{ type: "text", text: "a" }, { type: "tool_use" }, { type: "text", text: "b" }] }), { status: 200 }) }
    assert.equal(await assistant.complete({ provider: "anthropic", model: "c1", apiKey: "K3" }, "SYS", [{ role: "user", content: "Q" }], { fetch }), "ab")
    assert.equal(call.url, "https://api.anthropic.com/v1/messages")
    assert.equal(call.init.headers["x-api-key"], "K3")
    assert.equal(call.init.headers["anthropic-version"], "2023-06-01")
    assert.deepEqual(JSON.parse(call.init.body), { model: "c1", max_tokens: 4096, system: "SYS", messages: [{ role: "user", content: "Q" }] })
})

test("complete: errors with the message of the provider and never the key; off, no model, unreachable", async () => {
    const fetch = async () => new Response(JSON.stringify({ error: { message: "invalid key SECRETKEY" } }), { status: 401 })
    await assert.rejects(assistant.complete({ provider: "openai", model: "m", apiKey: "SECRETKEY" }, "S", [], { fetch }), error => {
        assert.match(error.message, /openai 401: invalid key \*\*\*/)
        assert.ok(!error.message.includes("SECRETKEY"))
        return true
    })
    await assert.rejects(assistant.complete({ provider: "" }, "S", []), /the assistant is off/)
    await assert.rejects(assistant.complete({ provider: "other", model: "m" }, "S", []), /unknown provider/)
    await assert.rejects(assistant.complete({ provider: "anthropic" }, "S", []), /the model is missing/)
    await assert.rejects(assistant.complete({ provider: "openai", model: "m" }, "S", [], { fetch: async () => { throw new TypeError("fetch failed") } }), /not reachable/)
})

test("ask: the history (from the first user message, the last 12), the prompt without secrets, the answer checked", async () => {
    let seen
    const complete = async (settings, system, messages) => {
        seen = { settings, system, messages }
        return JSON.stringify({ reply: "Ok", changes: [{ field: "connector_sql", value: true }, { field: "pgPassword", value: "x" }] })
    }
    const messages = [{ role: "assistant", content: "hello" }, ...Array.from({ length: 14 }, (_, i) => ({ role: i % 2 ? "assistant" : "user", content: `m${i}` }))]
    const answer = await assistant.ask(null, { ai: { provider: "openai", model: "m", apiKey: "K" }, catalog: CATALOG, values: VALUES, messages, lang: "en" }, { complete })
    assert.deepEqual(answer, { reply: "Ok", changes: [{ field: "connector_sql", label: "Databases and tables", step: "Data sources", value: true }], dropped: [{ field: "pgPassword", reason: "a secret: the user types it" }] })
    assert.equal(seen.messages[0].role, "user")
    assert.ok(seen.messages.length <= 12)
    assert.ok(!seen.system.includes("S3CRET"))
    await assert.rejects(assistant.ask(null, { messages: [] }, { complete }), /write what you need/)
})

test("the key not in the form: the one of the config of the Query-Engine (also computed there)", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-assistant-"))
    fs.mkdirSync(path.join(root, "Query-Engine"))
    fs.writeFileSync(path.join(root, "Query-Engine", "secrets.js"), `module.exports = { aiKey: "FROMFILE" }`)
    fs.writeFileSync(path.join(root, "Query-Engine", "config.js"), `const secrets = require("./secrets.js")\nmodule.exports = { ai: { provider: "openai", apiKey: secrets.aiKey } }`)
    assert.equal(assistant.apiKeyOf(root), "FROMFILE")
    assert.equal(assistant.settingsOf(root, { apiKey: "" }).apiKey, "FROMFILE")
    assert.equal(assistant.settingsOf(root, { apiKey: "FORM" }).apiKey, "FORM")
    assert.equal(assistant.apiKeyOf(os.tmpdir()), "")
    const result = await assistant.test(root, { provider: "openai", model: "m1" }, { complete: async settings => settings.apiKey == "FROMFILE" ? "OK" : "no" })
    assert.equal(result, "m1: OK")
    fs.rmSync(root, { recursive: true, force: true })
})

test("POST /api/assistant: the answer of the LLM checked; an error as 400; refused from another site", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-assistant-server-"))
    let answer = JSON.stringify({ reply: "Turned on", changes: [{ field: "connector_sql", value: true }] })
    const server = createServer(root, { onQuit: () => { }, complete: async () => { if (answer instanceof Error) throw answer; return answer } })
    const port = await listen(server, 4970)
    const post = (body, headers = {}) => new Promise((resolve, reject) => {
        const req = http.request(`http://127.0.0.1:${port}/api/assistant`, { method: "POST", headers: { "Content-Type": "application/json", ...headers } }, res => {
            let text = ""
            res.on("data", c => { text += c })
            res.on("end", () => resolve({ status: res.statusCode, json: JSON.parse(text) }))
        })
        req.on("error", reject)
        req.end(JSON.stringify(body))
    })
    const body = { ai: { provider: "openai", model: "m" }, catalog: CATALOG, values: VALUES, messages: [{ role: "user", content: "turn on SQL" }] }
    const ok = await post(body)
    assert.equal(ok.status, 200)
    assert.equal(ok.json.reply, "Turned on")
    assert.deepEqual(ok.json.changes.map(c => c.field), ["connector_sql"])
    answer = new Error("openai 401: bad key")
    assert.deepEqual(await post(body), { status: 400, json: { error: "openai 401: bad key" } })
    assert.equal((await post(body, { Origin: "https://evil.example.org" })).status, 403)
    server.close()
    fs.rmSync(root, { recursive: true, force: true })
})

test("the wizard: the group of the assistant writes ai of the Query-Engine, with its Test button", () => {
    const window = {}
    const context = vm.createContext({ window, console })
    vm.runInContext(plugins.wizardScript(ROOT), context)
    vm.runInContext(fs.readFileSync(path.join(__dirname, "..", "ui", "fields.js"), "utf8"), context)
    const fields = window.SETUP_MODEL.STEPS.flatMap(step => step.fields)
    const target = id => JSON.parse(JSON.stringify(fields.find(f => f.id == id).targets || fields.find(f => f.id == id).keys))
    assert.deepEqual(target("aiProvider"), [["qe", "ai", "provider"]])
    assert.deepEqual(target("aiModel"), [["qe", "ai", "model"]])
    assert.deepEqual(target("aiApiKey"), [["qe", "ai", "apiKey"]])
    assert.deepEqual(target("aiTimeout"), [["qe", "ai", "timeout"]])
    assert.deepEqual(target("aiSearchEnabled"), [["qe", "ai", "search", "enabled"]])
    assert.deepEqual(target("aiSearchPersonalKeys"), [["qe", "ai", "search", "personalKeys"]])
    assert.deepEqual(target("aiSearchPerMinute"), [["qe", "ai", "search", "perMinute"]])
    const own = fields.find(f => f.id == "aiSearchPersonalKeys")
    assert.ok(!own.when({}) && own.when({ aiSearchEnabled: true }))
    assert.ok(fields.find(f => f.id == "aiProvider").options.some(o => o.value == "gemini"))
    assert.equal(fields.find(f => f.id == "aiApiKey").type, "password")
    const group = fields.find(f => f.check?.kind == "ai")
    assert.deepEqual(JSON.parse(JSON.stringify(group.check.params({ aiProvider: "anthropic", aiModel: "c", aiApiKey: "k", aiTimeout: 30 }))), { provider: "anthropic", model: "c", apiKey: "k", timeout: 30000 })
    assert.ok(!fields.find(f => f.id == "aiModel").when({}) && fields.find(f => f.id == "aiModel").when({ aiProvider: "openai" }))
})
