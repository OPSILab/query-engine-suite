// server.js: the API of the wizard, only from this computer.
const { test, before, after } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const os = require("os")
const path = require("path")
const http = require("http")
const { createServer, listen } = require("../server")

const REPO = path.resolve(__dirname, "../..")
const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-setup-server-"))
let server, base, quit = 0

before(async () => {
    for (const [dir, file] of [["Source-Connector", "config.template.js"], ["Query-Engine", "config.template.js"], ["frontend/src/assets", "config.template.json"]]) {
        fs.mkdirSync(path.join(root, dir), { recursive: true })
        fs.copyFileSync(path.join(REPO, dir, file), path.join(root, dir, file))
    }
    server = createServer(root, { onQuit: () => quit++ })
    const port = await listen(server, 4990)
    base = `http://127.0.0.1:${port}`
})
after(() => { server.close(); fs.rmSync(root, { recursive: true, force: true }) })

const request = (method, url, body, headers = {}) => new Promise((resolve, reject) => {
    const req = http.request(base + url, { method, headers: { "Content-Type": "application/json", ...headers } }, res => {
        let text = ""
        res.on("data", c => { text += c })
        res.on("end", () => resolve({ status: res.statusCode, type: res.headers["content-type"], text, json: () => JSON.parse(text) }))
    })
    req.on("error", reject)
    req.end(body ? JSON.stringify(body) : undefined)
})

test("the page and its files; nothing outside ui/", async () => {
    const page = await request("GET", "/")
    assert.equal(page.status, 200)
    assert.match(page.type, /text\/html/)
    assert.match(page.text, /fields\.js/)
    assert.equal((await request("GET", "/app.js")).status, 200)
    assert.equal((await request("GET", "/../lib/files.js")).status, 404)
    assert.equal((await request("GET", "/%2e%2e/server.js")).status, 404)
})

test("another Host (DNS rebinding): refused", async () => {
    assert.equal((await request("GET", "/api/state", undefined, { Host: "evil.example" })).status, 403)
    assert.equal((await request("GET", "/api/state", undefined, { Host: "localhost:4990" })).status, 200)
})

test("state, save, check, quit", async () => {
    const state = (await request("GET", "/api/state")).json()
    assert.equal(state.files.qe.values.port, 3000)
    const saved = await request("POST", "/api/save", { changes: { qe: [{ path: ["port"], value: 3001 }] } })
    assert.deepEqual(saved.json().written.map(w => w.file), ["Query-Engine/config.js"])
    assert.equal((await request("GET", "/api/state")).json().files.qe.values.port, 3001)
    const wrong = await request("POST", "/api/save", { changes: { qe: [{ path: [], value: 1 }] } })
    assert.equal(wrong.status, 400)
    const check = (await request("POST", "/api/check", { kind: "url", params: { url: base, path: "/" } })).json()
    assert.equal(check.ok, true)
    assert.equal((await request("POST", "/api/check", { kind: "postgres", params: { host: "127.0.0.1", port: 1 } })).json().ok, false)
    assert.equal((await request("POST", "/api/quit")).status, 200)
    await new Promise(resolve => setTimeout(resolve, 300))
    assert.equal(quit, 1)
})

test("a POST from the page of another site (its Origin): refused; from the wizard's own page: allowed", async () => {
    const port = new URL(base).port
    const evil = await request("POST", "/api/save", { changes: { qe: [{ path: ["port"], value: 9 }] } }, { Origin: "https://evil.example" })
    assert.equal(evil.status, 403)
    assert.equal((await request("POST", "/api/drivers", { client: "snowflake" }, { Origin: "null" })).status, 403)
    assert.equal((await request("POST", "/api/check", { kind: "url", params: { url: base, path: "/" } }, { Origin: `http://127.0.0.1:${Number(port) + 1}` })).status, 403)
    assert.equal((await request("POST", "/api/check", { kind: "url", params: { url: base, path: "/" } }, { Origin: base })).status, 200)
    assert.notEqual((await request("GET", "/api/state")).json().files.qe.values.port, 9)
})

test("drivers: status per service, install only of the known ones", async () => {
    const installs = []
    const own = createServer(root, { onQuit: () => { }, installDriver: async (r, client) => { installs.push(client); return { package: "snowflake-sdk", results: { sc: { ok: true } } } } })
    const port = await listen(own, 4970)
    const call = (method, url, body) => new Promise((resolve, reject) => {
        const req = http.request(`http://127.0.0.1:${port}${url}`, { method, headers: { "Content-Type": "application/json" } }, res => {
            let text = ""
            res.on("data", c => { text += c })
            res.on("end", () => resolve({ status: res.statusCode, json: () => JSON.parse(text) }))
        })
        req.on("error", reject)
        req.end(body ? JSON.stringify(body) : undefined)
    })
    try {
        const status = (await call("GET", "/api/drivers")).json()
        assert.deepEqual(status.bigquery, { package: "@google-cloud/bigquery" }) // no package.json in the test folders
        assert.equal((await call("POST", "/api/drivers", { client: "left-pad" })).status, 400)
        assert.equal((await call("POST", "/api/drivers", { client: "snowflake" })).json().package, "snowflake-sdk")
        assert.deepEqual(installs, ["snowflake"])
    }
    finally {
        own.close()
    }
})
