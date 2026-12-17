// The "Test" buttons of the wizard: can the services be reached with what was typed? With the drivers of the
// Source-Connector / Query-Engine when they are installed (npm install done: a real login and a query), else only the
// network (the port answers). Each check -> { ok, message, detail? }; never throws.

const net = require("net")
const http = require("http")
const https = require("https")
const path = require("path")

const TIMEOUT = 6000

// A driver of the Source-Connector or of the Query-Engine, if installed
function driver(root, name) {
    try {
        return require(require.resolve(name, { paths: [path.join(root, "Source-Connector"), path.join(root, "Query-Engine")] }))
    }
    catch {
        return undefined
    }
}

function tcp(host, port) {
    return new Promise(resolve => {
        const socket = net.connect({ host, port: Number(port), timeout: TIMEOUT })
        const done = result => { socket.destroy(); resolve(result) }
        socket.on("connect", () => done({ ok: true }))
        socket.on("timeout", () => done({ ok: false, error: "no answer (timeout)" }))
        socket.on("error", error => done({ ok: false, error: error.code || error.message }))
    })
}

// A GET (any answer: reachable) -> { status, body } or { error }
function get(url, headers = {}) {
    return new Promise(resolve => {
        let client
        try {
            client = new URL(url).protocol == "https:" ? https : http
        }
        catch {
            return resolve({ error: "not a valid url" })
        }
        const request = client.get(url, { headers, timeout: TIMEOUT, rejectUnauthorized: false }, response => {
            let body = ""
            response.setEncoding("utf8")
            response.on("data", chunk => { if (body.length < 100000) body += chunk })
            response.on("end", () => resolve({ status: response.statusCode, body }))
        })
        request.on("timeout", () => { request.destroy(); resolve({ error: "no answer (timeout)" }) })
        request.on("error", error => resolve({ error: error.code || error.message }))
    })
}

function post(url, form) {
    return new Promise(resolve => {
        let target
        try {
            target = new URL(url)
        }
        catch {
            return resolve({ error: "not a valid url" })
        }
        const body = new URLSearchParams(form).toString()
        const request = (target.protocol == "https:" ? https : http).request(target, {
            method: "POST", timeout: TIMEOUT, rejectUnauthorized: false,
            headers: { "Content-Type": "application/x-www-form-urlencoded", "Content-Length": Buffer.byteLength(body) }
        }, response => {
            let text = ""
            response.on("data", chunk => { text += chunk })
            response.on("end", () => resolve({ status: response.statusCode, body: text }))
        })
        request.on("timeout", () => { request.destroy(); resolve({ error: "no answer (timeout)" }) })
        request.on("error", error => resolve({ error: error.code || error.message }))
        request.end(body)
    })
}

const ok = (message, detail) => ({ ok: true, message, ...(detail ? { detail } : {}) })
const fail = (message, detail) => ({ ok: false, message, ...(detail ? { detail } : {}) })
const errorText = error => String(error?.message || error).replace(/\/\/[^@/]*@/g, "//***@")

async function mongo(root, { url }) {
    if (!url)
        return fail("url missing")
    const mongoose = driver(root, "mongoose")
    if (mongoose) {
        const client = new mongoose.mongo.MongoClient(url, { serverSelectionTimeoutMS: TIMEOUT })
        try {
            await client.connect()
            const info = await client.db().admin().command({ buildInfo: 1 }).catch(() => ({}))
            return ok(`MongoDB ${info.version || ""}`.trim(), `database: ${client.db().databaseName}`)
        }
        catch (error) {
            return fail(errorText(error))
        }
        finally {
            await client.close().catch(() => { })
        }
    }
    const match = String(url).match(/^mongodb(?:\+srv)?:\/\/(?:[^@/]*@)?([^/,:?]+)(?::(\d+))?/)
    if (!match)
        return fail("not a mongodb:// url")
    const result = await tcp(match[1], match[2] || 27017)
    return result.ok ? ok("the port answers", "login not checked: npm install in the Source-Connector to check it") : fail(result.error)
}

async function postgres(root, { host, port, user, password, database }) {
    if (!host)
        return fail("host missing")
    const pg = driver(root, "pg")
    if (pg) {
        const client = new pg.Client({ host, port: Number(port) || 5432, user, password, database, connectionTimeoutMillis: TIMEOUT })
        try {
            await client.connect()
            const { rows } = await client.query("SELECT version()")
            return ok(String(rows[0]?.version || "PostgreSQL").split(" on ")[0])
        }
        catch (error) {
            return fail(errorText(error))
        }
        finally {
            await client.end().catch(() => { })
        }
    }
    const result = await tcp(host, port || 5432)
    return result.ok ? ok("the port answers", "login not checked: npm install in the Source-Connector to check it") : fail(result.error)
}

async function minio(root, { endPoint, port, useSSL, accessKey, secretKey }) {
    if (!endPoint)
        return fail("endPoint missing")
    const Minio = driver(root, "minio")
    if (Minio && accessKey) {
        try {
            const client = new Minio.Client({ endPoint, port: Number(port) || (useSSL ? 443 : 9000), useSSL: !!useSSL, accessKey, secretKey })
            const buckets = await Promise.race([client.listBuckets(), new Promise((_, reject) => setTimeout(() => reject(new Error("no answer (timeout)")), TIMEOUT))])
            return ok(`MinIO: ${buckets.length} bucket(s)`, buckets.slice(0, 10).map(b => b.name).join(", "))
        }
        catch (error) {
            return fail(errorText(error))
        }
    }
    const answer = await get(`${useSSL ? "https" : "http"}://${endPoint}:${Number(port) || (useSSL ? 443 : 9000)}/minio/health/live`)
    if (answer.error)
        return fail(answer.error)
    return answer.status == 200 ? ok("MinIO answers", "keys not checked") : fail(`HTTP ${answer.status}`)
}

async function keycloak(root, { idmHost, authRealm, clientId, username, password }) {
    if (!idmHost)
        return fail("Keycloak url missing")
    const realm = `${String(idmHost).replace(/\/+$/, "")}/realms/${authRealm || "master"}`
    const discovery = await get(`${realm}/.well-known/openid-configuration`)
    if (discovery.error)
        return fail(discovery.error)
    if (discovery.status != 200)
        return fail(`HTTP ${discovery.status}: is the realm right? (${realm})`)
    if (!username)
        return ok("the realm exists", "user not checked (no user)")
    const token = await post(`${realm}/protocol/openid-connect/token`, { grant_type: "password", client_id: clientId || "", username, password: password || "" })
    if (token.error)
        return fail(token.error)
    if (token.status == 200)
        return ok("the realm exists, the user logs in")
    let reason = ""
    try {
        reason = JSON.parse(token.body).error_description || ""
    }
    catch { }
    return fail(`the realm exists, the login fails (HTTP ${token.status}${reason ? ": " + reason : ""})`)
}

// The public key of the realm (RS256), the one the backends verify the tokens with (authConfig.publicKey): read from
// the realm itself (GET <idmHost>/realms/<realm>, field public_key), as a PEM. { ok, message, value }
async function realmKey(root, { idmHost, authRealm }) {
    if (!idmHost)
        return fail("Keycloak url missing")
    const realm = `${String(idmHost).replace(/\/+$/, "")}/realms/${authRealm || "master"}`
    const answer = await get(realm)
    if (answer.error)
        return fail(answer.error)
    if (answer.status != 200)
        return fail(`HTTP ${answer.status}: is the realm right? (${realm})`)
    let key
    try {
        key = JSON.parse(answer.body).public_key
    }
    catch { }
    if (!key)
        return fail("the realm does not give its public key")
    return { ...ok("public key of the realm read"), value: pem(key) }
}

// A public key as PEM: the base64 Keycloak shows (Realm settings > Keys > RS256 > Public key) gets its header
function pem(key) {
    const text = String(key || "").trim()
    if (!text || text.includes("-----BEGIN"))
        return text
    const body = text.replace(/\s+/g, "")
    return `-----BEGIN PUBLIC KEY-----\n${body.match(/.{1,64}/g).join("\n")}\n-----END PUBLIC KEY-----`
}

// Any service by its url (Data Model Mapper, Orion...): it answers HTTP
async function url(root, { url, path: suffix = "" }) {
    if (!url)
        return fail("url missing")
    const answer = await get(String(url).replace(/\/+$/, "") + suffix)
    if (answer.error)
        return fail(answer.error)
    return answer.status < 500 ? ok(`it answers (HTTP ${answer.status})`) : fail(`HTTP ${answer.status}`)
}

// The assistant: one short request to its LLM (lib/assistant.js)
async function ai(root, params) {
    return ok(await require("./assistant").test(root, params))
}

const CHECKS = { mongo, postgres, minio, keycloak, realmKey, url, ai }

async function check(root, kind, params = {}) {
    const run = CHECKS[kind]
    if (!run)
        return fail(`unknown check ${kind}`)
    try {
        return await run(root, params)
    }
    catch (error) {
        return fail(errorText(error))
    }
}

module.exports = { check, CHECKS, pem }
