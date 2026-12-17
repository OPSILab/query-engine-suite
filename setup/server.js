// The setup wizard of the Query Engine Suite: a page in the browser that writes the configuration files of the
// Source-Connector, of the Query-Engine and of the frontend (lib/files.js), keeping their comments.
//
//   setup.cmd (Windows) / ./setup.sh (Linux, macOS), or: node setup/server.js [--port 4999] [--no-browser]
//
// Only on this computer: it listens on 127.0.0.1 (never on the network), the browser opens by itself. Nothing to
// install: Node is enough (acorn, the JavaScript parser, is in vendor/). The "Test" buttons use the drivers of the
// Source-Connector / Query-Engine if their npm install has been done.

const http = require("http")
const fs = require("fs")
const path = require("path")
const { exec } = require("child_process")
const files = require("./lib/files")
const checks = require("./lib/checks")
const drivers = require("./lib/drivers")
const plugins = require("./lib/plugins")
const assistant = require("./lib/assistant")

const ROOT = path.resolve(__dirname, "..")
const UI = path.join(__dirname, "ui")
const HOST = "127.0.0.1"
const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml", ".png": "image/png" }

const argument = name => {
    const index = process.argv.indexOf(name)
    return index > 0 ? process.argv[index + 1] : undefined
}

function send(res, status, body, type = "application/json; charset=utf-8") {
    res.writeHead(status, { "Content-Type": type, "Cache-Control": "no-store" })
    res.end(type.startsWith("application/json") ? JSON.stringify(body) : body)
}

function readBody(req) {
    return new Promise((resolve, reject) => {
        let body = ""
        req.on("data", chunk => {
            body += chunk
            if (body.length > 5e6)
                reject(new Error("too large"))
        })
        req.on("end", () => {
            try {
                resolve(body ? JSON.parse(body) : {})
            }
            catch (error) {
                reject(error)
            }
        })
    })
}

// A POST sent by a page of another site (the browser adds its Origin): refused, so that a site open in the browser
// cannot save a configuration or install a driver through the wizard. Without Origin: not a browser.
function foreignOrigin(req) {
    const origin = req.headers.origin
    if (!origin)
        return false
    try {
        const { hostname, host } = new URL(origin)
        return !["127.0.0.1", "localhost"].includes(hostname) || host != String(req.headers.host || "")
    }
    catch {
        return true
    }
}

function createServer(root = ROOT, { onQuit = () => process.exit(0), installDriver = drivers.install, complete = assistant.complete } = {}) {
    return http.createServer(async (req, res) => {
        const url = new URL(req.url, `http://${HOST}`)
        // only pages of this computer: a request whose Host is not 127.0.0.1 / localhost (a DNS rebinding) is refused
        const hostHeader = String(req.headers.host || "").replace(/:\d+$/, "")
        if (!["127.0.0.1", "localhost"].includes(hostHeader))
            return send(res, 403, { error: "only from this computer" })
        if (req.method != "GET" && foreignOrigin(req))
            return send(res, 403, { error: "only from the pages of the wizard" })
        try {
            if (req.method == "GET" && url.pathname == "/api/state")
                return send(res, 200, files.loadState(root))
            if (req.method == "POST" && url.pathname == "/api/check") {
                const { kind, params } = await readBody(req)
                return send(res, 200, await checks.check(root, kind, params))
            }
            if (req.method == "POST" && url.pathname == "/api/save") {
                const { changes } = await readBody(req)
                try {
                    return send(res, 200, files.save(root, changes || {}))
                }
                catch (error) {
                    return send(res, 400, { error: error.message })
                }
            }
            if (req.method == "GET" && url.pathname == "/api/drivers")
                return send(res, 200, drivers.status(root))
            if (req.method == "POST" && url.pathname == "/api/drivers") {
                const { client } = await readBody(req)
                if (!drivers.DRIVERS[client])
                    return send(res, 400, { error: `no driver to install for "${client}"` })
                return send(res, 200, await installDriver(root, client))
            }
            // the assistant (lib/assistant.js): the changes proposed by the LLM for a request in words; nothing is written
            if (req.method == "POST" && url.pathname == "/api/assistant") {
                try {
                    return send(res, 200, await assistant.ask(root, await readBody(req), { complete }))
                }
                catch (error) {
                    return send(res, 400, { error: error.message })
                }
            }
            if (req.method == "POST" && url.pathname == "/api/quit") {
                send(res, 200, { ok: true })
                return setTimeout(onQuit, 200)
            }
            // the fields of the plugins (their wizard.js), before fields.js
            if (req.method == "GET" && url.pathname == "/plugins.js")
                return send(res, 200, plugins.wizardScript(root), TYPES[".js"])
            if (req.method == "GET") {
                const file = url.pathname == "/" ? "index.html" : url.pathname.replace(/^\/+/, "")
                const full = path.resolve(UI, file)
                if (!full.startsWith(UI + path.sep) || !fs.existsSync(full) || fs.statSync(full).isDirectory())
                    return send(res, 404, "Not found", "text/plain; charset=utf-8")
                return send(res, 200, fs.readFileSync(full), TYPES[path.extname(full)] || "application/octet-stream")
            }
            send(res, 405, { error: "method not allowed" })
        }
        catch (error) {
            send(res, 500, { error: error.message })
        }
    })
}

function openBrowser(address) {
    const command = process.platform == "win32" ? `start "" "${address}"`
        : process.platform == "darwin" ? `open "${address}"` : `xdg-open "${address}"`
    exec(command, error => {
        if (error)
            console.log(`  Open this address in the browser: ${address}`)
    })
}

// The first free port from `port` (the next ones if busy)
function listen(server, port, attempts = 20) {
    return new Promise((resolve, reject) => {
        const tryPort = p => {
            server.once("error", error => {
                if (error.code == "EADDRINUSE" && p < port + attempts)
                    tryPort(p + 1)
                else
                    reject(error)
            })
            server.listen(p, HOST, () => resolve(p))
        }
        tryPort(port)
    })
}

async function main() {
    const [major] = process.versions.node.split(".").map(Number)
    if (major < 18) {
        console.error(`Node ${process.versions.node} is too old: Node 18 or later is needed (https://nodejs.org)`)
        process.exit(1)
    }
    const server = createServer()
    const port = await listen(server, Number(argument("--port")) || 4999)
    const address = `http://${HOST}:${port}/`
    console.log("")
    console.log("  Query Engine Suite - setup wizard / configurazione guidata")
    console.log(`  ${address}`)
    console.log("  (only on this computer; close this window or press Ctrl+C to stop it)")
    console.log("")
    if (!process.argv.includes("--no-browser"))
        openBrowser(address)
}

if (require.main === module)
    main().catch(error => {
        console.error(error.message)
        process.exit(1)
    })

module.exports = { createServer, listen }
