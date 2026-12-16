// The drivers of the SQL connector that are not installed with the suite (large, or needed by few): those of the
// plugins with optionalDriver (Snowflake, BigQuery, DuckDB, Exasol, Ignite, Vertica, SAP HANA, IBM Db2; ibm_db
// downloads the Db2 CLI driver from IBM). The wizard installs them on request, with npm, in the Source-Connector
// (it reads the tables) and in the Query-Engine (its Simple search) of this computer:
//   npm install --no-save --omit=dev <package>
// --no-save: package.json and package-lock.json do not change, so a later `npm ci` (or `npm install`) removes them
// again. Only the packages below can be installed: the request names a database, never a package.
// In Docker the image is built with them instead (build arg SQL_DRIVERS of the Dockerfiles, see docs/sql-connector.md).

const fs = require("fs")
const path = require("path")
const { spawn } = require("child_process")

// { client: package }: the databases of the plugins of the Source-Connector (Source-Connector/plugins/<id>) whose driver
// is optional (optionalDriver); a plugin removed or turned off is not listed
function optionalDrivers(root = path.join(__dirname, "..", "..")) {
    try {
        const { plugins } = require(path.join(root, "Source-Connector", "utils", "plugins"))
        const list = {}
        for (const plugin of plugins())
            for (const [client, definition] of Object.entries(plugin.sqlClients || {}))
                if (definition.optionalDriver && definition.driver)
                    list[client] = definition.driver
        return list
    }
    catch {
        return {}
    }
}
const DRIVERS = optionalDrivers()
const FOLDERS = { sc: "Source-Connector", qe: "Query-Engine" }
const TIMEOUT = 15 * 60 * 1000

const installed = (folder, name) => fs.existsSync(path.join(folder, "node_modules", ...name.split("/"), "package.json"))

// For each driver: its package and, per service folder that exists, whether it is installed there
function status(root) {
    const result = {}
    for (const [client, name] of Object.entries(DRIVERS)) {
        result[client] = { package: name }
        for (const [key, folder] of Object.entries(FOLDERS)) {
            const full = path.join(root, folder)
            if (fs.existsSync(path.join(full, "package.json")))
                result[client][key] = installed(full, name)
        }
    }
    return result
}

// npm install of one package in a folder: { ok, output } (the last lines of what npm wrote)
function runNpm(folder, name) {
    return new Promise(resolve => {
        let output = ""
        // on Windows npm is npm.cmd, which Node starts only through the shell (one command line: no user text in it,
        // the package is one of DRIVERS)
        const args = ["install", "--no-save", "--omit=dev", "--no-audit", "--no-fund", name]
        const child = process.platform == "win32"
            ? spawn(["npm", ...args].join(" "), { cwd: folder, shell: true, windowsHide: true })
            : spawn("npm", args, { cwd: folder })
        const timer = setTimeout(() => { output += "\ntimeout"; child.kill() }, TIMEOUT)
        const collect = chunk => { output = (output + chunk).slice(-8000) }
        child.stdout.on("data", collect)
        child.stderr.on("data", collect)
        child.on("error", error => { clearTimeout(timer); resolve({ ok: false, output: error.code == "ENOENT" ? "npm not found: is Node.js installed with npm?" : error.message }) })
        child.on("close", code => { clearTimeout(timer); resolve({ ok: code === 0, output: output.trim().split(/\r?\n/).slice(-15).join("\n") }) })
    })
}

// Installs the driver of `client` (snowflake / bigquery) where it is missing: { package, results: { sc, qe } }, each
// { ok, already?, output? }. run: the npm install (tests)
async function install(root, client, { run = runNpm } = {}) {
    const name = DRIVERS[client]
    if (!name)
        throw new Error(`no driver to install for "${client}": only ${Object.keys(DRIVERS).join(", ")}`)
    const results = {}
    // one after the other: two npm at the same time share the cache
    for (const [key, folder] of Object.entries(FOLDERS)) {
        const full = path.join(root, folder)
        if (!fs.existsSync(path.join(full, "package.json")))
            continue
        results[key] = installed(full, name) ? { ok: true, already: true } : await run(full, name)
        if (results[key].ok && !results[key].already && !installed(full, name))
            results[key] = { ok: false, output: `${results[key].output || ""}\n${name} is still missing`.trim() }
    }
    return { package: name, results }
}

module.exports = { DRIVERS, status, install }
