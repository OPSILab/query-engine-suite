// lib/drivers.js: the drivers of Snowflake and BigQuery installed with npm where they are missing.
const { test } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const os = require("os")
const path = require("path")
const drivers = require("../lib/drivers")

function fakeRoot() {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-setup-drivers-"))
    for (const dir of ["Source-Connector", "Query-Engine"]) {
        fs.mkdirSync(path.join(root, dir), { recursive: true })
        fs.writeFileSync(path.join(root, dir, "package.json"), "{}")
    }
    return root
}
const put = (root, dir, name) => {
    fs.mkdirSync(path.join(root, dir, "node_modules", ...name.split("/")), { recursive: true })
    fs.writeFileSync(path.join(root, dir, "node_modules", ...name.split("/"), "package.json"), "{}")
}

test("status: per driver and service", () => {
    const root = fakeRoot()
    put(root, "Query-Engine", "@google-cloud/bigquery")
    assert.deepEqual(drivers.status(root), {
        snowflake: { package: "snowflake-sdk", sc: false, qe: false },
        bigquery: { package: "@google-cloud/bigquery", sc: false, qe: true },
        duckdb: { package: "@duckdb/node-api", sc: false, qe: false },
        exasol: { package: "@exasol/exasol-driver-ts", sc: false, qe: false },
        ignite: { package: "apache-ignite-client", sc: false, qe: false },
        vertica: { package: "vertica-nodejs", sc: false, qe: false },
        hana: { package: "hdb", sc: false, qe: false },
        db2: { package: "ibm_db", sc: false, qe: false }
    })
    fs.rmSync(root, { recursive: true, force: true })
})

test("install: only where missing, a failure with what npm said, unknown clients refused", async () => {
    const root = fakeRoot()
    put(root, "Query-Engine", "@google-cloud/bigquery")
    const runs = []
    const result = await drivers.install(root, "bigquery", { run: async (folder, name) => { runs.push([path.basename(folder), name]); put(root, path.basename(folder), name); return { ok: true, output: "added 120 packages" } } })
    assert.deepEqual(runs, [["Source-Connector", "@google-cloud/bigquery"]])
    assert.deepEqual(result, { package: "@google-cloud/bigquery", results: { sc: { ok: true, output: "added 120 packages" }, qe: { ok: true, already: true } } })
    const failed = await drivers.install(root, "snowflake", { run: async () => ({ ok: false, output: "npm ERR! network" }) })
    assert.deepEqual(failed.results.sc, { ok: false, output: "npm ERR! network" })
    // npm said ok but the package is not there
    const missing = await drivers.install(root, "snowflake", { run: async () => ({ ok: true, output: "up to date" }) })
    assert.equal(missing.results.qe.ok, false)
    assert.match(missing.results.qe.output, /snowflake-sdk is still missing/)
    await assert.rejects(drivers.install(root, "left-pad"), /no driver to install/)
    fs.rmSync(root, { recursive: true, force: true })
})
