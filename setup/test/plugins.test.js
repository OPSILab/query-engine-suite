// lib/plugins.js and ui/fields.js: the fields of the plugins (Source-Connector/plugins/<id>/wizard.js) in the wizard -
// the databases of the SQL connector, their own fields, the connectors of the plugins; a plugin removed is not there
const { test } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const os = require("os")
const path = require("path")
const vm = require("vm")
const plugins = require("../lib/plugins")

const ROOT = path.join(__dirname, "..", "..")
// arrays and objects of the context of the model, as plain ones of this one
const plain = value => JSON.parse(JSON.stringify(value))
const FIELDS = fs.readFileSync(path.join(__dirname, "..", "ui", "fields.js"), "utf8")

// The model of the wizard (window.SETUP_MODEL) with the plugins of a root
function model(root) {
    const window = {}
    const context = vm.createContext({ window, console })
    vm.runInContext(plugins.wizardScript(root), context)
    vm.runInContext(FIELDS, context)
    const fields = window.SETUP_MODEL.STEPS.flatMap(step => step.fields || [])
    return { ...window.SETUP_MODEL, fields, sqlEntry: fields.find(f => f.id == "sqlTables").entry }
}

test("the plugins of the repository: every database in the editor of the SQL tables, the connectors of the plugins in Data sources", () => {
    const m = model(ROOT)
    const clients = m.sqlEntry.find(f => f.id == "client").options.map(o => o.value)
    assert.equal(clients[0], "postgres")
    for (const client of ["hana", "db2", "influxdb", "googlesheets", "hudi", "prometheus", "loki"])
        assert.ok(clients.includes(client), client)
    assert.deepEqual(plain(m.CONNECTORS.map(c => c.id)), ["minio", "orion", "api", "sql", "mongodb", "redis", "cassandra", "elasticsearch", "kafka"])
    assert.ok(m.fields.some(f => f.id == "kafkaTopics") && m.fields.some(f => f.id == "ssMaxKafkaMessages"))
    // a field of a plugin, shown only for its database
    const tenant = m.sqlEntry.find(f => f.id == "hanaTenant")
    assert.ok(tenant.when({ client: "hana" }) && !tenant.when({ client: "postgres" }))
    assert.ok(m.sqlEntry.find(f => f.id == "driver").when({ client: "hana" }))
})

test("only one plugin: only its database, no connector of the plugins, the checkbox of the databases for SQL only", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-wizard-"))
    fs.mkdirSync(path.join(root, "Source-Connector", "plugins", "hana"), { recursive: true })
    fs.copyFileSync(path.join(ROOT, "Source-Connector", "plugins", "hana", "wizard.js"), path.join(root, "Source-Connector", "plugins", "hana", "wizard.js"))
    const m = model(root)
    assert.deepEqual(plain(m.sqlEntry.find(f => f.id == "client").options.map(o => o.value)), ["hana"])
    assert.deepEqual(plain(m.CONNECTORS.map(c => c.id)), ["minio", "orion", "api", "sql"])
    assert.ok(!m.fields.some(f => f.id == "kafkaTopics"))
    assert.equal(m.fields.find(f => f.id == "ssDatabases").label.en, "In the databases of the sources (SQL), live")
    fs.rmSync(root, { recursive: true, force: true })
})

test("no plugins: the wizard still builds", () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-wizard-"))
    const m = model(root)
    assert.deepEqual(plain(m.sqlEntry.find(f => f.id == "client").options), [])
    fs.rmSync(root, { recursive: true, force: true })
})

test("the plugins turned off: every folder of the plugins, turned off ones too, with its name, written in both configurations", () => {
    const m = model(ROOT)
    const field = m.fields.find(f => f.id == "pluginsDisabled")
    assert.equal(field.type, "multi")
    assert.deepEqual(plain(field.targets), [["sc", "plugins", "disabled"], ["qe", "plugins", "disabled"]])
    const folders = fs.readdirSync(path.join(ROOT, "Source-Connector", "plugins")).sort()
    assert.deepEqual(plain(field.options.map(o => o.value)), folders)
    assert.equal(field.options.find(o => o.value == "hana").label.en, "SAP HANA")
    // a plugin that cannot be required: its folder name
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "qes-wizard-"))
    for (const [id, source] of [["good", `module.exports = { name: "Good one" }`], ["broken", `throw new Error("no")`], ["empty", null]]) {
        fs.mkdirSync(path.join(root, "Source-Connector", "plugins", id), { recursive: true })
        if (source) fs.writeFileSync(path.join(root, "Source-Connector", "plugins", id, "index.js"), source)
    }
    assert.deepEqual(plugins.allPlugins(root), [{ id: "broken", name: "broken" }, { id: "good", name: "Good one" }])
    fs.rmSync(root, { recursive: true, force: true })
})
