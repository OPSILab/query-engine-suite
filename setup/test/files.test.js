// lib/files.js: the files of the suite (separate or shared configuration), the save (checked, with backups).
const { test, describe, beforeEach, after } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const os = require("os")
const path = require("path")
const files = require("../lib/files")

const REPO = path.resolve(__dirname, "../..")
const base = fs.mkdtempSync(path.join(os.tmpdir(), "qes-setup-"))
let root
let count = 0

function suite() {
    root = path.join(base, String(count++))
    for (const dir of ["Source-Connector", "Query-Engine", "frontend"])
        fs.mkdirSync(path.join(root, dir), { recursive: true })
    fs.copyFileSync(path.join(REPO, "Source-Connector/config.template.js"), path.join(root, "Source-Connector/config.template.js"))
    fs.copyFileSync(path.join(REPO, "Query-Engine/config.template.js"), path.join(root, "Query-Engine/config.template.js"))
    fs.mkdirSync(path.join(root, "frontend/src/assets"), { recursive: true })
    fs.copyFileSync(path.join(REPO, "frontend/src/assets/config.template.json"), path.join(root, "frontend/src/assets/config.template.json"))
}
const write = (file, text) => { fs.mkdirSync(path.dirname(path.join(root, file)), { recursive: true }); fs.writeFileSync(path.join(root, file), text) }
const read = file => fs.readFileSync(path.join(root, file), "utf8")

beforeEach(suite)
after(() => fs.rmSync(base, { recursive: true, force: true }))

describe("loadState", () => {
    test("first install: nothing there, the values of the templates, files created when saved", () => {
        const state = files.loadState(root)
        assert.equal(state.layout, "separate")
        assert.deepEqual(Object.values(state.files).map(f => [f.file, f.exists, f.editable]), [
            ["Source-Connector/config.js", false, true], ["Query-Engine/config.js", false, true], ["frontend/src/assets/config.json", false, true]])
        assert.equal(state.files.sc.values.port, 3000)
        const { written } = files.save(root, { sc: [{ path: ["port"], value: 3100 }], fe: [{ path: ["enableAuthentication"], value: false }] })
        assert.deepEqual(written.map(w => [w.file, w.created]), [["Source-Connector/config.js", true], ["frontend/src/assets/config.json", true]])
        assert.match(read("Source-Connector/config.js"), /\n  port: 3100,/)
        assert.equal(JSON.parse(read("frontend/src/assets/config.json")).enableAuthentication, false)
        assert.equal(fs.existsSync(path.join(root, "Query-Engine/config.js")), false) // no change for it
    })

    test("shared: both config.js point to common/config.js (with its secrets.js): one file, computed values not touched", () => {
        write("Source-Connector/config.js", 'module.exports = require("../common/config.js");\n')
        write("Query-Engine/config.js", 'module.exports = require("../common/config.js")\n')
        write("common/secrets.js", 'module.exports = { mongo: "mongodb://u:p@db:27017/qes" }\n')
        write("common/config.js", 'const secrets = require("./secrets.js")\nmodule.exports = {\n  mongo: secrets.mongo, // from the secrets\n  sourceConnectorPort: 3000,\n  queryEnginePort: 3001\n}\n')
        const state = files.loadState(root)
        assert.equal(state.layout, "shared")
        assert.deepEqual([state.files.sc.target, state.files.sc.via, state.files.qe.target], ["common/config.js", "Source-Connector/config.js", "common/config.js"])
        assert.deepEqual(state.files.sc.values.mongo, { $computed: "secrets.mongo" })
        // the same path from sc and qe: written once
        const { written } = files.save(root, {
            sc: [{ path: ["queryEnginePort"], value: 3002 }, { path: ["managementSecret"], value: "s3" }],
            qe: [{ path: ["managementSecret"], value: "s3" }]
        })
        assert.equal(written.length, 1)
        assert.match(written[0].backup, /^setup\/backups\/\d{8}-\d{6}\/common\/config\.js$/)
        assert.equal(read(written[0].backup), 'const secrets = require("./secrets.js")\nmodule.exports = {\n  mongo: secrets.mongo, // from the secrets\n  sourceConnectorPort: 3000,\n  queryEnginePort: 3001\n}\n') // the old text
        assert.equal(fs.readdirSync(path.join(root, "common")).filter(name => name != "config.js" && name != "secrets.js").length, 0) // nothing else next to it
        assert.equal(read("common/config.js"), 'const secrets = require("./secrets.js")\nmodule.exports = {\n  mongo: secrets.mongo, // from the secrets\n  sourceConnectorPort: 3000,\n  queryEnginePort: 3002,\n  managementSecret: "s3"\n}\n')
        assert.equal(read("Source-Connector/config.js"), 'module.exports = require("../common/config.js");\n') // untouched
        assert.throws(() => files.save(root, { sc: [{ path: ["port"], value: 1 }], qe: [{ path: ["port"], value: 2 }] }), /two different values for port/)
    })

    test("a file that would not load is not written, nor the others", () => {
        write("Source-Connector/config.js", "module.exports = {\n  port: require(\"./missing.js\").port\n}\n")
        write("Query-Engine/config.js", "module.exports = { port: 3001 }\n")
        assert.throws(() => files.save(root, { sc: [{ path: ["a"], value: 1 }], qe: [{ path: ["port"], value: 3002 }] }), /does not load/)
        assert.equal(read("Query-Engine/config.js"), "module.exports = { port: 3001 }\n")
        assert.deepEqual(fs.readdirSync(path.join(root, "Source-Connector")).sort(), ["config.js", "config.template.js"]) // no trial file left
    })

    test("not editable: a config.js that is not an object; a redirect to a missing file", () => {
        write("Source-Connector/config.js", "module.exports = build()\n")
        write("Query-Engine/config.js", 'module.exports = require("./nowhere.js")\n')
        const state = files.loadState(root)
        assert.equal(state.files.sc.editable, false)
        assert.equal(state.files.qe.target, "Query-Engine/nowhere.js")
        assert.throws(() => files.save(root, { sc: [{ path: ["port"], value: 1 }] }), /cannot be changed|not an object/)
    })
})
