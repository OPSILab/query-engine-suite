// The files that the Query-Engine and the Source-Connector share (the same code in both: the HTTP client, the
// databases read by the Source-Connector's connectors and by the Simple search) must stay the same. Checked when the
// Source-Connector is next to the Query-Engine (the repository of the suite); skipped otherwise.
const { test } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")

const SHARED = ["utils/httpClient.js", "utils/sqlClients.js", "utils/nosqlClients.js", "utils/sourceOrigins.js", "utils/parquetFiles.js", "utils/dataMapper.js", "utils/dmmEndpoints.js", "utils/tableSources.js", "utils/sqlCommon.js", "utils/plugins.js"]
const here = path.join(__dirname, "..")
const sourceConnector = path.join(here, "..", "Source-Connector")

test("the shared files are the same in the Source-Connector", t => {
    if (!fs.existsSync(path.join(sourceConnector, "package.json")))
        return t.skip("no Source-Connector next to the Query-Engine")
    const text = file => fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n")
    for (const file of SHARED)
        assert.equal(text(path.join(here, file)), text(path.join(sourceConnector, file)), `${file} differs: copy it from one to the other`)
})

// the plugins (plugins/<id>): the same folders and files in both services
test("the plugins are the same in the Source-Connector", t => {
    if (!fs.existsSync(path.join(sourceConnector, "package.json")))
        return t.skip("no Source-Connector next to the Query-Engine")
    const files = root => {
        const list = []
        const walk = dir => {
            if (!fs.existsSync(dir))
                return
            for (const entry of fs.readdirSync(dir, { withFileTypes: true }))
                entry.isDirectory() ? walk(path.join(dir, entry.name)) : list.push(path.relative(root, path.join(dir, entry.name)).split(path.sep).join("/"))
        }
        walk(root)
        return list.sort()
    }
    const ours = files(path.join(here, "plugins")), theirs = files(path.join(sourceConnector, "plugins"))
    assert.deepEqual(ours, theirs, "copy the plugins folder from one service to the other (or delete the plugin in both)")
    const text = file => fs.readFileSync(file, "utf8").replace(/\r\n/g, "\n")
    for (const file of ours)
        assert.equal(text(path.join(here, "plugins", file)), text(path.join(sourceConnector, "plugins", file)), `plugins/${file} differs: copy it from one to the other`)
})
