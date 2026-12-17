// The fields of the plugins in the guided setup: the wizard.js of every plugin of the Source-Connector
// (Source-Connector/plugins/<id>/wizard.js), served together as /plugins.js before ui/fields.js. A plugin turned off
// (plugins.disabled in the config of the Source-Connector) or that cannot be loaded is left out, as the services do.

const fs = require("fs")
const path = require("path")

const PRELUDE = `// The plugins of the suite (setup/lib/plugins.js): SETUP_PLUGIN(id, make) for each one, read by ui/fields.js
window.SETUP_PLUGINS = []
function SETUP_PLUGIN(id, make) { window.SETUP_PLUGINS.push({ id, make }) }
`

// The ids of the plugins: those the Source-Connector loads (its registry), else every folder
function pluginIds(root) {
    const folder = path.join(root, "Source-Connector", "plugins")
    try {
        return require(path.join(root, "Source-Connector", "utils", "plugins")).plugins().map(plugin => plugin.id)
    }
    catch {
        return fs.existsSync(folder) ? fs.readdirSync(folder, { withFileTypes: true }).filter(e => e.isDirectory()).map(e => e.name).sort() : []
    }
}

// Every plugin folder, turned off ones too, with its name (for the field of the plugins turned off): [{ id, name }]
function allPlugins(root) {
    const folder = path.join(root, "Source-Connector", "plugins")
    const ids = fs.existsSync(folder) ? fs.readdirSync(folder, { withFileTypes: true }).filter(e => e.isDirectory() && fs.existsSync(path.join(folder, e.name, "index.js"))).map(e => e.name).sort() : []
    return ids.map(id => {
        try {
            const name = require(path.join(folder, id)).name
            return { id, name: typeof name == "string" ? name : id }
        }
        catch {
            return { id, name: id }
        }
    })
}

// The script: the prelude with every plugin folder (SETUP_PLUGIN_LIST), then the wizard.js of each plugin loaded that has one
function wizardScript(root) {
    const folder = path.join(root, "Source-Connector", "plugins")
    const parts = pluginIds(root)
        .filter(id => fs.existsSync(path.join(folder, id, "wizard.js")))
        .map(id => `\n// ---- plugins/${id}/wizard.js\n` + fs.readFileSync(path.join(folder, id, "wizard.js"), "utf8"))
    return PRELUDE + `window.SETUP_PLUGIN_LIST = ${JSON.stringify(allPlugins(root))}\n` + parts.join("")
}

module.exports = { wizardScript, pluginIds, allPlugins }
