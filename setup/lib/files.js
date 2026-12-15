// The files the wizard configures, under the folder of the suite (root):
//   sc  Source-Connector/config.js       (template Source-Connector/config.template.js)
//   qe  Query-Engine/config.js           (template Query-Engine/config.template.js)
//   fe  frontend/src/assets/config.json  (template frontend/src/assets/config.template.json; the docker-compose of the frontend
//                                         mounts it in the container)
// A config.js that is only `module.exports = require("../common/config.js")` is followed: when both point to the same
// file the configuration is shared (layout "shared": one file, the ports as sourceConnectorPort / queryEnginePort).
// A file that does not exist yet is made from its template when saved.
//
// save(): every file checked before it is written - JavaScript loaded by Node in its own process, from its folder
// (its require("./secrets.js") work) -, the old ones kept in setup/backups/<date>-<time>/ with their path (e.g.
// setup/backups/20261215-103000/common/config.js), out of the folders of the services; nothing written if one is wrong.

const fs = require("fs")
const path = require("path")
const { execFileSync } = require("child_process")
const configFile = require("./configFile")

const FILES = {
    sc: { name: "Source-Connector", file: "Source-Connector/config.js", template: "Source-Connector/config.template.js", kind: "js" },
    qe: { name: "Query-Engine", file: "Query-Engine/config.js", template: "Query-Engine/config.template.js", kind: "js" },
    fe: { name: "Frontend", file: "frontend/src/assets/config.json", template: "frontend/src/assets/config.template.json", kind: "json" }
}

const read = file => fs.readFileSync(file, "utf8")

// The file holding the configuration of a config.js: itself, or the one it points to (at most 5 steps)
function targetOf(file) {
    let current = file
    for (let step = 0; step < 5; step++) {
        if (!fs.existsSync(current))
            return { target: current, exists: false, via: current == file ? undefined : file }
        const { redirect } = configFile.readValues(read(current))
        if (!redirect)
            return { target: current, exists: true, via: current == file ? undefined : file }
        current = path.resolve(path.dirname(current), redirect.endsWith(".js") || redirect.endsWith(".json") ? redirect : redirect + ".js")
    }
    return { target: current, exists: false, reason: "too many require() in a row" }
}

function valuesOf(kind, text) {
    if (kind == "json") {
        try {
            return { editable: true, values: JSON.parse(text) }
        }
        catch (error) {
            return { editable: false, reason: `not valid JSON: ${error.message}` }
        }
    }
    return configFile.readValues(text)
}

const relative = (root, file) => path.relative(root, file).split(path.sep).join("/")

// What the wizard shows: every file, its values (or those of its template), the layout
function loadState(root) {
    const files = {}
    for (const [id, spec] of Object.entries(FILES)) {
        const file = path.join(root, spec.file)
        const templateFile = path.join(root, spec.template)
        const template = fs.existsSync(templateFile) ? valuesOf(spec.kind, read(templateFile)) : { editable: false, reason: "template missing" }
        const { target, exists, via, reason: targetReason } = spec.kind == "js" ? targetOf(file) : { target: file, exists: fs.existsSync(file) }
        const current = exists ? valuesOf(spec.kind, read(target)) : undefined
        files[id] = {
            name: spec.name,
            file: relative(root, file),
            target: relative(root, target),
            via: via && relative(root, via),
            exists,
            editable: exists ? current.editable : template.editable && !targetReason,
            reason: exists ? current.reason : targetReason || template.reason,
            values: exists && current.editable ? current.values : template.values || {},
            templateValues: template.values || {}
        }
    }
    const shared = files.sc.target == files.qe.target
    return { root, layout: shared ? "shared" : "separate", files }
}

// The text of a file with its changes ([{ path, value }]); from its template when it does not exist
function changedText(root, id, changes, state) {
    const spec = FILES[id]
    const info = state.files[id]
    const target = path.join(root, info.target)
    const base = info.exists ? read(target) : read(path.join(root, spec.template))
    return spec.kind == "json" ? configFile.setJsonValues(base, changes) : configFile.setValues(base, changes)
}

// A config.js loaded by Node in its own process, from where it will be: an error is the message
function checkLoads(file) {
    try {
        execFileSync(process.execPath, ["-e", `require(${JSON.stringify(file)})`], { cwd: path.dirname(file), stdio: "pipe", timeout: 20000 })
    }
    catch (error) {
        const message = String(error.stderr || error.message).split("\n").find(line => /Error|error/.test(line)) || error.message
        throw new Error(message.trim())
    }
}

const stamp = () => new Date().toISOString().replace(/[-:]/g, "").replace("T", "-").slice(0, 15)

// The folder of the backups of one save: setup/backups/<date>-<time> (-2, -3... for two saves in the same second)
function backupFolder(root) {
    const base = path.join(root, "setup", "backups", stamp())
    let folder = base
    for (let n = 2; fs.existsSync(folder); n++)
        folder = `${base}-${n}`
    return folder
}

// changes: { sc: [{ path, value }], qe: [...], fe: [...] } -> { written: [{ file, backup, created }] }
function save(root, changes) {
    const state = loadState(root)
    // the same file for sc and qe (shared): their changes together; the same path twice must have the same value
    const byTarget = new Map()
    for (const id of Object.keys(FILES)) {
        const list = changes[id] || []
        if (!list.length)
            continue
        const info = state.files[id]
        if (!info.editable)
            throw new Error(`${info.file}: ${info.reason || "cannot be changed by the wizard"}`)
        const entry = byTarget.get(info.target) || { id, changes: [] }
        for (const change of list) {
            const same = entry.changes.find(c => JSON.stringify(c.path) == JSON.stringify(change.path))
            if (same && JSON.stringify(same.value) != JSON.stringify(change.value))
                throw new Error(`${info.target}: two different values for ${change.path.join(".")}`)
            if (!same)
                entry.changes.push(change)
        }
        byTarget.set(info.target, entry)
    }
    // every new text made and checked first: nothing written if one fails
    const prepared = []
    for (const [target, { id, changes: list }] of byTarget) {
        const file = path.join(root, target)
        const text = changedText(root, id, list, state)
        if (FILES[id].kind == "js") {
            const trial = file.replace(/\.js$/, "") + `.setup-check-${process.pid}.js`
            fs.writeFileSync(trial, text)
            try {
                checkLoads(trial)
            }
            catch (error) {
                throw new Error(`${target}: the new file does not load (${error.message}), nothing written`)
            }
            finally {
                fs.rmSync(trial, { force: true })
            }
        }
        else
            JSON.parse(text)
        prepared.push({ file, target, text, exists: fs.existsSync(file) })
    }
    const written = []
    const backupDir = backupFolder(root)
    for (const { file, target, text, exists } of prepared) {
        let backup
        if (exists) {
            backup = path.join(backupDir, path.relative(root, file))
            fs.mkdirSync(path.dirname(backup), { recursive: true })
            fs.copyFileSync(file, backup)
        }
        else
            fs.mkdirSync(path.dirname(file), { recursive: true })
        fs.writeFileSync(file, text)
        written.push({ file: target, backup: backup && relative(root, backup), created: !exists })
    }
    return { written }
}

module.exports = { FILES, loadState, save, targetOf }
