// Advanced search: the fields of the results, one of three options with dotted paths of fields (after unwrap, see
// services/unwrap.js: the paths of the unwrapped results). Only one of them in a request.
//
// ?select=b.c (several: b.c,b.e): only those fields, with their structure, as a MongoDB projection.
//   { a: 1, b: { c: [1, 2, 3], d: 3 } } -> { b: { c: [1, 2, 3] } }
//   - an array along the path: each of its objects with only the path (its other elements left out)
//   - a path not there: nothing of it; a result without any of them: {} (with the fields of the Query-Engine)
//   - a path below another one (b and b.c): the whole b
//   - _id stays, as in MongoDB (the frontend names the results after it)
//
// ?extract=b.c (one path): the result is the value of b.c, with the important fields of its document in onTopLevel.
//   { a: 1, source: "https://api/x", datePolled: "2026-11-30...", b: { c: [1, 2, 3], d: 3 } }
//     -> { value: [1, 2, 3], extractedFrom: "b.c", onTopLevel: { source: "https://api/x", datePolled: "2026-11-30..." } }
//   - an object: its fields (instead of value); anything else (a value, an array): { value }
//   - an array along the path: the values of its elements, as a list (as MongoDB reads a path); one per row: unwrap
//     the array first (unwrap + extract b.c on the rows)
//   - a result without the field: left out (the pages and the limits stay those of the documents)
//   - onTopLevel: the fields of queryOptions.onTopLevelFields (default ON_TOP_LEVEL) at the top of the document, and
//     for the records of an incremental API (apiConnectorConfig.apiUrls, by source) the dates of the request that
//     returned them (incrementalParams.startDateParam / endDateParam, added to the records by the Source-Connector).
//     With unwrap: those of the document, the "../" fields of the row (the most "../").
//
// ?narrow=b.c (several: b.c,b.e): only the selected field at its own level, its siblings left out, every other level
// as it is.
//   { a: 1, b: { c: [1, 2, 3], d: 3 } } -> { a: 1, b: { c: [1, 2, 3] } }
//   - several paths: the fields of all the paths ending at a level ({ a, b: { c, e } }); a path can go on below
//     another one (b and b.c: { b: { c } })
//   - an array along the path: each of its elements (json.b.c on a document of a JSON file: b.c of each row)
//   - an object on the path without the selected field: its siblings are left out all the same (b: {})
//   - a result without the object leading to the field (no b, or b not an object): as it is
//
// The fields the Query-Engine adds to a result (_collection, unWrappedFrom) always stay. Only the fields change: the
// pages and the limits are those of the documents (or of the unwrapped rows).

const config = require("../../config")
const { isPlainObject } = require("./unwrap")

const KEPT = ["_collection", "unWrappedFrom"]
const MODES = ["select", "extract", "narrow"]
// the important fields of a document, at its top level: API records (source, sourceId, datePolled), datapoints
// (source, fromUrl), MinIO files (name)
const ON_TOP_LEVEL = ["source", "sourceId", "fromUrl", "name", "datePolled"]

const badPath = (mode, path) => Object.assign(new Error(`${mode}: "${path}" is not a dotted path of fields (e.g. b.c)`), { status: 400 })

// The paths of an option (a text, comma-separated, or a list of them), trimmed, without the empty ones
function pathsOf(mode, raw) {
    if (raw === undefined || raw === null || raw === "")
        return []
    const texts = Array.isArray(raw) ? raw : [raw]
    if (texts.some(text => typeof text != "string"))
        throw Object.assign(new Error(`${mode} must be dotted paths of fields, comma-separated, e.g. b.c or b.c,b.e`), { status: 400 })
    const paths = texts.flatMap(text => text.split(",")).map(path => path.trim()).filter(path => path)
    for (const path of paths)
        if (path.split(".").some(segment => !segment.trim()))
            throw badPath(mode, path)
    return paths.map(path => path.split(".").map(segment => segment.trim()))
}

// The paths as a tree: { children: Map, leaf }
function treeOf(paths) {
    const root = { children: new Map(), leaf: false }
    for (const segments of paths) {
        let node = root
        for (const segment of segments) {
            if (!node.children.has(segment))
                node.children.set(segment, { children: new Map(), leaf: false })
            node = node.children.get(segment)
        }
        node.leaf = true
    }
    return root
}

// The option of a request (its query string): { mode, paths, tree } or undefined. More than one: 400.
function fieldsOption(query = {}) {
    const given = MODES.map(mode => ({ mode, paths: pathsOf(mode, query[mode]) })).filter(option => option.paths.length)
    if (given.length > 1)
        throw Object.assign(new Error(`only one of ${MODES.join(", ")} in a request`), { status: 400 })
    if (!given.length)
        return undefined
    const option = given[0]
    if (option.mode == "extract" && option.paths.length > 1)
        throw Object.assign(new Error("extract takes one path (several fields: select)"), { status: 400 })
    return { ...option, tree: treeOf(option.paths) }
}

// ---- narrow

function narrowValue(value, node, top) {
    if (Array.isArray(value))
        return value.map(element => narrowValue(element, node, false))
    if (!isPlainObject(value) || !node.children.size)
        return value
    // the level of a selected field: only the selected fields (and, at the top, those of the Query-Engine)
    const filtering = [...node.children.values()].some(child => child.leaf)
    const result = {}
    for (const [key, field] of Object.entries(value)) {
        const child = node.children.get(key)
        if (child)
            result[key] = narrowValue(field, child, false)
        else if (!filtering || (top && KEPT.includes(key)))
            result[key] = field
    }
    return result
}

// ---- select

const NOTHING = Symbol("nothing")

function selectValue(value, node) {
    if (node.leaf)
        return value
    if (Array.isArray(value))
        return value.map(element => selectValue(element, node)).filter(element => element !== NOTHING)
    if (!isPlainObject(value))
        return NOTHING
    const result = {}
    for (const [key, field] of Object.entries(value)) {
        const child = node.children.get(key)
        if (!child)
            continue
        const selected = selectValue(field, child)
        if (selected !== NOTHING)
            result[key] = selected
    }
    return result
}

function selectDocument(doc, tree) {
    if (!isPlainObject(doc))
        return doc
    const result = selectValue(doc, tree)
    for (const key of ["_id", ...KEPT])
        if (key in doc)
            result[key] = doc[key]
    return result
}

// ---- extract

// The value at a path; through the arrays, the list of the values of their elements. NOTHING: not there.
function valueAt(value, segments) {
    if (!segments.length)
        return value
    if (Array.isArray(value)) {
        const values = value.map(element => valueAt(element, segments)).filter(found => found !== NOTHING)
        return values.length ? values : NOTHING
    }
    if (!isPlainObject(value) || !Object.prototype.hasOwnProperty.call(value, segments[0]))
        return NOTHING
    return valueAt(value[segments[0]], segments.slice(1))
}

const escapeRegExp = text => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")

// The date params of the incremental API that a record comes from (its source: the url of the API, or of an element
// of a batch API)
function incrementalDateKeys(source) {
    if (typeof source != "string")
        return []
    const apis = Array.isArray(config.apiConnectorConfig?.apiUrls) ? config.apiConnectorConfig.apiUrls : []
    const api = apis.find(api => api?.incremental && typeof api.url == "string" &&
        (api.url === source || (api.url.includes("{batch}") && new RegExp("^" + api.url.split("{batch}").map(escapeRegExp).join(".*") + "$").test(source))))
    const params = api?.incrementalParams || {}
    return [...new Set([params.startDateParam, params.endDateParam])].filter(key => typeof key == "string" && key)
}

function onTopLevelFields() {
    const fields = config.queryOptions?.onTopLevelFields
    return Array.isArray(fields) ? fields.filter(field => typeof field == "string") : ON_TOP_LEVEL
}

// The fields of the document: the result itself, or, for an unwrapped row, its fields with the most "../"
function documentFields(doc) {
    if (typeof doc.unWrappedFrom != "string")
        return doc
    let prefix = ""
    for (const key of Object.keys(doc)) {
        const ups = key.match(/^(\.\.\/)+/)?.[0] || ""
        if (ups.length > prefix.length)
            prefix = ups
    }
    const fields = {}
    if (prefix)
        for (const [key, value] of Object.entries(doc))
            if (key.startsWith(prefix) && !key.slice(prefix.length).startsWith("../"))
                fields[key.slice(prefix.length)] = value
    return fields
}

function extractDocument(doc, segments) {
    if (!isPlainObject(doc))
        return NOTHING
    const value = valueAt(doc, segments)
    if (value === NOTHING)
        return NOTHING
    const top = documentFields(doc)
    const onTopLevel = {}
    for (const key of [...onTopLevelFields(), ...incrementalDateKeys(top.source)])
        if (key in top && !(key in onTopLevel))
            onTopLevel[key] = top[key]
    const result = { ...(isPlainObject(value) ? value : { value }), extractedFrom: segments.join("."), onTopLevel }
    for (const key of KEPT)
        if (key in doc)
            result[key] = doc[key]
    return result
}

// ---- a result, an answer

function applyFields(docs, option) {
    switch (option.mode) {
        case "narrow": return docs.map(doc => narrowValue(doc, option.tree, true))
        case "select": return docs.map(doc => selectDocument(doc, option.tree))
        case "extract": return docs.map(doc => extractDocument(doc, option.paths[0])).filter(doc => doc !== NOTHING)
    }
    return docs
}

// An Advanced search answer: the list, or a page ({ results, ... })
function fieldsAnswer(answer, option) {
    if (!option)
        return answer
    if (Array.isArray(answer))
        return applyFields(answer, option)
    if (answer && Array.isArray(answer.results))
        return { ...answer, results: applyFields(answer.results, option) }
    return answer
}

module.exports = { MODES, ON_TOP_LEVEL, fieldsOption, fieldsAnswer }
