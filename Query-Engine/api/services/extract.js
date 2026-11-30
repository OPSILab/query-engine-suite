// Advanced search with ?extract=b.c: the results with only the selected field at its own level. The other fields of
// the object holding it (its siblings) are left out; every other level stays as it is.
// E.g. extract "b.c": { a: 1, b: { c: [1, 2, 3], d: 3 } } -> { a: 1, b: { c: [1, 2, 3] } }
//   - several paths (?extract=b.c,b.e or ?extract=b.c&extract=b.e): the fields kept at one level are those of all the
//     paths ending there ({ a, b: { c, e } }); a path can go on below another one (b and b.c: { b: { c } })
//   - an array along the path: each of its elements (json.b.c on a document of a JSON file: b.c of each row)
//   - an object on the path without the selected field: its siblings are left out all the same (b: {})
//   - a result without the object leading to the field (no b, or b not an object): as it is
//   - the fields the Query-Engine adds to a result (_collection, unWrappedFrom) always stay
// After unwrap (services/unwrap.js): the path is the one of the unwrapped results (b.c of the rows, not json.b.c).
// Only the fields of the results change: their number, the pages and the limits stay the same.

const { isPlainObject } = require("./unwrap")

const KEPT = ["_collection", "unWrappedFrom"]

// The paths of ?extract (a text, comma-separated, or a list of them) -> a tree { children: Map, leaf }; none: undefined
function extractTree(raw) {
    if (raw === undefined || raw === null || raw === "")
        return undefined
    const texts = Array.isArray(raw) ? raw : [raw]
    if (texts.some(text => typeof text != "string"))
        throw Object.assign(new Error("extract must be dotted paths of fields, comma-separated, e.g. b.c or b.c,b.e"), { status: 400 })
    const paths = texts.flatMap(text => text.split(",")).map(path => path.trim()).filter(path => path)
    if (!paths.length)
        return undefined
    const root = { children: new Map(), leaf: false }
    for (const path of paths) {
        const segments = path.split(".")
        if (segments.some(segment => !segment.trim()))
            throw Object.assign(new Error(`extract: "${path}" is not a dotted path of fields (e.g. b.c)`), { status: 400 })
        let node = root
        for (const segment of segments.map(s => s.trim())) {
            if (!node.children.has(segment))
                node.children.set(segment, { children: new Map(), leaf: false })
            node = node.children.get(segment)
        }
        node.leaf = true
    }
    return root
}

function extractValue(value, node, top) {
    if (Array.isArray(value))
        return value.map(element => extractValue(element, node, false))
    if (!isPlainObject(value) || !node.children.size)
        return value
    // the level of a selected field: only the selected fields (and, at the top, those of the Query-Engine)
    const filtering = [...node.children.values()].some(child => child.leaf)
    const result = {}
    for (const [key, field] of Object.entries(value)) {
        const child = node.children.get(key)
        if (child)
            result[key] = extractValue(field, child, false)
        else if (!filtering || (top && KEPT.includes(key)))
            result[key] = field
    }
    return result
}

const extractDocument = (doc, tree) => tree ? extractValue(doc, tree, true) : doc

// An Advanced search answer: the list, or a page ({ results, ... })
function extractAnswer(answer, tree) {
    if (!tree)
        return answer
    if (Array.isArray(answer))
        return answer.map(doc => extractDocument(doc, tree))
    if (answer && Array.isArray(answer.results))
        return { ...answer, results: answer.results.map(doc => extractDocument(doc, tree)) }
    return answer
}

module.exports = { extractTree, extractDocument, extractAnswer }
