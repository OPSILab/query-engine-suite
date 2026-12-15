// The configuration files read and changed by the setup wizard, keeping everything that is not changed as it is:
// comments, order, formatting, functions, values computed in the file (e.g. secrets.mongoPassword).
//
// config.js (Source-Connector, Query-Engine): JavaScript. Parsed with acorn (vendor/acorn.js, no npm install), never
// run. The object of `module.exports = { ... }` (or of `const config = { ... }; module.exports = config`) is the
// configuration; `module.exports = require("../common/config.js")` points to another file (followed).
//   readValues(text) -> { editable, reason, redirect, values }: the values written as literals (objects, arrays,
//     strings, numbers, true / false / null, 1000 * 60); anything else (a function, secrets.x, process.env.X) is
//     { $computed: "<its source>" } (shown, not changed unless asked)
//   setValue(text, path, value) -> the text with that value: only the text of that value replaced, or the property
//     added (with the objects missing on the way) after the last one of its object
//   removeValue(text, path) -> the text without that property (its lines, comma and comment after it)
// config.json (frontend): JSON, rewritten with the same indentation.

const acorn = require("../vendor/acorn")

const IDENTIFIER = /^[A-Za-z_$][A-Za-z0-9_$]*$/
const INDENT = "  "

// ---- reading

function parse(text) {
    return acorn.parse(text, { ecmaVersion: "latest", sourceType: "script", allowHashBang: true, allowReturnOutsideFunction: true })
}

const isModuleExports = node => node?.type == "MemberExpression" && !node.computed
    && node.object?.type == "Identifier" && node.object.name == "module" && node.property?.name == "exports"

const isRequire = node => node?.type == "CallExpression" && node.callee?.type == "Identifier" && node.callee.name == "require"
    && node.arguments.length == 1 && node.arguments[0].type == "Literal" && typeof node.arguments[0].value == "string"

// The object of the configuration: { root } | { redirect } | { reason }
function locate(ast) {
    let exported
    for (const statement of ast.body)
        if (statement.type == "ExpressionStatement" && statement.expression.type == "AssignmentExpression" && isModuleExports(statement.expression.left))
            exported = statement.expression.right
    if (!exported)
        return { reason: "no module.exports = ..." }
    if (exported.type == "ObjectExpression")
        return { root: exported }
    if (isRequire(exported))
        return { redirect: exported.arguments[0].value }
    if (exported.type == "Identifier") {
        let init
        for (const statement of ast.body)
            if (statement.type == "VariableDeclaration")
                for (const declarator of statement.declarations)
                    if (declarator.id.type == "Identifier" && declarator.id.name == exported.name)
                        init = declarator.init
        if (init?.type == "ObjectExpression")
            return { root: init }
        if (isRequire(init))
            return { redirect: init.arguments[0].value }
    }
    return { reason: "module.exports is not an object written in the file" }
}

const keyOf = property => property.type != "Property" || property.computed ? undefined
    : property.key.type == "Identifier" ? property.key.name
        : property.key.type == "Literal" ? String(property.key.value) : undefined

// The value of a node when it is written as a literal, else { $computed: source }
function valueOf(node, text) {
    const computed = () => ({ $computed: text.slice(node.start, node.end) })
    switch (node.type) {
        case "Literal":
            return node.regex ? computed() : node.value
        case "TemplateLiteral":
            return node.expressions.length ? computed() : node.quasis[0].value.cooked
        case "UnaryExpression": {
            const inner = valueOf(node.argument, text)
            if (typeof inner == "number" && (node.operator == "-" || node.operator == "+"))
                return node.operator == "-" ? -inner : inner
            if (node.operator == "!" && typeof inner != "object")
                return !inner
            return computed()
        }
        case "BinaryExpression": {
            const left = valueOf(node.left, text), right = valueOf(node.right, text)
            if (typeof left != "number" || typeof right != "number")
                return computed()
            switch (node.operator) {
                case "*": return left * right
                case "+": return left + right
                case "-": return left - right
                case "/": return left / right
            }
            return computed()
        }
        case "ArrayExpression":
            return node.elements.map(element => element === null ? null : element.type == "SpreadElement" ? { $computed: text.slice(element.start, element.end) } : valueOf(element, text))
        case "ObjectExpression": {
            const object = {}
            for (const property of node.properties) {
                const key = keyOf(property)
                if (key !== undefined)
                    object[key] = valueOf(property.value, text)
            }
            return object
        }
        default:
            return computed()
    }
}

function readValues(text) {
    let ast
    try {
        ast = parse(text)
    }
    catch (error) {
        return { editable: false, reason: `not valid JavaScript: ${error.message}` }
    }
    const { root, redirect, reason } = locate(ast)
    if (redirect)
        return { editable: false, redirect }
    if (!root)
        return { editable: false, reason }
    return { editable: true, values: valueOf(root, text) }
}

// ---- writing

const quoteKey = key => IDENTIFIER.test(key) ? key : JSON.stringify(key)
const isComputed = value => value !== null && typeof value == "object" && typeof value.$computed == "string"

// A value as JavaScript source, `indent` being the indentation of the line of its property
function serialize(value, indent = "") {
    if (isComputed(value))
        return value.$computed
    if (value === undefined)
        return "undefined"
    if (value === null || typeof value != "object")
        return typeof value == "string" ? JSON.stringify(value) : String(value)
    const inner = indent + INDENT
    if (Array.isArray(value)) {
        if (!value.length)
            return "[]"
        const items = value.map(item => serialize(item, inner))
        const flat = `[${items.join(", ")}]`
        if (!value.some(item => item !== null && typeof item == "object" && !isComputed(item)) && !flat.includes("\n") && flat.length + indent.length <= 100)
            return flat
        return `[\n${items.map(item => inner + item).join(",\n")}\n${indent}]`
    }
    const entries = Object.entries(value).filter(([, v]) => v !== undefined)
    if (!entries.length)
        return "{}"
    return `{\n${entries.map(([k, v]) => `${inner}${quoteKey(k)}: ${serialize(v, inner)}`).join(",\n")}\n${indent}}`
}

// The indentation of the line where `position` is
function indentAt(text, position) {
    const lineStart = text.lastIndexOf("\n", position - 1) + 1
    return text.slice(lineStart).match(/^[ \t]*/)[0]
}

// The first character after `position` that is not a space or a comment
function nextSignificant(text, position) {
    let i = position
    while (i < text.length) {
        if (/\s/.test(text[i]))
            i++
        else if (text.startsWith("//", i))
            i = text.indexOf("\n", i) < 0 ? text.length : text.indexOf("\n", i)
        else if (text.startsWith("/*", i))
            i = text.indexOf("*/", i) < 0 ? text.length : text.indexOf("*/", i) + 2
        else
            return i
    }
    return i
}

// A property `key: value` added to an object node
function insertProperty(text, object, key, value) {
    const properties = object.properties
    if (properties.length) {
        const last = properties[properties.length - 1]
        const indent = indentAt(text, last.start)
        const entry = `${quoteKey(key)}: ${serialize(value, indent)}`
        const after = nextSignificant(text, last.end)
        // a trailing comma already there, or one added after the last value
        const withComma = text[after] == "," ? text : text.slice(0, last.end) + "," + text.slice(last.end)
        const comma = text[after] == "," ? after : last.end
        // after the comment on the same line, if any (it stays with its property)
        const lineEnd = withComma.indexOf("\n", comma) < 0 ? withComma.length : withComma.indexOf("\n", comma)
        const at = /^\s*(\/\/.*)?$/.test(withComma.slice(comma + 1, lineEnd)) ? lineEnd : comma + 1
        return withComma.slice(0, at) + "\n" + indent + entry + withComma.slice(at)
    }
    const outer = indentAt(text, object.start)
    const indent = outer + INDENT
    const entry = `${quoteKey(key)}: ${serialize(value, indent)}`
    const body = text.slice(object.start + 1, object.end - 1)
    if (!body.trim()) // {} or { } on one line
        return text.slice(0, object.start) + `{\n${indent}${entry}\n${outer}}` + text.slice(object.end)
    // only comments inside: the property after the brace
    return text.slice(0, object.start + 1) + `\n${indent}${entry},` + text.slice(object.start + 1)
}

// The value at `path` (["authConfig", "idmHost"]) set to `value`
function setValue(text, path, value) {
    if (!path.length)
        throw new Error("empty path")
    const { root, reason, redirect } = locate(parse(text))
    if (!root)
        throw new Error(redirect ? `the configuration is in ${redirect}` : reason)
    let object = root
    for (let i = 0; i < path.length; i++) {
        const key = String(path[i])
        const property = [...object.properties].reverse().find(p => keyOf(p) === key)
        const rest = path.slice(i + 1)
        if (!property) {
            // the objects missing on the way, with the value
            let nested = value
            for (const k of [...rest].reverse())
                nested = { [k]: nested }
            return insertProperty(text, object, key, nested)
        }
        if (!rest.length) {
            const indent = indentAt(text, property.start)
            return text.slice(0, property.value.start) + serialize(value, indent) + text.slice(property.value.end)
        }
        if (property.value.type != "ObjectExpression") {
            // not an object written in the file (e.g. computed): replaced by one with the value
            let nested = value
            for (const k of [...rest].reverse())
                nested = { [k]: nested }
            const indent = indentAt(text, property.start)
            return text.slice(0, property.value.start) + serialize(nested, indent) + text.slice(property.value.end)
        }
        object = property.value
    }
}

// The property at `path` removed, with its comma and the comment after it on its line (its whole lines when it has
// lines of its own); the text as it is when the property is not there, or is inside a value not written in the file
function removeValue(text, path) {
    if (!path.length)
        throw new Error("empty path")
    const { root, reason, redirect } = locate(parse(text))
    if (!root)
        throw new Error(redirect ? `the configuration is in ${redirect}` : reason)
    let object = root, property
    for (let i = 0; i < path.length; i++) {
        if (object?.type != "ObjectExpression")
            return text
        property = [...object.properties].reverse().find(p => keyOf(p) === String(path[i]))
        if (!property)
            return text
        object = property.value
    }
    let end = property.end
    const comma = text.slice(end).match(/^[ \t]*,/)
    if (comma) end += comma[0].length
    const lineStart = text.lastIndexOf("\n", property.start - 1) + 1
    let lineEnd = text.indexOf("\n", end)
    if (lineEnd < 0) lineEnd = text.length
    if (!text.slice(lineStart, property.start).trim() && /^[ \t]*(\/\/.*)?\r?$/.test(text.slice(end, lineEnd)))
        return text.slice(0, lineStart) + text.slice(Math.min(lineEnd + 1, text.length))
    // on a line with other properties: only it, and the spaces after its comma (the last one: the comma before it)
    let start = property.start
    if (comma) end += text.slice(end).match(/^[ \t]*/)[0].length
    else {
        const before = text.slice(0, start).match(/,[ \t]*$/)
        if (before) start -= before[0].length
    }
    return text.slice(0, start) + text.slice(end)
}

// Several values: [{ path, value }] (or { path, remove: true }: the property removed), one after the other
function setValues(text, changes) {
    return changes.reduce((current, { path, value, remove }) => remove ? removeValue(current, path) : setValue(current, path, value), text)
}

// ---- JSON (the frontend)

function jsonIndent(text) {
    const match = text.match(/\n([ \t]+)"/)
    return match ? match[1] : "  "
}

function setJsonValues(text, changes) {
    const data = JSON.parse(text)
    for (const { path, value, remove } of changes) {
        let object = data
        for (const key of path.slice(0, -1)) {
            if (object[key] === null || typeof object[key] != "object" || Array.isArray(object[key])) {
                if (remove) { object = null; break }  // nothing to remove
                object[key] = {}
            }
            object = object[key]
        }
        if (!object)
            continue
        if (value === undefined || remove)
            delete object[path[path.length - 1]]
        else
            object[path[path.length - 1]] = value
    }
    return JSON.stringify(data, null, jsonIndent(text)) + (text.endsWith("\n") ? "\n" : "")
}

module.exports = { parse, readValues, setValue, setValues, removeValue, serialize, setJsonValues, isComputed }
