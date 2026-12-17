// The assistant of the guided setup: a request in words -> the values of the fields, proposed by an LLM (the `ai` of
// the config of the Query-Engine: provider "openai" - any API compatible with OpenAI's chat completions: OpenAI, Azure
// OpenAI, Mistral, Ollama, LM Studio, vLLM... - or "anthropic"; off with provider "").
//
// What reaches the LLM: the fields of the wizard (id, label, type, options, help: the catalog made by the page) and
// their values, with passwords, keys, tokens and the credentials written in addresses replaced by ***. What comes back
// is checked against the catalog: a change to an unknown field, to a password, with a hidden value (***) or with a
// value of the wrong type is dropped, and so are the secrets in a new entry. Nothing is applied here: the page shows
// the changes and the user picks those to apply.

const fs = require("fs")
const path = require("path")
const { execFileSync } = require("child_process")

const PROVIDERS = {
    openai: { url: "https://api.openai.com/v1" },
    anthropic: { url: "https://api.anthropic.com" }
}
const MASK = "***"
const SECRET_KEY = /pass|secret|token|api[-_]?key|access[-_]?key|private[-_]?key|authorization|credential/i
// at most these messages of the conversation are sent again (the values are sent fresh every time)
const HISTORY = 12
const LONG_JSON = 2000

// a field holding a secret: a password, or a text named like a secret (minioAccessKey; not userFromToken, a checkbox)
const secretField = field => field.type == "password" || ["text", "url", "json", "pem"].includes(field.type) && SECRET_KEY.test(field.id)
const plainObject = value => value !== null && typeof value == "object" && !Array.isArray(value)
const json = value => JSON.stringify(value === undefined ? null : value)

// A string without the credentials of an address: scheme://user:password@host, user:password@host (Kafka brokers)
function maskString(text) {
    return text
        .replace(/([a-z][a-z0-9+.-]*:\/\/)[^\/\s@]+@/gi, `$1${MASK}@`)
        .replace(/^[^\s\/@:]+:[^\s\/@]+@/, `${MASK}@`)
}

// A value without its secrets: the keys that look like secrets (password, apiKey, token...) hidden when set, the
// credentials of the addresses hidden
function maskDeep(value, key = "") {
    if (key && SECRET_KEY.test(key))
        return value === undefined || value === null || value === "" ? value : MASK
    if (typeof value == "string")
        return maskString(value)
    if (Array.isArray(value))
        return value.map(item => maskDeep(item))
    if (plainObject(value))
        return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, maskDeep(v, k)]))
    return value
}

// The values of the form as the LLM sees them: passwords hidden, secrets of objects and addresses hidden, long JSON
// left out
function maskValues(values = {}, catalog = []) {
    const byId = new Map(catalog.map(field => [field.id, field]))
    const out = {}
    for (const [id, value] of Object.entries(values || {})) {
        const field = byId.get(id)
        if (!field || field.type == "hidden")
            continue
        if (secretField(field))
            out[id] = value === undefined || value === null || value === "" ? "" : MASK
        else if (field.type == "json" && json(value).length > LONG_JSON)
            out[id] = "(long JSON, not shown)"
        else
            out[id] = maskDeep(value)
    }
    return out
}

const optionText = options => (options || []).map(option => option.label && json(option.value) != json(option.label) ? `${json(option.value)}=${option.label}` : json(option.value)).join(", ")
const short = (text, size = 240) => {
    const value = String(text || "").replace(/\s+/g, " ").trim()
    return value.length > size ? value.slice(0, size - 1) + "…" : value
}

// One line per field (and per sub-field of the entries)
function catalogText(catalog) {
    const lines = []
    for (const field of catalog) {
        const notes = [
            field.step && `step: ${field.step}${field.group ? " > " + field.group : ""}`,
            field.active === false && "inactive now: it depends on another setting",
            field.computed && "computed in the file: replaced only if the user agrees",
            field.advanced && "advanced"
        ].filter(Boolean)
        let line = `- ${field.id} [${field.type}] "${short(field.label, 120)}"`
        if (field.options?.length) line += ` options: ${optionText(field.options)}`
        // the help of the advanced fields left out: a shorter prompt (local models have small contexts)
        if (field.help && !field.advanced) line += ` — ${short(field.help, 200)}`
        if (notes.length) line += ` (${notes.join("; ")})`
        lines.push(line)
        for (const sub of field.entry || []) {
            let subLine = `    · ${sub.path} [${sub.type}] "${short(sub.label, 120)}"`
            if (sub.options?.length) subLine += ` options: ${optionText(sub.options)}`
            if (sub.only) subLine += ` (only for ${sub.only})`
            if (sub.except) subLine += ` (not for ${sub.except})`
            if (sub.required) subLine += " (required)"
            if (sub.help) subLine += ` — ${short(sub.help, 160)}`
            lines.push(subLine)
        }
    }
    return lines.join("\n")
}

function systemPrompt(catalog, maskedValues, lang = "it") {
    const language = lang == "en" ? "English" : "Italian"
    return `You are the assistant of the guided setup of the Query Engine Suite (Source-Connector, Query-Engine, frontend).
The user tells you in words what they need; you propose the values of the fields of the setup. The user reviews every
change before it is applied, then tests the connections with the Test buttons.

Answer ONLY with one JSON object, no other text, no code fences:
{"reply": "<short answer in ${language}: what you propose, or what you need to know>", "changes": [<change>, ...]}

A change is one of:
  {"field": "<id>", "value": <value>}                for a field that is not of type entries
  {"field": "<id>", "add": {<entry>}}                a new entry of an entries field
  {"field": "<id>", "index": <n>, "set": {<part>}}   changes to the entry n (from 0) of an entries field, merged into it
An entry is an object made with the paths of its sub-fields: connection.host -> {"connection": {"host": "..."}}.

Rules:
- Only the fields listed below, by id, with values of their type: a number for number, true / false for checkbox, one
  of the option values for select, a list of option values for multi, a list of strings for list, a string otherwise.
- Never write passwords, keys, tokens or other secrets in a change: leave them out and tell the user to type them in
  the field. Values shown as ${MASK} are hidden: never copy them.
- Never invent hosts, addresses, names of databases, tables, buckets or credentials: use only what the user wrote. When
  something needed is missing, propose what you know and ask for the rest in "reply".
- A connector or a feature works only with its checkbox on: turn it on too (e.g. connector_sql to add a database table).
- A field "inactive now" depends on another setting: change that one too.
- A sub-field "only for" applies only to those entries (e.g. only for client: hana), "not for" to all the others.
- Nothing to change, or a question only: "changes": [].

Fields (id [type] "label" options — help):
${catalogText(catalog)}

Current values (JSON, secrets hidden):
${JSON.stringify(maskedValues)}`
}

// The JSON object of the answer (also inside a code fence or with text around it); not JSON: the text as the reply
function parseAnswer(text) {
    const raw = String(text || "").trim()
    const unfenced = raw.replace(/^```(?:json)?\s*/i, "").replace(/\s*```$/, "")
    for (const candidate of [unfenced, unfenced.slice(unfenced.indexOf("{"), unfenced.lastIndexOf("}") + 1)]) {
        try {
            const value = JSON.parse(candidate)
            if (plainObject(value))
                return { reply: typeof value.reply == "string" ? value.reply : "", changes: Array.isArray(value.changes) ? value.changes : [] }
        }
        catch { }
    }
    return { reply: raw, changes: [] }
}

const hasMask = value => typeof value == "string" ? value.includes(MASK) : Array.isArray(value) ? value.some(hasMask) : plainObject(value) ? Object.values(value).some(hasMask) : false

// An entry (or a part of it) without secrets: keys that look like secrets with a value, values with *** - removed
function withoutSecrets(value, removed, prefix = "") {
    if (Array.isArray(value))
        return value.filter(item => !hasMask(item))
    if (!plainObject(value))
        return value
    const out = {}
    for (const [key, item] of Object.entries(value)) {
        const name = prefix ? `${prefix}.${key}` : key
        if (SECRET_KEY.test(key) && item !== "" && item !== null && item !== undefined) { removed.push(name); continue }
        if (typeof item == "string" && item.includes(MASK)) { removed.push(name); continue }
        out[key] = plainObject(item) ? withoutSecrets(item, removed, name) : Array.isArray(item) ? withoutSecrets(item, removed, name) : item
    }
    return out
}

const sameValue = (a, b) => json(a) == json(b)

// The value of a simple field in its type; { error } when it does not fit
function valueFor(field, value) {
    if (hasMask(value))
        return { error: "a hidden value (***)" }
    switch (field.type) {
        case "number":
            if (value === "" || value === null) return { value: "" }
            return Number.isFinite(Number(value)) && String(value).trim() !== "" ? { value: Number(value) } : { error: "not a number" }
        case "checkbox":
            if (typeof value == "boolean") return { value }
            if (value === "true" || value === "false") return { value: value === "true" }
            return { error: "not true / false" }
        case "select": {
            const option = (field.options || []).find(o => sameValue(o.value, value))
            return option ? { value: option.value === undefined ? null : option.value } : { error: "not one of the options" }
        }
        case "multi": {
            const list = Array.isArray(value) ? value : typeof value == "string" ? value.split(",").map(v => v.trim()).filter(Boolean) : null
            if (!list) return { error: "not a list" }
            const options = field.options || []
            return list.every(item => options.some(o => sameValue(o.value, item))) ? { value: list } : { error: "values not among the options" }
        }
        case "list": {
            const list = Array.isArray(value) ? value : typeof value == "string" ? value.split(",").map(v => v.trim()).filter(Boolean) : null
            return list && list.every(item => typeof item == "string" || typeof item == "number") ? { value: list.map(String) } : { error: "not a list of strings" }
        }
        case "json":
            return { value }
        case "text": case "url": case "pem":
            return typeof value == "string" || typeof value == "number" ? { value: String(value) } : { error: "not a string" }
        default:
            return { error: `a field of type ${field.type} is not set by the assistant` }
    }
}

// The changes of the answer that fit the catalog (with label and step, for the page), and those dropped with the reason
function validate(changes, catalog = [], values = {}) {
    const byId = new Map(catalog.map(field => [field.id, field]))
    const kept = []
    const dropped = []
    for (const change of Array.isArray(changes) ? changes : []) {
        const id = plainObject(change) ? String(change.field || "") : ""
        const field = byId.get(id)
        const drop = reason => dropped.push({ field: id || "?", reason })
        if (!field) { drop("unknown field"); continue }
        if (field.type == "hidden" || secretField(field)) { drop("a secret: the user types it"); continue }
        const base = { field: id, label: field.label, step: field.step }
        if (field.type == "entries") {
            const removed = []
            if ("add" in change) {
                if (!plainObject(change.add)) { drop("the new entry is not an object"); continue }
                kept.push({ ...base, add: withoutSecrets(change.add, removed), ...(removed.length ? { removed } : {}) })
            }
            else if ("set" in change) {
                const count = Array.isArray(values[id]) ? values[id].length : 0
                if (!Number.isInteger(change.index) || change.index < 0 || change.index >= count) { drop("no entry with that index"); continue }
                if (!plainObject(change.set)) { drop("the change of the entry is not an object"); continue }
                kept.push({ ...base, index: change.index, set: withoutSecrets(change.set, removed), ...(removed.length ? { removed } : {}) })
            }
            else drop("an entries field needs add or index and set")
            continue
        }
        if (!("value" in change)) { drop("no value"); continue }
        const result = valueFor(field, change.value)
        if (result.error) { drop(result.error); continue }
        // the last change of a field wins
        const previous = kept.findIndex(c => c.field == id && "value" in c)
        if (previous >= 0) kept.splice(previous, 1)
        kept.push({ ...base, value: result.value })
    }
    return { changes: kept, dropped }
}

// The apiKey written in the config of the Query-Engine (it may be computed there, e.g. secrets.aiKey): read by Node in
// its own process, from the folder of the file
function apiKeyOf(root) {
    const file = path.join(root, "Query-Engine", "config.js")
    if (!fs.existsSync(file))
        return ""
    try {
        return execFileSync(process.execPath, ["-e", `const c = require(${JSON.stringify(file)}); process.stdout.write(String(c && c.ai && c.ai.apiKey || ""))`],
            { cwd: path.dirname(file), stdio: ["ignore", "pipe", "ignore"], timeout: 20000 }).toString()
    }
    catch {
        return ""
    }
}

// The settings: those of the form; without a key in the form (empty, or computed in the file), the one of the file
function settingsOf(root, ai = {}) {
    const settings = { ...ai }
    if (!settings.apiKey && root)
        settings.apiKey = apiKeyOf(root)
    return settings
}

// One answer of the LLM: its text
async function complete(ai, system, messages, { fetch: fetchImpl = globalThis.fetch } = {}) {
    const provider = String(ai?.provider || "")
    if (!PROVIDERS[provider])
        throw new Error(provider ? `unknown provider "${provider}" (openai or anthropic)` : "the assistant is off: choose its provider")
    if (!ai.model)
        throw new Error("the model is missing")
    const base = String(ai.url || PROVIDERS[provider].url).replace(/\/+$/, "")
    const key = String(ai.apiKey || "")
    const extra = plainObject(ai.options) ? ai.options : {}
    let url, headers, body
    if (provider == "anthropic") {
        url = `${base}/v1/messages`
        headers = { "content-type": "application/json", "anthropic-version": "2023-06-01", ...(key ? { "x-api-key": key } : {}) }
        body = { model: ai.model, max_tokens: Number(ai.maxTokens) || 4096, system, messages, ...extra }
    }
    else {
        url = `${base}/chat/completions`
        headers = { "content-type": "application/json", ...(key ? { authorization: `Bearer ${key}`, ...(/\.azure\.com/i.test(base) ? { "api-key": key } : {}) } : {}) }
        body = { model: ai.model, messages: [{ role: "system", content: system }, ...messages], ...extra }
    }
    const hide = text => key ? String(text).split(key).join(MASK) : String(text)
    let res
    try {
        res = await fetchImpl(url, { method: "POST", headers, body: JSON.stringify(body), signal: AbortSignal.timeout(Number(ai.timeout) || 60000) })
    }
    catch (error) {
        throw new Error(hide(error.name == "TimeoutError" ? `no answer from ${base} in time` : `${base} not reachable: ${error.cause?.message || error.message}`))
    }
    const text = await res.text()
    let data
    try {
        data = JSON.parse(text)
    }
    catch {
        data = null
    }
    if (!res.ok) {
        const message = data?.error?.message || data?.message || text
        throw new Error(hide(`${provider} ${res.status}: ${short(message, 300)}`))
    }
    const answer = provider == "anthropic"
        ? (data?.content || []).filter(part => part.type == "text").map(part => part.text).join("")
        : data?.choices?.[0]?.message?.content
    if (typeof answer != "string")
        throw new Error("the answer has no text")
    return answer
}

// POST /api/assistant: { ai, catalog, values, messages, lang } -> { reply, changes, dropped }
async function ask(root, { ai = {}, catalog = [], values = {}, messages = [], lang = "it" } = {}, { complete: run = complete } = {}) {
    const settings = settingsOf(root, ai)
    const history = (Array.isArray(messages) ? messages : [])
        .filter(m => m && ["user", "assistant"].includes(m.role) && typeof m.content == "string" && m.content.trim())
        .map(m => ({ role: m.role, content: m.content }))
        .slice(-HISTORY)
    // the conversation starts with the user (Anthropic needs it)
    while (history.length && history[0].role != "user")
        history.shift()
    if (!history.length)
        throw new Error("write what you need")
    const text = await run(settings, systemPrompt(catalog, maskValues(values, catalog), lang), history)
    const answer = parseAnswer(text)
    const { changes, dropped } = validate(answer.changes, catalog, values)
    return { reply: answer.reply, changes, dropped }
}

// The Test button of the assistant: one short request
async function test(root, ai = {}, { complete: run = complete } = {}) {
    const settings = settingsOf(root, ai)
    const text = await run(settings, "Answer with the single word OK.", [{ role: "user", content: "Are you there?" }])
    return `${settings.model}: ${short(text, 60)}`
}

module.exports = { PROVIDERS, MASK, maskString, maskDeep, maskValues, catalogText, systemPrompt, parseAnswer, validate, complete, ask, test, apiKeyOf, settingsOf }
