// AI search: a request in words -> a search of the Query-Engine, proposed by an LLM. The fifth card of the frontend.
//
// What reaches the LLM: the request and the conversation, the collections searched, the FIELD NAMES the user may see in
// them (the keys of the suggestions: same visibility as the Advanced search form) and a description of the four
// searches. Never the data: no value, no result, no document. What comes back is a proposal: it is checked here (a
// field of the wrong shape, an operator that is not allowed, a SQL that is not one SELECT, a GraphQL that does not
// validate against the schema... are dropped, see `validate`), then the frontend puts it in the form of its search and
// the USER runs it. Nothing is run here, so a proposal can neither change anything nor read anything by itself.
//
// The LLM is the one of `ai` (provider, url, model, apiKey), used by everybody, and / or the one of the user: its own
// provider (only one of PROVIDERS: its address is fixed, so that nobody makes the server call an address of its choice),
// model and key, sent with each request and never kept, logged or written anywhere (`ai.search.personalKeys`).
// Off unless `ai.search.enabled` and one of the two is possible.

const config = require("../../config")
const { buildASTSchema, parse, validate: validateGraphql } = require("graphql")
const llm = require("../../utils/llm")
const typeDefs = require("../graphql/typeDefs")
const aggregate = require("./aggregate")
const { connectors, collectionSettings, defaultCollections, parseCollections } = require("./collections")

const HISTORY = 12
const MESSAGE_CHARS = 4000
const DEFAULT_MAX_KEYS = 300
const DEFAULT_PER_MINUTE = 20
const KEY_CHARS = 120
const MAX_FILTERS = 20
const LANGUAGES = { it: "Italian", en: "English" }
const SELECT_OUTPUTS = ["documents", "count", "distinct", "stats", "fields", "sample", "pipeline"]

const badRequest = (message, status = 400) => Object.assign(new Error(message), { status })
const plain = llm.plainObject

// ---- settings

const searchSettings = () => (plain(config.ai?.search) ? config.ai.search : {})
const positive = (value, fallback) => Number.isInteger(Number(value)) && Number(value) > 0 ? Number(value) : fallback

// The LLM of the server (`ai`), when it is complete
function serverLlm() {
    const ai = config.ai || {}
    return llm.PROVIDERS[ai.provider] && ai.model ? ai : null
}

// What the frontend may know (GET /ai/info): is it on, which model the server offers, may a user bring its own
function info() {
    const search = searchSettings()
    const server = serverLlm()
    const personalKeys = search.personalKeys === true
    return {
        enabled: search.enabled === true && (!!server || personalKeys),
        server: server ? { provider: server.provider, model: server.model } : null,
        personalKeys,
        providers: personalKeys ? Object.keys(llm.PROVIDERS) : []
    }
}

// The LLM of this request: the one of the user (`own`: { provider, model, apiKey }) or the one of the server
function llmOf(own) {
    const settings = info()
    if (!settings.enabled)
        throw badRequest("AI search is off (ai.search.enabled)")
    const timeout = Number(config.ai?.timeout) || undefined
    if (own === undefined || own === null) {
        if (!settings.server)
            throw badRequest("The server has no model: use your own provider, model and key")
        return { ...serverLlm(), timeout }
    }
    if (!settings.personalKeys)
        throw badRequest("Own keys are not allowed (ai.search.personalKeys)", 403)
    if (!plain(own) || !llm.PROVIDERS[own.provider] || typeof own.model != "string" || !own.model.trim() || own.model.length > 100)
        throw badRequest(`Own model: provider (${Object.keys(llm.PROVIDERS).join(", ")}) and model are needed`)
    if (typeof own.apiKey != "string" || !own.apiKey.trim())
        throw badRequest("Own model: the key is needed")
    // no url: the address is the one of the provider, never one chosen by a user (the server would call it)
    return { provider: own.provider, model: own.model.trim(), apiKey: own.apiKey.trim(), timeout }
}

// At most `perMinute` requests of each user in a minute (the key of the server costs money, and the model is slow)
const recent = new Map()
function limited(user, now = Date.now()) {
    const limit = positive(searchSettings().perMinute, DEFAULT_PER_MINUTE)
    const times = (recent.get(user) || []).filter(time => now - time < 60000)
    if (times.length >= limit) {
        recent.set(user, times)
        return true
    }
    times.push(now)
    recent.set(user, times)
    if (recent.size > 10000)
        for (const [key, value] of recent)
            if (!value.some(time => now - time < 60000))
                recent.delete(key)
    return false
}

// ---- what the LLM is told

const cleanKey = key => typeof key == "string" && key.length > 0 && key.length <= KEY_CHARS && !/[\u0000-\u001f\u007f]/.test(key)

// The table of the SQL queries of a collection (those copied to PostgreSQL)
function tableOf(id, bucketName) {
    if (id == "minio")
        return bucketName ? String(bucketName).replace("public-data", "publicdata") : undefined
    const configured = config.collections?.[id]?.postgres
    return typeof configured == "string" && configured ? configured : ({ api: "sources", orion: "datapoints" })[id]
}

// The collections and their fields: [{ id, advanced, simple, sql, table, keys, truncated }]. keysOf(collection) -> { items, hasMore }
async function catalog(collections, keysOf, bucketName) {
    const ids = collections && collections.length ? collections : defaultCollections()
    const max = positive(searchSettings().maxKeys, DEFAULT_MAX_KEYS)
    const out = []
    for (const id of ids) {
        const settings = collectionSettings(id)
        const page = await keysOf(id, max)
        const keys = (Array.isArray(page?.items) ? page.items : []).map(item => item?.key).filter(cleanKey)
        out.push({ id, advanced: settings.toMongo, sql: settings.toPostgres, table: settings.toPostgres ? tableOf(id, bucketName) : undefined, keys, truncated: !!page?.hasMore })
    }
    return out
}

const GRAPHQL_SCHEMA = `type Query {
  sources(filter: JSON, name: String, source: String, collections: [String], limit: Int, skip: Int): [Source]   # filter: MongoDB filter as a JSON text
  sourcesCount(filter: JSON, name: String, source: String, collections: [String]): Int
  surveys(limit: Int): [String]
  source(id: ID!): Source
  datapoints(survey: String, source: String, region: String, geo: String, sex: String, age: String, year: String, unit: String, frequency: String, dimensions: [String], exclude: [String], filterBy: Int, filter: [String], sortBy: [String], sortOrder: [String], timestamp: String, value: Float, limit: Int, lang: String): [DataPoint!]!
}
type Source { id: ID, collection: String, name: String, source: String, sourceId: String, doc(fields: [String]): JSON }   # doc: the whole document, or the top level keys of \`fields\`
type DataPoint { _id: String, source: String, survey: String, surveyName: String, region: String, dimensions: [String], aggregationPeriod: String, value: JSON, timestamp: String, fromUrl: String, meta: { quality: String } }`

function systemPrompt(sections, lang = "it") {
    const language = LANGUAGES[lang] || "English"
    const lines = sections.map(c => {
        const searches = [c.advanced ? "advanced" : null, c.sql ? `sql (table ${c.table || "?"})` : null].filter(Boolean).join(", ")
        const keys = c.keys.length ? c.keys.join(", ") + (c.truncated ? ", ... (more, not listed)" : "") : "(no field known)"
        return `- ${c.id} [${searches || "simple only"}] fields: ${keys}`
    })
    return `You translate a request in words into ONE search of a data platform (the Query-Engine), for a user who will check it and run it.
You never see data: only the names of the fields of the collections below. Never invent a field that is not in the lists, a value you cannot know, an address or a credential. If the request needs a field that is not there, or a value you do not know, say so in "reply" and propose what you can (the words of the user as they are: he can fix them in the form), or ask ONE short question and give "query": null.
Answer ONLY a JSON object, no text around it: {"reply": "<short answer in ${language}: what the search does, or your question>", "query": null | <query>}

Collections (the fields are the paths of the documents, with dots: a.b.c):
${lines.join("\n")}

<query> is one of:
1. {"mode": "advanced", "label": "<2-6 words>", "filters": [<filter>, ...], "fields": {"mode": "select" | "extract" | "narrow", "paths": ["a.b"]}, "result": <result>, "match": "any", "sameElement": "<path of an array>", "collections": ["api"]}
   The best one for a request on fields. "filters": at least one; every filter has "key" (a field) and ONE of:
     {"key", "value"}               equal to the text / number (also true / false)
     {"key", "in": ["IT", "FR"]}    one of the values
     {"key", "not": "x"}            anything but x
     {"key", "contains": "x"}  /  {"key", "startsWith": "x"}   text, any case
     {"key", "min": 10, "max": 100} a range of numbers (one bound is enough)
     {"key", "from": "2026-01-01", "to": "2026-02-01"}  a range of dates (from included, to excluded; one bound is enough; ISO 8601 text)
     {"key", "exists": true | false}   the field is there (any value) / is not there
   All the filters must match, unless "match": "any" (at least one). "sameElement": the filters on fields below this array must match the same element.
   "fields" (optional): which fields of the results to show: select = only those, extract = their values, narrow = the rows of the array. "collections" (optional): where to search, from the list above.
   "result" (optional, default the list of documents):
     {"type": "documents", "sort": "-created, value"}                   (a "-" before the field: descending; at most 3)
     {"type": "count"}
     {"type": "distinct", "field": "a.b", "sort": "count" | "value", "limit": 100}        the values of a field with how many times each
     {"type": "stats", "by": ["a.b", "created:month"], "measures": ["avg(value)", "max(a.c)"], "sort": "count", "order": "desc", "limit": 100}
          measures: sum, avg, min, max, stdDev, distinct of a field; "by" with :day :week :month :year groups a date field by period; count is always there
     {"type": "fields"}  the fields of the documents found;   {"type": "sample", "size": 20}  documents at random
     {"type": "pipeline", "stages": [{"$group": {...}}]}   a MongoDB aggregation pipeline, only if nothing above is enough; stages that read only: $match $project $addFields $set $unset $unwind $group $sort $limit $skip $count $sortByCount $bucket $bucketAuto $facet $replaceRoot $replaceWith $sample $setWindowFields $densify $fill
2. {"mode": "simple", "text": "<words to look for>", "collections": [...]}  a text looked for in everything (the values), for requests with no field.
3. {"mode": "sql", "sql": "<one SELECT>"}  only when the user asks for SQL, or needs a JOIN. PostgreSQL; the tables of the collections marked sql above have the columns id, name (TEXT), data (JSONB: the document), record (JSONB: where it comes from). Read a field with data->>'field' or data #>> '{a,b}', search at any depth with data @? '$.** ? (@.field == "x")'. One SELECT, no ";", no comments, SELECT * keeps the name column the results need.
4. {"mode": "graphql", "query": "<one query>"}  for the datapoints (surveys with dimensions and values, Orion) and for the sources with a filter. Only queries, no mutation. The schema:
${GRAPHQL_SCHEMA}

Prefer "advanced"; "graphql" for datapoints; "simple" only when no field is known; "sql" and "graphql" when asked. Dates as ISO text. A user who gives a value (a name, a code) gives it as he writes it: use it as it is.`
}

// ---- what comes back

// The text of the answer -> { reply, query }: a JSON, also in a ``` fence or with text around it; no JSON: the text is the reply
function parseAnswer(text) {
    const raw = String(text || "").trim()
    const unfenced = raw.replace(/^```(?:json)?\s*/i, "").replace(/\s*```$/, "")
    for (const candidate of [unfenced, unfenced.slice(unfenced.indexOf("{"), unfenced.lastIndexOf("}") + 1)]) {
        try {
            const value = JSON.parse(candidate)
            if (plain(value))
                return { reply: typeof value.reply == "string" ? value.reply : "", query: plain(value.query) ? value.query : null }
        }
        catch { }
    }
    return { reply: raw, query: null }
}

const text = (value, size) => (typeof value == "string" || typeof value == "number" || typeof value == "boolean") && String(value).length <= size ? String(value) : undefined
const dateText = value => typeof value == "string" && /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2})?)?$/.test(value.trim()) ? value.trim() : undefined
const fieldName = value => typeof value == "string" && cleanKey(value.trim()) && !value.includes("$") ? value.trim() : undefined
const list = value => Array.isArray(value) ? value : typeof value == "string" ? value.split(",").map(item => item.trim()).filter(Boolean) : []

// One filter of the Advanced search, in the shape of the ready searches of the frontend (config.json presetSearches)
function filterOf(raw) {
    if (!plain(raw))
        return { problem: "not an object" }
    const key = fieldName(raw.key)
    if (!key)
        return { problem: "the field (key) is missing or not a path" }
    if (raw.exists === true || raw.exists === false)
        return { filter: { key, exists: raw.exists } }
    if ("min" in raw || "max" in raw) {
        const out = { key }
        for (const bound of ["min", "max"])
            if (bound in raw) {
                if (raw[bound] === null || raw[bound] === "" || !Number.isFinite(Number(raw[bound])))
                    return { problem: `${bound} is not a number` }
                out[bound] = Number(raw[bound])
            }
        return { filter: out }
    }
    if ("in" in raw) {
        const values = list(raw.in).map(value => text(value, 500)).filter(value => value !== undefined)
        return values.length && values.length <= 100 ? { filter: { key, in: values } } : { problem: "in: a list of at most 100 values is needed" }
    }
    for (const operator of ["not", "contains", "startsWith"])
        if (operator in raw) {
            const value = text(raw[operator], 500)
            return value !== undefined && value !== "" ? { filter: { key, [operator]: value } } : { problem: `${operator}: a text is needed` }
        }
    if ("from" in raw || "to" in raw) {
        const out = { key }
        for (const bound of ["from", "to"])
            if (bound in raw && raw[bound] !== null && raw[bound] !== "") {
                out[bound] = dateText(raw[bound])
                if (!out[bound])
                    return { problem: `${bound}: an ISO 8601 date is needed (2026-01-31)` }
            }
        return "from" in out || "to" in out ? { filter: out } : { problem: "from / to: a date is needed" }
    }
    const value = text(raw.value, 500)
    return value !== undefined ? { filter: { key, value } } : { problem: "value: a text or a number is needed" }
}

// "avg(value)" -> { op, field }
function measureOf(item) {
    if (plain(item))
        return item
    const match = /^\s*(\w+)\(\s*([^()\s]+)\s*\)\s*$/.exec(String(item))
    return match ? { op: match[1], field: match[2] } : { op: String(item) }
}

// The `result` of a ready search -> the `aggregate` of the Advanced search body, to be checked by aggregate.aggregationOption
function aggregateOf(result) {
    switch (result.type) {
        case "distinct":
            return { type: "distinct", field: result.field, sort: result.sort, limit: result.limit }
        case "stats":
            return { type: "stats", by: list(result.by).map(item => plain(item) ? item : String(item)), measures: list(result.measures).map(measureOf),
                ...(result.sort ? { sort: { by: result.sort, order: result.order } } : {}), limit: result.limit }
        case "fields":
            return { type: "fields", documents: result.documents, limit: result.limit }
        case "sample":
            return { type: "sample", size: result.size }
        case "pipeline":
            return { type: "pipeline", stages: result.stages }
        default:
            return { type: result.type }
    }
}

// The result of the Advanced search, as the ready searches write it, or { problem }
function resultOf(raw) {
    if (!plain(raw) || !SELECT_OUTPUTS.includes(raw.type))
        return { problem: `result: type one of ${SELECT_OUTPUTS.join(", ")}` }
    if (raw.type == "documents") {
        const sort = list(raw.sort)
        if (!sort.length)
            return { result: { type: "documents" } }
        const ok = sort.length <= 3 && sort.every(item => typeof item == "string" && fieldName(item.trim().replace(/^[-+]/, "")))
        return ok ? { result: { type: "documents", sort: sort.map(item => item.trim()).join(", ") } } : { problem: "result.sort: at most 3 fields, a - before the descending ones" }
    }
    try {
        aggregate.aggregationOption({ aggregate: aggregateOf(raw) })
    }
    catch (error) {
        return { problem: `result: ${error.message}` }
    }
    return { result: raw }
}

const unknownRoots = (collections) => {
    const roots = new Set()
    for (const c of collections)
        for (const key of c.keys) {
            roots.add(key)
            roots.add(key.split(".")[0])
        }
    return roots
}

// The fields a search names: the paths of the filters, of the fields and of the result
function fieldsOf(search) {
    const result = search.result || {}
    const measures = list(result.measures).map(measureOf).map(m => m.field)
    const by = list(result.by).map(item => String(plain(item) ? item.field : item).split(":")[0])
    const sort = result.type == "documents" ? list(result.sort).map(item => String(item).replace(/^[-+]/, "")) : []
    return [...search.filters.map(f => f.key), ...(search.fields?.paths || []), ...(result.field ? [result.field] : []), ...by, ...measures, ...sort, ...(search.sameElement ? [search.sameElement] : [])].filter(Boolean)
}

function advancedOf(raw, ctx) {
    const { dropped } = ctx
    const filters = []
    const rawFilters = Array.isArray(raw.filters) ? raw.filters.slice(0, MAX_FILTERS) : []
    rawFilters.forEach((item, index) => {
        const { filter, problem } = filterOf(item)
        if (filter)
            filters.push(filter)
        else
            dropped.push(`filter ${index + 1}: ${problem}`)
    })
    if (!filters.length)
        return undefined
    const search = { label: text(raw.label, 80)?.trim() || "AI", filters }
    if (plain(raw.fields)) {
        const paths = list(raw.fields.paths).map(path => fieldName(typeof path == "string" ? path : "")).filter(Boolean).slice(0, 30)
        if (["select", "extract", "narrow"].includes(raw.fields.mode) && paths.length)
            search.fields = { mode: raw.fields.mode, paths }
        else
            dropped.push("fields: a mode (select, extract, narrow) and some paths are needed")
    }
    if (raw.result !== undefined && raw.result !== null) {
        const { result, problem } = resultOf(raw.result)
        if (result)
            search.result = result
        else
            dropped.push(problem)
    }
    if (raw.match === "any")
        search.match = "any"
    if (raw.sameElement !== undefined && raw.sameElement !== null && raw.sameElement !== "") {
        const path = fieldName(raw.sameElement)
        if (path)
            search.sameElement = path
        else
            dropped.push("sameElement: not a path")
    }
    return search
}

// SQL: one SELECT and nothing else. The search is run by the user, with the same rights as the SQL card: this is a check of
// what the LLM proposes, not the only protection (the PostgreSQL user of the Query-Engine should be read only).
function sqlProblem(sql) {
    const query = String(sql || "").trim().replace(/;+\s*$/, "")
    if (!query || query.length > 4000)
        return "empty or longer than 4000 characters"
    // quotes of text and names taken out: what is left is the code
    const code = query.replace(/'(?:[^']|'')*'/g, "''").replace(/"(?:[^"]|"")*"/g, '""')
    if (/--|\/\*/.test(code))
        return "comments are not allowed"
    if (code.includes(";"))
        return "one statement only"
    if (!/^\s*(select|with)\b/i.test(code))
        return "only a SELECT"
    const forbidden = /\b(insert|update|delete|drop|alter|create|truncate|grant|revoke|copy|call|execute|vacuum|analyze|lock|listen|notify|prepare|deallocate|refresh|reindex|cluster|comment|set|reset|show|do|into|users|credentials|information_schema|generate_series|set_config|current_setting|dblink\w*|pg_\w+|lo_\w+)\b/i.exec(code)
    return forbidden ? `"${forbidden[1].toLowerCase()}" is not allowed` : undefined
}

let schema
function graphqlProblem(query) {
    const source = String(query || "").trim()
    if (!source || source.length > 4000)
        return "empty or longer than 4000 characters"
    let document
    try {
        document = parse(source)
    }
    catch (error) {
        return `not valid GraphQL: ${error.message}`
    }
    if (document.definitions.some(definition => definition.kind != "OperationDefinition" || definition.operation != "query"))
        return "only queries (no mutation, subscription or fragments)"
    schema = schema || buildASTSchema(typeDefs)
    const errors = validateGraphql(schema, document)
    return errors.length ? errors[0].message : undefined
}

// The proposal of the LLM, checked: { query, warnings, dropped }. query: undefined when there is nothing to propose.
function validate(raw, sections) {
    const dropped = []
    const warnings = []
    if (!plain(raw))
        return { query: undefined, warnings, dropped }
    // only the collections the LLM was told about: it knows the fields of those
    const all = sections.length ? sections.map(c => c.id) : connectors()
    let collections
    if (raw.collections !== undefined && raw.collections !== null) {
        const asked = list(raw.collections).map(String)
        collections = asked.filter(id => all.includes(id))
        if (collections.length != asked.length)
            dropped.push(`collections: only ${all.join(", ")} can be searched here`)
        if (!collections.length)
            collections = undefined
    }
    let query
    switch (raw.mode) {
        case "advanced": {
            const search = advancedOf(raw, { dropped })
            if (search) {
                if (collections)
                    search.collections = collections
                query = { mode: "advanced", search }
                // a field that no collection has, when the lists are complete: probably invented
                if (sections.length && sections.every(c => !c.truncated)) {
                    const known = unknownRoots(sections)
                    for (const field of new Set(fieldsOf(search)))
                        if (!known.has(field) && !known.has(field.split(".")[0]))
                            warnings.push({ code: "UNKNOWN_FIELD", field })
                }
            }
            else
                dropped.push("advanced: no valid filter")
            break
        }
        case "simple": {
            const words = text(raw.text, 500)?.trim()
            if (words)
                query = { mode: "simple", text: words, ...(collections ? { collections } : {}) }
            else
                dropped.push("simple: the text is missing")
            break
        }
        case "sql": {
            const problem = sqlProblem(raw.sql)
            if (problem)
                dropped.push(`sql: ${problem}`)
            else
                query = { mode: "sql", sql: String(raw.sql).trim().replace(/;+\s*$/, "") }
            break
        }
        case "graphql": {
            const problem = graphqlProblem(raw.query)
            if (problem)
                dropped.push(`graphql: ${problem}`)
            else
                query = { mode: "graphql", query: String(raw.query).trim() }
            break
        }
        default:
            dropped.push(`mode "${raw.mode}" is not one of advanced, simple, sql, graphql`)
    }
    return { query, warnings, dropped }
}

// The conversation sent again: the last HISTORY messages, the first one of the user
function history(messages) {
    if (!Array.isArray(messages))
        throw badRequest("messages: a list of { role, content } is needed")
    const kept = messages
        .filter(m => plain(m) && (m.role == "user" || m.role == "assistant") && typeof m.content == "string" && m.content.trim())
        .map(m => ({ role: m.role, content: m.content.trim().slice(0, MESSAGE_CHARS) }))
        .slice(-HISTORY)
    while (kept.length && kept[0].role != "user")
        kept.shift()
    if (!kept.length || kept[kept.length - 1].role != "user")
        throw badRequest("messages: the last one must be the request of the user")
    return kept
}

// body: { messages, collections, llm?: { provider, model, apiKey }, lang }, user: who asks (the limit), who: { prefix,
// bucketName, visibility } (what he may see). { keysOf, complete } for tests.
async function ask(body, who, { keysOf, complete = llm.complete } = {}) {
    const own = body?.llm
    const settings = llmOf(own)
    const messages = history(body?.messages)
    const collections = parseCollections(body?.collections)
    if (limited(who.prefix || "-"))
        throw badRequest("Too many requests: wait a minute", 429)
    keysOf = keysOf || ((id, max) => require("./service").getKeys(who.prefix, who.bucketName, who.visibility, "", { limit: max, skip: 0 }, [id], undefined))
    const sections = await catalog(collections, keysOf, who.bucketName)
    const answer = await complete(settings, systemPrompt(sections, body?.lang), messages)
    const { reply, query: proposed } = parseAnswer(answer)
    const { query, warnings, dropped } = validate(proposed, sections)
    return { reply, query: query || null, warnings, dropped, ...(own ? {} : { model: `${settings.provider}: ${settings.model}` }) }
}

module.exports = { info, llmOf, limited, catalog, systemPrompt, parseAnswer, validate, sqlProblem, graphqlProblem, history, ask, _resetLimits: () => recent.clear() }
