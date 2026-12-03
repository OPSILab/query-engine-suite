// Advanced search beyond the list of documents: what the user sends in the body besides the searched fields, checked
// here (a bad option: 400 before anything is asked to MongoDB), and the MongoDB stages that answer it. Run by
// service.aggregateQuery on the documents the search finds (same fields, file type, visibility and collections), one
// collection at a time, results merged.
//
// body.sort (the list of documents): [{ field: "dimensions.time", order: "desc" }, ...] (at most MAX_SORT_FIELDS),
// or { "dimensions.time": -1 }; then by _id, as without sort.
//
// body.aggregate, one of (instead of the list of documents; not with page, unwrap, select / extract / narrow):
//   { type: "count" }
//       -> { type, total, collections: { <collection>: n } }: the documents found
//   { type: "distinct", field: "dimensions.geo", limit: 100, sort: "count" | "value" }
//       -> { type, field, values: [{ value, count }], hasMore }: the values of the field in the documents found, with
//          how many times each one is there; arrays along the path are opened (each element is a value, as MongoDB
//          distinct does), missing and null values left out. Sorted by count (most first) or by value.
//   { type: "stats", by: ["dimensions.geo"], measures: [{ op: "avg", field: "value" }], sort: { by: "avg(value)",
//     order: "desc" }, limit: 100 }
//       -> { type, by, measures, groups: [{ "dimensions.geo": "IT", count: 12, "avg(value)": 3.5 }], hasMore }: the
//          documents found grouped by the values of `by` (none: one group of all of them), with their count and the
//          measures: sum / avg of the numbers of the field, min / max of its values. Arrays are not opened (a
//          pipeline can do it with $unwind). Sorted by count (default, most first), a field of `by` or a measure.
//   { type: "pipeline", stages: [{ $group: ... }, ...] }
//       -> { type, results: [...], hasMore }: an aggregation pipeline of MongoDB, run after the search (its first
//          stage is the $match of the searched fields and of the visibility, added here), at most
//          advancedSearchMaxResults results per collection (a $limit added at the end). Only the stages of
//          PIPELINE_STAGES; nothing that writes ($out, $merge), reads other collections ($lookup, $unionWith...), runs
//          code ($function, $accumulator, $where) or reads the server (see FORBIDDEN).
//          queryOptions.advancedSearchPipeline: "logged" (default: only with authentication on, i.e. logged users),
//          true (always), false (never).
//
// limit: 1 - advancedSearchMaxResults (default DEFAULT_LIMIT). Every collection gives at most advancedSearchMaxResults
// values / groups / results: with more than one collection and more than that in one of them, the merge (and so the
// order and the counts across collections) may miss some: a GROUPS_TRUNCATED warning. Date filters (Date fields of
// the form): the $match asks MongoDB for a wider range (dates as text), then a stage checks the dates exactly as the
// list of documents does (dateFilter.mongoDateCondition); only a path with an index (a.0.b) can't be checked so: the
// wider range, with a DATE_FILTER_APPROXIMATE warning.

const config = require("../../config")

const TYPES = ["count", "distinct", "stats", "pipeline"]
const OPS = ["count", "sum", "avg", "min", "max"]
const DEFAULT_LIMIT = 100
const MAX_SORT_FIELDS = 3
const MAX_BY = 5
const MAX_MEASURES = 10
const MAX_STAGES = 30
const MAX_DEPTH = 30
// arrays opened along the path of a distinct field: at most one per segment
const MAX_SEGMENTS = 10

const PIPELINE_STAGES = new Set([
    "$match", "$project", "$addFields", "$set", "$unset", "$unwind", "$group", "$sort", "$limit", "$skip", "$count",
    "$sortByCount", "$bucket", "$bucketAuto", "$facet", "$replaceRoot", "$replaceWith", "$sample",
    "$setWindowFields", "$densify", "$fill"
])
// anywhere in a pipeline (also as operators of expressions)
const FORBIDDEN = new Set([
    "$out", "$merge", "$lookup", "$graphLookup", "$unionWith", "$documents",
    "$function", "$accumulator", "$where",
    "$currentOp", "$collStats", "$indexStats", "$planCacheStats", "$listSessions", "$listLocalSessions",
    "$listSearchIndexes", "$listSampledQueries", "$querySettings", "$shardedDataDistribution", "$changeStream",
    "$changeStreamSplitLargeEvent", "$search", "$searchMeta", "$vectorSearch"
])
// variables that tell about the server or its users
const FORBIDDEN_VARIABLES = ["$$USER_ROLES", "$$CLUSTER_TIME", "$$SEARCH_META"]

const badRequest = message => Object.assign(new Error(message), { status: 400 })
const isPlainObject = value => value !== null && typeof value == "object" && !Array.isArray(value)
const maxResults = () => Number(config.queryOptions?.advancedSearchMaxResults) > 0 ? Number(config.queryOptions.advancedSearchMaxResults) : 1000

// A dotted path of a field (a.b.c): no $ at the start of a segment, no empty segment
function fieldPath(value, label) {
    if (typeof value != "string" || !value.trim())
        throw badRequest(`${label}: a dotted path of a field is needed (e.g. dimensions.geo)`)
    const path = value.trim()
    if (path.includes("\0") || path.split(".").some(segment => !segment || segment.startsWith("$")) || path.split(".").length > MAX_SEGMENTS)
        throw badRequest(`${label}: "${path}" is not a dotted path of a field (at most ${MAX_SEGMENTS} segments, none empty or starting with $)`)
    return path
}

function limitOf(value, label) {
    if (value === undefined || value === null || value === "")
        return Math.min(DEFAULT_LIMIT, maxResults())
    const limit = Number(value)
    if (!Number.isInteger(limit) || limit < 1 || limit > maxResults())
        throw badRequest(`${label}: limit must be 1-${maxResults()}`)
    return limit
}

const orderOf = (value, label) => {
    if (value === undefined || value === null || value === "" || value === "asc" || value === 1 || value === "1")
        return 1
    if (value === "desc" || value === -1 || value === "-1")
        return -1
    throw badRequest(`${label}: order must be "asc" or "desc"`)
}

// body.sort of the list of documents -> { path: 1 | -1, ... } (undefined: none)
function sortOption(raw) {
    if (raw === undefined || raw === null || raw === "" || (Array.isArray(raw) && !raw.length))
        return undefined
    let list
    if (Array.isArray(raw))
        list = raw.map((item, i) => {
            if (!isPlainObject(item))
                throw badRequest(`sort[${i}]: { field, order } is needed`)
            return [fieldPath(item.field, `sort[${i}].field`), orderOf(item.order, `sort[${i}]`)]
        })
    else if (isPlainObject(raw))
        list = Object.entries(raw).map(([field, order]) => [fieldPath(field, "sort"), orderOf(order, `sort.${field}`)])
    else
        throw badRequest("sort: a list of { field, order } is needed")
    if (list.length > MAX_SORT_FIELDS)
        throw badRequest(`sort: at most ${MAX_SORT_FIELDS} fields`)
    return Object.fromEntries(list)
}

// The label of a measure in the groups: count, sum(value), avg(value)...
const measureLabel = ({ op, field }) => op == "count" ? "count" : `${op}(${field})`

// The whole pipeline: every stage allowed, nothing forbidden at any depth
function checkPipeline(stages, label = "pipeline", depth = 0) {
    if (!Array.isArray(stages) || !stages.length)
        throw badRequest(`${label}: a list of stages is needed`)
    if (stages.length > MAX_STAGES)
        throw badRequest(`${label}: at most ${MAX_STAGES} stages`)
    stages.forEach((stage, i) => {
        const keys = isPlainObject(stage) ? Object.keys(stage) : []
        if (keys.length != 1)
            throw badRequest(`${label}[${i}]: a stage is an object with one key (e.g. { "$group": ... })`)
        const [name] = keys
        if (!PIPELINE_STAGES.has(name))
            throw badRequest(`${label}[${i}]: stage ${name} is not allowed (allowed: ${[...PIPELINE_STAGES].join(", ")})`)
        if (name == "$facet") {
            if (!isPlainObject(stage.$facet) || !Object.keys(stage.$facet).length)
                throw badRequest(`${label}[${i}]: $facet needs { <name>: [stages] }`)
            for (const [facet, pipeline] of Object.entries(stage.$facet))
                checkPipeline(pipeline, `${label}[${i}].$facet.${facet}`, depth + 1)
        }
        else
            checkValue(stage[name], `${label}[${i}].${name}`, depth + 1)
    })
}

function checkValue(value, label, depth) {
    if (depth > MAX_DEPTH)
        throw badRequest(`${label}: too deeply nested`)
    if (typeof value == "string") {
        if (FORBIDDEN_VARIABLES.some(variable => value.startsWith(variable)))
            throw badRequest(`${label}: ${value} is not allowed`)
        return
    }
    if (Array.isArray(value))
        return value.forEach((item, i) => checkValue(item, `${label}[${i}]`, depth + 1))
    if (!isPlainObject(value))
        return
    for (const [key, item] of Object.entries(value)) {
        if (FORBIDDEN.has(key))
            throw badRequest(`${label}: ${key} is not allowed in a pipeline`)
        if (key.includes("\0"))
            throw badRequest(`${label}: invalid field name`)
        checkValue(item, `${label}.${key}`, depth + 1)
    }
}

// queryOptions.advancedSearchPipeline: "logged" (default: with authentication on), true, false
function pipelineAllowed() {
    const setting = config.queryOptions?.advancedSearchPipeline
    if (setting === true || setting === "true")
        return true
    if (setting === false || setting === "false")
        return false
    return !config.authConfig?.disableAuth
}

// The aggregations the frontend can offer
const aggregationTypes = () => TYPES.filter(type => type != "pipeline" || pipelineAllowed())

// body.aggregate -> the aggregation, checked and completed (undefined: the list of documents)
function aggregationOption(body = {}) {
    const raw = body?.aggregate
    if (raw === undefined || raw === null)
        return undefined
    if (!isPlainObject(raw) || !TYPES.includes(raw.type))
        throw badRequest(`aggregate: { type } is needed, type one of ${TYPES.join(", ")}`)
    switch (raw.type) {
        case "count":
            return { type: "count" }
        case "distinct": {
            const sort = raw.sort ?? "count"
            if (!["count", "value"].includes(sort))
                throw badRequest(`aggregate: sort of distinct must be "count" or "value"`)
            return { type: "distinct", field: fieldPath(raw.field, "aggregate.field"), limit: limitOf(raw.limit, "aggregate"), sort }
        }
        case "stats": {
            const by = raw.by === undefined || raw.by === null ? [] : Array.isArray(raw.by) ? raw.by : [raw.by]
            if (by.length > MAX_BY)
                throw badRequest(`aggregate.by: at most ${MAX_BY} fields`)
            const byPaths = [...new Set(by.map((path, i) => fieldPath(path, `aggregate.by[${i}]`)))]
            const rawMeasures = raw.measures === undefined || raw.measures === null ? [] : raw.measures
            if (!Array.isArray(rawMeasures) || rawMeasures.length > MAX_MEASURES)
                throw badRequest(`aggregate.measures: a list of at most ${MAX_MEASURES} { op, field } is needed`)
            const measures = []
            rawMeasures.forEach((measure, i) => {
                if (!isPlainObject(measure) || !OPS.includes(measure.op))
                    throw badRequest(`aggregate.measures[${i}]: { op, field } is needed, op one of ${OPS.join(", ")}`)
                if (measure.op == "count")
                    return // always there
                const checked = { op: measure.op, field: fieldPath(measure.field, `aggregate.measures[${i}].field`) }
                if (!measures.some(m => measureLabel(m) == measureLabel(checked)))
                    measures.push(checked)
            })
            if (byPaths.some(path => path == "count" || measures.some(m => measureLabel(m) == path)))
                throw badRequest("aggregate.by: a field named as a measure (count, avg(...)...)")
            const labels = ["count", ...byPaths, ...measures.map(measureLabel)]
            let sort = { by: "count", order: -1 }
            if (raw.sort !== undefined && raw.sort !== null) {
                const sortBy = isPlainObject(raw.sort) ? raw.sort.by : raw.sort
                if (!labels.includes(sortBy))
                    throw badRequest(`aggregate.sort.by must be one of ${labels.join(", ")}`)
                sort = { by: sortBy, order: isPlainObject(raw.sort) && raw.sort.order !== undefined ? orderOf(raw.sort.order, "aggregate.sort") : sortBy == "count" ? -1 : 1 }
            }
            return { type: "stats", by: byPaths, measures, sort, limit: limitOf(raw.limit, "aggregate") }
        }
        case "pipeline":
            if (!pipelineAllowed())
                throw Object.assign(new Error("Aggregation pipelines are disabled (queryOptions.advancedSearchPipeline)"), { status: 403 })
            checkPipeline(raw.stages, "aggregate.stages")
            return { type: "pipeline", stages: raw.stages }
    }
}

// ---- the stages, after the $match of the search (one collection)

// distinct: the values of the field (arrays along the path opened), with how many times each one is there
function distinctStages({ field, sort }, cap) {
    const unwinds = field.split(".").map(() => ({ $unwind: "$v" }))
    return [
        { $project: { _id: 0, v: "$" + field } },
        ...unwinds,
        { $group: { _id: "$v", count: { $sum: 1 } } },
        { $sort: sort == "value" ? { _id: 1 } : { count: -1, _id: 1 } },
        { $limit: cap + 1 }
    ]
}

// stats: per measure field, the sum and the count of its numbers (avg = sum / count, also after merging the
// collections), its min and max; keys k0, k1... of the group (the fields of `by`), m0, m1... of the measure fields
function statsFields({ by, measures }) {
    const fields = [...new Set(measures.map(m => m.field))]
    return { keys: by.map((path, i) => ({ path, key: "k" + i })), fields: fields.map((path, i) => ({ path, key: "m" + i })) }
}

function statsStages(aggregation, cap) {
    const { keys, fields } = statsFields(aggregation)
    const group = { _id: Object.fromEntries(keys.map(({ path, key }) => [key, "$" + path])), count: { $sum: 1 } }
    for (const { path, key } of fields) {
        group[key + "_sum"] = { $sum: "$" + path }
        group[key + "_n"] = { $sum: { $cond: [{ $isNumber: "$" + path }, 1, 0] } }
        group[key + "_min"] = { $min: "$" + path }
        group[key + "_max"] = { $max: "$" + path }
    }
    // the order of the groups in each collection (then again after the merge)
    const { by: sortBy, order } = aggregation.sort
    const addFields = {}
    let sortKey
    if (sortBy == "count")
        sortKey = "count"
    else if (aggregation.by.includes(sortBy))
        sortKey = "_id." + keys.find(k => k.path == sortBy).key
    else {
        const measure = aggregation.measures.find(m => measureLabel(m) == sortBy)
        const key = fields.find(f => f.path == measure.field).key
        if (measure.op == "avg") {
            addFields._avg = { $cond: [{ $gt: ["$" + key + "_n", 0] }, { $divide: ["$" + key + "_sum", "$" + key + "_n"] }, null] }
            sortKey = "_avg"
        }
        else
            sortKey = key + "_" + measure.op
    }
    return [
        { $group: group },
        ...(Object.keys(addFields).length ? [{ $addFields: addFields }] : []),
        { $sort: { [sortKey]: order, _id: 1 } },
        { $limit: cap + 1 }
    ]
}

// ---- merging the collections

// BSON order of the types, enough to compare the min / max of different collections
function typeRank(value) {
    if (value === null || value === undefined) return 0
    if (typeof value == "number") return 1
    if (typeof value == "string") return 2
    if (value instanceof Date) return 8
    if (typeof value == "boolean") return 7
    if (value?._bsontype == "ObjectId" || value?._bsontype == "ObjectID") return 6
    if (Array.isArray(value)) return 4
    return 3
}
function compareValues(a, b) {
    const ra = typeRank(a), rb = typeRank(b)
    if (ra != rb)
        return ra - rb
    if (ra == 1 || ra == 8 || ra == 7)
        return Number(a) - Number(b)
    const ta = ra == 2 ? a : JSON.stringify(a), tb = rb == 2 ? b : JSON.stringify(b)
    return ta < tb ? -1 : ta > tb ? 1 : 0
}

const keyOf = value => JSON.stringify(value === undefined ? null : value)

function mergeDistinct(perCollection, { sort, limit }) {
    const merged = new Map()
    for (const rows of perCollection)
        for (const { _id, count } of rows) {
            const key = keyOf(_id)
            const entry = merged.get(key) || { value: _id, count: 0 }
            entry.count += count
            merged.set(key, entry)
        }
    const values = [...merged.values()].sort(sort == "value"
        ? (a, b) => compareValues(a.value, b.value)
        : (a, b) => b.count - a.count || compareValues(a.value, b.value))
    return { values: values.slice(0, limit), more: values.length > limit }
}

function mergeStats(perCollection, aggregation) {
    const { keys, fields } = statsFields(aggregation)
    const merged = new Map()
    for (const rows of perCollection)
        for (const row of rows) {
            const id = Object.fromEntries(keys.map(({ key }) => [key, row._id?.[key] ?? null]))
            const mapKey = keyOf(id)
            const entry = merged.get(mapKey)
            if (!entry) {
                merged.set(mapKey, { ...row, _id: id })
                continue
            }
            entry.count += row.count
            for (const { key } of fields) {
                entry[key + "_sum"] += row[key + "_sum"]
                entry[key + "_n"] += row[key + "_n"]
                for (const [op, sign] of [["min", 1], ["max", -1]]) {
                    const a = entry[key + "_" + op], b = row[key + "_" + op]
                    if (a === null || a === undefined || (b !== null && b !== undefined && sign * compareValues(b, a) < 0))
                        entry[key + "_" + op] = b
                }
            }
        }
    // as the answer shows them
    const groups = [...merged.values()].map(entry => {
        const group = {}
        for (const { path, key } of keys)
            group[path] = entry._id[key]
        group.count = entry.count
        for (const measure of aggregation.measures) {
            const key = fields.find(f => f.path == measure.field).key
            const n = entry[key + "_n"]
            group[measureLabel(measure)] =
                measure.op == "sum" ? (n ? entry[key + "_sum"] : null) :
                    measure.op == "avg" ? (n ? entry[key + "_sum"] / n : null) :
                        entry[key + "_" + measure.op] ?? null
        }
        return group
    })
    const { by: sortBy, order } = aggregation.sort
    groups.sort((a, b) => order * compareValues(a[sortBy], b[sortBy]) || compareValues(keyOf(keys.map(k => a[k.path])), keyOf(keys.map(k => b[k.path]))))
    return { groups: groups.slice(0, aggregation.limit), more: groups.length > aggregation.limit }
}

module.exports = {
    TYPES, OPS, PIPELINE_STAGES, FORBIDDEN, DEFAULT_LIMIT,
    sortOption, aggregationOption, aggregationTypes, pipelineAllowed, checkPipeline, measureLabel,
    distinctStages, statsStages, mergeDistinct, mergeStats, compareValues, maxResults
}
