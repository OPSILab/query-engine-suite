// Date filters of the Advanced search: a field whose value is { $gte, $lte } (or $gt / $lt) with dates as bounds, as
// the frontend sends its "Date" filters (ISO 8601 strings). The key is the path of the field from the top of the
// document, as for the other fields (e.g. data.record.created_at: created_at of the record of any element of data).
//   - a bound may be missing or null: only the other one applies; none left: the filter is dropped (no condition)
//   - the stored value is read as a date: a BSON Date, or a string beginning with YYYY-MM-DD in any ISO 8601 form
//     (with or without time, milliseconds, Z or an offset); other values never match
//   - every bound holds for the same value: on an array (data.record.created_at), one element must be in the range,
//     not one element after the start and another before the end
//   - with unwrap (services/unwrap.js), a field inside an unwrapped array: only the elements in the range are returned
// MongoDB compares strings as strings: it is asked for a range one day wider, as text (or exact, as BSON Date), and the
// documents (then the unwrapped elements) found are checked here, as dates. JSON / CSV file types: the field may be in
// the rows (json.<key>, csv.<key>), as the other fields. GeoJSON: not handled here (the fields are looked for in the
// properties of the features, see service.geojsonFilter): the bounds are sent as they are, the null ones dropped.

const LOWER = ["$gte", "$gt"]
const UPPER = ["$lte", "$lt"]
const DATE_TEXT = /^\d{4}-\d{2}-\d{2}/
const DAY = 24 * 3600 * 1000
const ymd = time => new Date(time).toISOString().split("T")[0]

const isPlainObject = value => value !== null && typeof value == "object" && !Array.isArray(value) && !(value instanceof Date)

// The bounds of a date filter, the empty ones left out ({} when none is left); undefined: not a date filter
function dateBounds(value) {
    if (!isPlainObject(value))
        return undefined
    const ops = Object.keys(value)
    if (!ops.length || ops.some(op => !LOWER.includes(op) && !UPPER.includes(op)))
        return undefined
    const bounds = {}
    for (const op of ops) {
        const bound = value[op]
        if (bound === null || bound === undefined || bound === "")
            continue
        if (typeof bound != "string" || !DATE_TEXT.test(bound) || isNaN(Date.parse(bound)))
            return undefined
        bounds[op] = bound
    }
    return bounds
}

// A stored value as a time (ms), NaN when it is not a date
function timeOf(value) {
    if (value instanceof Date)
        return value.getTime()
    if (typeof value == "string" && DATE_TEXT.test(value))
        return Date.parse(value)
    return NaN
}

function inRange(value, bounds) {
    const time = timeOf(value)
    if (isNaN(time))
        return false
    for (const [op, bound] of Object.entries(bounds)) {
        const limit = Date.parse(bound)
        if ((op == "$gte" && !(time >= limit)) || (op == "$gt" && !(time > limit)) ||
            (op == "$lte" && !(time <= limit)) || (op == "$lt" && !(time < limit)))
            return false
    }
    return true
}

// The values at a dotted path, through arrays as MongoDB does (a numeric segment is also an index)
function valuesAt(value, segments) {
    if (Array.isArray(value)) {
        const values = value.flatMap(element => valuesAt(element, segments))
        if (segments.length && /^\d+$/.test(segments[0]))
            values.push(...valuesAt(value[Number(segments[0])], segments.slice(1)))
        return values
    }
    if (!segments.length)
        return [value]
    if (!isPlainObject(value))
        return []
    return valuesAt(value[segments[0]], segments.slice(1))
}

// Where a field is looked for, by file type (as service.formatFilter does)
function pathsOf(key, format) {
    switch (format) {
        case "json": return ["json." + key]
        case "json+object": return [key, "json." + key]
        case "csv": return ["csv." + key]
        default: return [key]
    }
}

// The fields of an Advanced search split: the date filters out of them ({ key, bounds }), with the conditions for
// MongoDB in their place ($and, one day wider). format: the file type of the search (lower case).
function splitDateFilters(fields, format) {
    const rest = {}
    const dates = []
    for (const [key, value] of Object.entries(fields)) {
        const bounds = key.startsWith("$") ? undefined : dateBounds(value)
        if (bounds === undefined)
            rest[key] = value
        else if (format == "geojson") {
            if (Object.keys(bounds).length)
                rest[key] = bounds
        }
        else if (Object.keys(bounds).length)
            dates.push({ key, bounds })
    }
    if (dates.length)
        rest.$and = [...(Array.isArray(rest.$and) ? rest.$and : []), ...dates.map(({ key, bounds }) => {
            const asText = {}, asDate = {}
            for (const [op, bound] of Object.entries(bounds)) {
                const time = Date.parse(bound)
                asDate[op] = new Date(time)
                if (LOWER.includes(op))
                    asText.$gte = ymd(time - DAY)
                else
                    asText.$lte = ymd(time + DAY) + "￿" // after any text of that day
            }
            return { $or: [{ [key]: asText }, { [key]: asDate }] }
        })]
    return { fields: rest, dates }
}

// Does a document match the date filters (one value in the range each, at one of the paths of its file type)?
function documentMatches(doc, dates, format) {
    return dates.every(({ key, bounds }) =>
        pathsOf(key, format).some(path => valuesAt(doc, path.split(".")).some(value => inRange(value, bounds))))
}

// An unwrapped result (unWrappedFrom: the path of its array): for every date filter whose field is inside that array,
// the value of the element must be in the range; the other filters were checked on the document
function rowMatches(row, dates, format) {
    const from = row?.unWrappedFrom
    if (typeof from != "string")
        return true
    return dates.every(({ key, bounds }) => {
        const inside = pathsOf(key, format).filter(path => path == from || path.startsWith(from + "."))
        if (!inside.length)
            return true
        return inside.some(path => (path == from ? [row.value] : valuesAt(row, path.slice(from.length + 1).split(".")))
            .some(value => inRange(value, bounds)))
    })
}

// ---- The same check inside MongoDB, for the aggregations of the Advanced search (services/aggregate.js): there the
// documents are counted or grouped by MongoDB and never read here, so the check of documentMatches is written as an
// expression ($expr) run after the $match one day wider. The same rules as timeOf / valuesAt / inRange:
//  - a BSON Date as it is; a text: YYYY-MM-DD (UTC midnight, as Date.parse), or with a time (T or a space, minutes,
//    seconds, fractions) read with its Z or offset (+02:00 / +0200), or without them in the time zone of the
//    Query-Engine (as Date.parse); anything else never matches (also what Date.parse would read in some way, such as
//    an offset without minutes or an impossible day like 02-30: never in range here, a rare difference);
//  - the values at the path through the arrays as valuesAt, arrays inside arrays opened up to NESTED_ARRAYS levels;
//  - a path with a numeric segment (an index too, for valuesAt): not written here, undefined (the caller keeps the
//    approximate range and says so).
const NESTED_ARRAYS = 5
const DATE_ONLY = "^\\d{4}-\\d{2}-\\d{2}$"
const DATE_TIME = "^\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}(:\\d{2}(\\.\\d+)?)?"
const WITH_ZONE = DATE_TIME + "([Zz]|[+-]\\d{2}:?\\d{2})$"
const WITHOUT_ZONE = DATE_TIME + "$"
// the time zone in which Date.parse reads a date and time without Z or offset
const localZone = () => Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC"

// arrays in the list opened, `levels` times
function flattened(list, levels = NESTED_ARRAYS) {
    let expr = list
    for (let i = 0; i < levels; i++)
        expr = { $reduce: { input: expr, initialValue: [], in: { $concatArrays: ["$$value", { $cond: [{ $isArray: "$$this" }, "$$this", ["$$this"]] }] } } }
    return expr
}

// The values at a path of the document ($$ROOT), as valuesAt (without numeric segments)
function valuesExpr(segments) {
    let nodes = ["$$ROOT"]
    for (const segment of segments)
        nodes = { $map: { input: flattened(nodes), as: "node", in: { $cond: [{ $eq: [{ $type: "$$node" }, "object"] }, "$$node." + segment, null] } } }
    return flattened(nodes)
}

const isText = (value, regex) => ({ $and: [{ $eq: [{ $type: value }, "string"] }, { $regexMatch: { input: value, regex } }] })

// A value as a date (null when it is not one), as timeOf
function timeExpr(value) {
    return {
        $switch: {
            branches: [
                { case: { $eq: [{ $type: value }, "date"] }, then: value },
                { case: isText(value, DATE_ONLY), then: { $dateFromString: { dateString: value, timezone: "UTC", onError: null, onNull: null } } },
                { case: isText(value, WITH_ZONE), then: { $dateFromString: { dateString: value, onError: null, onNull: null } } },
                { case: isText(value, WITHOUT_ZONE), then: { $dateFromString: { dateString: value, timezone: localZone(), onError: null, onNull: null } } }
            ],
            default: null
        }
    }
}

const COMPARE = { $gte: "$gte", $gt: "$gt", $lte: "$lte", $lt: "$lt" }

// Is one of the values at one of the paths of the filter in its range (both bounds on the same value)?
function filterExpr({ key, bounds }, format) {
    const inRange = {
        $let: {
            vars: { time: timeExpr("$$value") },
            in: { $and: [{ $ne: ["$$time", null] }, ...Object.entries(bounds).map(([op, bound]) => ({ [COMPARE[op]]: ["$$time", new Date(Date.parse(bound))] }))] }
        }
    }
    return {
        $or: pathsOf(key, format).map(path => ({
            $anyElementTrue: [{ $map: { input: valuesExpr(path.split(".")), as: "value", in: inRange } }]
        }))
    }
}

// The date filters of a search as one condition for $expr (as documentMatches); undefined: one of them can't be
// written (a numeric segment in its path), the documents found then stay those of the range one day wider
function mongoDateCondition(dates, format) {
    if (!dates.length || dates.some(({ key }) => pathsOf(key, format).some(path => path.split(".").some(segment => /^\d+$/.test(segment)))))
        return undefined
    return { $and: dates.map(date => filterExpr(date, format)) }
}

module.exports = { splitDateFilters, documentMatches, rowMatches, dateBounds, valuesAt, mongoDateCondition, timeExpr }
