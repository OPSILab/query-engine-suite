const logger = require('percocologger')
const log = logger.info
const Value = require('../models/Value')
const Key = require('../models/Key')
const Entries = require('../models/Entries')
const queryCache = require('./queryCache')
const { timeLimit } = require('./queryGuards')
const aggregate = require('./aggregate')
const isPlainObject = value => value !== null && typeof value == "object" && !Array.isArray(value)
const dateFilter = require('./dateFilter')
const { json2csv } = require('../../utils/common')
const config = require('../../config')
const minioWriter = require("../../inputConnectors/minioConnector")
const httpClient = require('../../utils/httpClient')
const getClient = require('../../inputConnectors/postgresConnector')
const requestCancel = require('./requestCancel')
const { Query: PgQuery, Client: PgClient } = require('pg')
const mongoose = require("mongoose")
let client
function setClient() {
    client = getClient()
}

let forbiddenTables = new Set(['users', 'credentials'])

// Visibility filter for keys/values/entries suggestions.
// With disableAuth there is no user to scope: no filter at all (every key, value and entry is visible).
function suggestionsVisibilityFilter(prefix, bucketName, visibility) {
    if (config.authConfig?.disableAuth)
        return {}
    if (visibility == "private")
        return { visibility: prefix.split("/")[0] }
    if (visibility == "shared")
        return { visibility: bucketName.toUpperCase() + " SHARED Data" }
    return { visibility: "public-data" }
}

// ---- Advanced search
const ADVANCED_SEARCH_MAX = () => Number(config.queryOptions?.advancedSearchMaxResults) > 0 ? Number(config.queryOptions.advancedSearchMaxResults) : 1000

// fileName / path / fileType of the MinIO object a document comes from (shown by the frontend)
function withFileInfo(obj) {
    if (typeof obj.name === "string") {
        const parts = obj.name.split("/")
        obj.fileName = parts[parts.length - 2]
        obj.path = obj.name
        obj.fileType = obj.name.split(".").pop()
    }
    return obj
}

// The Advanced search form sends text (utils/common.objectCheck leaves the plain values as text): a number typed in a
// field matches that text and that number, since numbers are stored as numbers (JSON files, the datapoints' value,
// ...) and as text (CSV files): "1234.5" alone would never match 1234.5, 1234.5 never "1234.5". Likewise true /
// false / null: the boolean (or null) and the text.
const NUMBER_TEXT = /^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/
const LITERALS = { true: true, false: false, null: null }
function textOrNumber(value) {
    if (typeof value !== "string")
        return value
    const text = value.trim()
    if (NUMBER_TEXT.test(text))
        return { $in: [value, Number(text)] }
    if (Object.prototype.hasOwnProperty.call(LITERALS, text))
        return { $in: [value, LITERALS[text]] }
    return value
}

// Where the fields of an Advanced search are looked for, by file type (see mongoQuery)
function formatFilter(query, format) {
    switch (format) {
        case "json": return { json: { $elemMatch: query } }
        case "json+object": return { $or: [query, { json: { $elemMatch: query } }] }
        case "csv": return { csv: { $elemMatch: query } }
        case "geojson": return geojsonFilter(query)
        default: return query
    }
}

// GeoJSON: every field is looked for at the top level of the document (e.g. the source of an API record, see the
// Source-Connector's common.getEntries) or in the properties of a feature; those in the properties must be in the same
// feature, together with the coordinates (always in the geometry). One $or with a branch per way of splitting the
// fields between the top level and the feature (2^n): a single scan of the collection, as before. Above
// GEOJSON_SPLIT_MAX fields, each one on its own (top level or any feature: no longer the same feature).
const GEOJSON_SPLIT_MAX = 6
function geojsonFilter(query) {
    const keys = Object.keys(query).filter(key => key != "coordinates")
    const coordinates = query.coordinates
    // fields in the properties of one feature, with the coordinates if asked
    function inFeature(featureKeys) {
        const properties = {}
        for (const key of featureKeys)
            properties[`properties.${key}`] = query[key]
        if (coordinates === undefined)
            return featureKeys.length ? { features: { $elemMatch: properties } } : { features: { $exists: true } }
        // a coordinate at any depth of Point / LineString / Polygon / MultiPolygon geometries
        let coordinate = { $eq: Number(coordinates) }
        const depths = []
        for (let depth = 1; depth <= 4; depth++) {
            coordinate = { $elemMatch: coordinate }
            depths.push({ features: { $elemMatch: { ...properties, "geometry.coordinates": coordinate } } })
        }
        return { $or: depths }
    }
    const atTopLevel = topKeys => Object.fromEntries(topKeys.map(key => [key, query[key]]))
    if (keys.length > GEOJSON_SPLIT_MAX)
        return { $and: [...keys.map(key => ({ $or: [{ [key]: query[key] }, inFeature([key])] })), inFeature([])] }
    const branches = []
    for (let mask = 0; mask < 2 ** keys.length; mask++) {
        const top = keys.filter((_, i) => mask & (1 << i))
        const feature = keys.filter((_, i) => !(mask & (1 << i)))
        branches.push(top.length ? { $and: [atTopLevel(top), inFeature(feature)] } : inFeature(feature))
    }
    return branches.length == 1 ? branches[0] : { $or: branches }
}

// The MongoDB filter of an Advanced search in a collection (filterFor), with the file type and the date filters
// ({ $gte, $lte } with dates: asked one day wider, the documents found then checked as dates, services/dateFilter.js)
// options (services/aggregate.searchOptions), none: every filter, as always.
//  - sameElement "data": the filters on data.<...> (not the date filters) together on one element of data
//    ({ data: { $elemMatch: { ... } } }); not with GeoJSON
//  - match "any": at least one filter (a $or of the filters, each one as with its file type alone); the date filters
//    are then checked exactly by MongoDB (dateFilter.mongoDateCondition, $expr): datesChecked, nothing to check after.
//    Not with a date filter whose path has an index (it can't be checked so): 400.
function searchFilter(query, prefix, bucket, visibility, options = {}) {
    const format = query.format?.toLowerCase()
    const { format: _format, ...searchedFields } = query
    const { fields, dates } = dateFilter.splitDateFilters(searchedFields, format)
    for (const key in fields)
        if (!(format == "geojson" && key == "coordinates")) // compared as a number already
            fields[key] = textOrNumber(fields[key])
    const visible = c => collectionVisibilityFilter(c, prefix, bucket, visibility)
    if (options.match != "any" && !options.sameElement)
        return { format, dates, filterFor: c => ({ $and: [formatFilter(fields, format), visible(c)] }) }
    // sameElement: the filters on <path>.<...> as one condition { <path>: { $elemMatch } } (with the file type: inside
    // the rows, as the other fields)
    let element
    if (options.sameElement) {
        if (format == "geojson")
            throw Object.assign(new Error("sameElement: not with the GeoJSON file type (its fields are already in the same feature)"), { status: 400 })
        const prefixPath = options.sameElement + "."
        const inside = Object.keys(fields).filter(key => key.startsWith(prefixPath))
        if (inside.length) {
            element = { [options.sameElement]: { $elemMatch: Object.fromEntries(inside.map(key => [key.slice(prefixPath.length), fields[key]])) } }
            for (const key of inside)
                delete fields[key]
        }
    }
    if (options.match != "any") {
        const all = element ? { ...fields, $and: [...(fields.$and || []), element] } : fields
        return { format, dates, filterFor: c => ({ $and: [formatFilter(all, format), visible(c)] }) }
    }
    // match any: the date conditions (one day wider) are in fields.$and, one per date filter, in the order of dates
    const { $and: wide = [], ...plain } = fields
    const conditions = Object.entries(plain).map(([key, value]) => formatFilter({ [key]: value }, format))
    if (element)
        conditions.push(formatFilter(element, format))
    dates.forEach((date, i) => {
        const exact = dateFilter.mongoDateCondition([date], format)
        if (!exact)
            throw Object.assign(new Error(`match "any": the date filter ${date.key} has an index in its path, it can't be checked exactly with the others`), { status: 400 })
        conditions.push({ $and: [formatFilter({ $and: [wide[i]] }, format), { $expr: exact }] })
    })
    const any = conditions.length ? { $or: conditions } : {}
    return { format, dates, datesChecked: true, filterFor: c => ({ $and: [any, visible(c)] }) }
}

// queryOptions.allowDiskUse: sorts and aggregations may write to disk on MongoDB beyond its memory limit (100 MB)
const diskUse = needed => needed && config.queryOptions?.allowDiskUse === true ? { allowDiskUse: true } : {}

// The errors of MongoDB caused by what the user asked (an invalid pipeline, a sort / group beyond the memory limit):
// 400 with the message of MongoDB, instead of 500. userInput: every error of MongoDB but the time limit (pipelines).
const MEMORY_LIMIT_CODES = new Set([292, 16819, 16820, 16945, 146])
// The SQL query of a cancelled request: out of the queue of the client if it has not started yet, else cancelled on
// PostgreSQL (pg_cancel_backend of the backend of the client, from a short connection of the same user: allowed
// without special roles)
async function cancelSql(client, sql, connection = config.postgreReaderConfig) {
    const queued = client.queryQueue ? client.queryQueue.indexOf(sql) : -1
    if (queued >= 0) {
        client.queryQueue.splice(queued, 1)
        return "dequeued"
    }
    if (client.activeQuery !== sql || !client.processID)
        return "not running"
    const canceller = new PgClient(connection)
    try {
        await canceller.connect()
        await canceller.query("SELECT pg_cancel_backend($1)", [client.processID])
        return "cancelled"
    }
    finally {
        await canceller.end().catch(() => { })
    }
}

async function mongoErrors(run, userInput = false) {
    try {
        return await run()
    }
    catch (error) {
        const fromMongo = error?.name == "MongoServerError" && error.code != 50
        if (fromMongo && MEMORY_LIMIT_CODES.has(error.code))
            throw Object.assign(new Error(`MongoDB: ${error.message} (too much to sort or group in memory: narrow the search, or set queryOptions.allowDiskUse)`), { status: 400 })
        if (fromMongo && userInput)
            throw Object.assign(new Error(`MongoDB: ${error.message}`), { status: 400 })
        throw error
    }
}

// ---- keys / values / entries suggestions
// page = { limit, skip }: one page, sorted, { items, hasMore } (read limit + 1 to know if there is more).
// No page (older clients): at most SUGGESTIONS_MAX + 1 documents are read - never the whole collection - and above
// SUGGESTIONS_MAX keys / values answer the "too many" message, entries the first SUGGESTIONS_MAX.
// SUGGESTIONS_MAX: queryOptions.suggestionsMaxResults (default 500), also the highest page size.
const SUGGESTIONS_MAX = () => Number.isInteger(Number(config.queryOptions?.suggestionsMaxResults)) && Number(config.queryOptions.suggestionsMaxResults) > 0 ? Number(config.queryOptions.suggestionsMaxResults) : 500
const TOO_MANY_SUGGESTIONS = ["Too many suggestions. Type some characters in order to reduce them"]
const escapeRegex = text => String(text ?? "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
const startsWith = text => ({ $regex: "^" + escapeRegex(text), $options: "i" })
const equalsIgnoringCase = text => ({ $regex: "^" + escapeRegex(text) + "$", $options: "i" })

async function suggestions(Model, filter, projection, sort, page, tooMany) {
    if (page) {
        const rows = await Model.find(filter, projection, timeLimit()).sort(sort).skip(page.skip).limit(page.limit + 1).lean()
        return { items: rows.slice(0, page.limit), hasMore: rows.length > page.limit }
    }
    const max = SUGGESTIONS_MAX()
    const rows = await Model.find(filter, projection, timeLimit()).limit(max + 1).lean()
    if (rows.length > max)
        return tooMany ? TOO_MANY_SUGGESTIONS : rows.slice(0, max)
    return rows
}

// Everything with disableAuth, otherwise only what the user may see for the selected visibility (see visibility.js).
const { objectFilter, collectionVisibilityFilter, visibleIn } = require('./visibility')
const { connectors, defaultCollections, storedCollections, collectionModel } = require('./collections')

// keys / values / entries of some collections only (the Source-Connector writes the connectors in `connectors`).
// No collections: queryOptions.defaultCollections (default api + minio: no datapoints). Documents written before the
// connectors existed have no `connectors`: they come from the API records and MinIO files (datapoints were not
// indexed then), so they count as api / minio until the rebuild.
function connectorsFilter(collections = defaultCollections()) {
    const conditions = [{ connectors: { $in: collections } }]
    if (collections.includes("api") || collections.includes("minio"))
        conditions.push({ connectors: { $exists: false } })
    return { $or: conditions }
}
// keys / values / entries of one Advanced search file type only: the formats of their refs (written by the
// Source-Connector, see its entriesStore.entriesFormat) that the file type searches (see formatFilter).
// Documents written before the formats existed have no `formats`: suggested for every file type until the rebuild.
const SUGGESTION_FORMATS = {
    json: ["object", "json"], // top-level fields or rows of JSON arrays ("json+object")
    csv: ["csv"],
    geojson: ["geojson"],
    object: ["object"]        // no file type: top-level fields only
}
function formatsFilter(format) {
    if (format === undefined)
        return {}
    return { $or: [{ formats: { $in: SUGGESTION_FORMATS[format] } }, { formats: { $exists: false } }] }
}
// the filters of the suggestions: collections and file type
const suggestionScope = (collections, format) => ({ $and: [connectorsFilter(collections), formatsFilter(format)] })
const simpleSearch = require('./simpleSearch')

async function listCollections() {
    try {
        const collections = await mongoose.connection.db.listCollections().toArray();
        const collectionNames = collections.map(c => c.name);
        return collectionNames;
    } catch (err) {
        logger.error(err);
    }
}

module.exports = {
    _cancelSql: cancelSql, // tests

    // GraphQL datapoints cache: one collection, versioned (services/queryCache.js)
    backupCache: queryCache.backupCache,
    restoreCache: queryCache.restoreCache,
    resetCache: queryCache.resetCache,
    resetBackup: queryCache.resetBackup,
    listCache: queryCache.listCache,

    listCollections,

    async manageCollections(view) {
        let collections = await this.listCollections()
        return view.replace(/\/\/ here[\s\S]*?\/\/ to here/, "const dbCollections =" + JSON.stringify(collections));
    },

    async deleteCollection(collectionName) {
        await mongoose.connection.dropCollection(collectionName);
    },

    SUGGESTIONS_MAX,
    SUGGESTION_FORMATS,

    // search: prefix, case insensitive, taken literally (not a regex)
    // collections: only the suggestions coming from those collections (undefined: all)
    // format: only the suggestions of that Advanced search file type (SUGGESTION_FORMATS; undefined: all)
    async getKeys(prefix, bucketName, visibility, search, page, collections, format) {
        const filter = { key: startsWith(search), ...suggestionsVisibilityFilter(prefix, bucketName, visibility), ...suggestionScope(collections, format) }
        return suggestions(Key, filter, { key: 1, _id: 0 }, { key: 1 }, page, true)
    },

    // Keys whose values are not (all) suggested: the Source-Connector leaves them out of values / entries for some
    // origins (orion.datapointsNotIndexed, e.g. the datapoints' `value`) and lists those origins in valuesNotIndexed.
    async getKeysWithValuesNotIndexed(prefix, bucketName, visibility, collections) {
        const filter = { "valuesNotIndexed.0": { $exists: true }, ...suggestionsVisibilityFilter(prefix, bucketName, visibility), ...connectorsFilter(collections) }
        const rows = await Key.collection.find(filter, { projection: { key: 1, _id: 0 }, ...timeLimit() }).sort({ key: 1 }).limit(SUGGESTIONS_MAX()).toArray()
        return { keys: rows.map(row => row.key) }
    },

    async getValues(prefix, bucketName, visibility, search, page, collections, format) {
        const filter = { value: startsWith(search), ...suggestionsVisibilityFilter(prefix, bucketName, visibility), ...suggestionScope(collections, format) }
        return suggestions(Value, filter, { value: 1, _id: 0 }, { value: 1 }, page, true)
    },

    // MinIO files: record.insertedBy
    async updateOwner(bearer, email) {
        const Source = collectionModel("minio")
        let sources = await Source.find({ name: { $regex: email, $options: 'i' } });
        let sourcesDetails = (await httpClient.get(config.minioConfig.ownerInfoEndpoint + "/user/listFiles?email=" + email,
            {
                headers: {
                    Authorization: bearer
                }
            })).data
        for (let source of sources) {
            let owner
            let ownerEmail = sourcesDetails.find(obj => obj.objectPath == source.record.name)?.insertedBy
            if (ownerEmail) {
                source.record.insertedBy = ownerEmail
                await Source.updateOne({ _id: source._id }, { $set: { "record.insertedBy": ownerEmail } })
            }
            else
                try {
                    owner = (await httpClient.get(config.minioConfig.ownerInfoEndpoint + "/createdBy?filePath=" + source.record.name + "&etag=" + source.record.etag,
                        {
                            headers: {
                                Authorization: bearer
                            }
                        })).data
                    source.record.insertedBy = owner
                    await source.save()
                }
                catch (error) {
                    logger.error(error.toString())
                }
        }
        process.queryEngine.updatedOwners[email] = true
    },

    // exactKey / exactValue: that field must be the whole text (still case insensitive), not just start with it
    async getEntries(prefix, bucketName, visibility, searchKey, searchValue, page, { exactKey = false, exactValue = false, collections, format } = {}) {
        const filter = {
            key: exactKey ? equalsIgnoringCase(searchKey) : startsWith(searchKey),
            value: exactValue ? equalsIgnoringCase(searchValue) : startsWith(searchValue),
            ...suggestionsVisibilityFilter(prefix, bucketName, visibility),
            ...suggestionScope(collections, format)
        }
        return suggestions(Entries, filter, { key: 1, value: 1, _id: 0 }, { key: 1, value: 1 }, page, false)
    },


    async minioListObjects(bucketName) {
        return await minioWriter.listObjects(bucketName)
    },

    ADVANCED_SEARCH_MAX,

    /**
     * Advanced search on the collections of the connectors (collections.js): `collections` (default: api and
     * minio, see below; those not stored in MongoDB are skipped). Where the fields are looked for depends on the format:
     * "object" / none: top-level fields; "json": the rows of JSON arrays; "json+object": either (the "JSON" file
     * type); "csv": CSV rows; "geojson": feature properties (and coordinates) - in every collection.
     * Only what the user may see (visibility in the query, then checked on each document), sorted by _id in each
     * collection. Without `collections` (older clients): queryOptions.defaultCollections, the results as they were (no
     * `_collection`); with it, every result has `_collection` (its collection id).
     * page = { limit, skip }: up to `limit` results per collection; skip is a number (every collection) or
     * { <collection>: n }. Answer { results, hasMore, limit, skip, next }: next = { <collection>: skip } of the
     * collections with more results (send it as page.skip, with those collections, for the next page).
     * Without page: the list, at most ADVANCED_SEARCH_MAX documents per collection (a RESULTS_TRUNCATED warning,
     * with the collection as source, for each one that had more).
     */
    async mongoQuery(query, prefix, bucket, visibility, page, warnings = [], collections, sort, filterOptions) {
        const { format, dates, datesChecked, filterFor } = searchFilter(query, prefix, bucket, visibility, filterOptions)
        const searched = (collections || defaultCollections()).filter(c => storedCollections().includes(c))
        const max = ADVANCED_SEARCH_MAX()
        const limit = page ? page.limit : max
        const skipOf = c => !page ? 0 : typeof page.skip === "object" && page.skip !== null ? (page.skip[c] || 0) : (page.skip || 0)
        // body.sort (services/aggregate.sortOption): those fields, then _id as without it (same order on every page)
        const order = { ...(sort || {}), ...(sort && "_id" in sort ? {} : { _id: 1 }) }
        const perCollection = await Promise.all(searched.map(async c => {
            const rows = await mongoErrors(() => collectionModel(c).find(filterFor(c), null, { ...timeLimit(), ...diskUse(sort) }).sort(order).skip(skipOf(c)).limit(limit + 1).lean())
            const results = rows.slice(0, limit)
                .filter(obj => visibleIn(c, obj, prefix, bucket, visibility))
                .filter(obj => !dates.length || datesChecked || dateFilter.documentMatches(obj, dates, format))
                .map(obj => c == "minio" ? withFileInfo(obj) : obj)
                .map(obj => collections ? { ...obj, _collection: c } : obj)
            return { c, results, more: rows.length > limit }
        }))
        const results = perCollection.flatMap(r => r.results)
        if (page) {
            const next = Object.fromEntries(perCollection.filter(r => r.more).map(r => [r.c, skipOf(r.c) + limit]))
            const skip = Object.fromEntries(searched.map(c => [c, skipOf(c)]))
            return { results, hasMore: Object.keys(next).length > 0, limit, skip, next }
        }
        for (const r of perCollection.filter(r => r.more))
            warnings.push({ kind: "runtime", code: "RESULTS_TRUNCATED", source: r.c, message: `Only the first ${max} results of ${r.c} are returned: ask for pages (page: { limit, skip })` })
        return results
    },

    /**
     * Advanced search aggregations (services/aggregate.js): count, distinct, stats, pipeline, on the documents the
     * search finds (searchFilter, as mongoQuery) in each collection, merged. `aggregation`: aggregationOption.
     */
    async aggregateQuery(query, prefix, bucket, visibility, aggregation, warnings = [], collections, filterOptions) {
        const { format, dates, datesChecked, filterFor } = searchFilter(query, prefix, bucket, visibility, filterOptions)
        const searched = (collections || defaultCollections()).filter(c => storedCollections().includes(c))
        const cap = aggregate.maxResults()
        // date filters: the $match asks for a range wider than the one asked (dates as text); the documents are not read
        // here, so the check of the dates is a stage of MongoDB too (dateFilter.mongoDateCondition), exact as the list
        // of documents. Only a path with a numeric segment can't be written: the range stays wider, with a warning.
        const exactDates = dates.length && !datesChecked ? dateFilter.mongoDateCondition(dates, format) : undefined
        if (dates.length && !datesChecked && !exactDates)
            warnings.push({ kind: "runtime", code: "DATE_FILTER_APPROXIMATE", message: `Date filters (${dates.map(d => d.key).join(", ")}) with an index in the path are applied by MongoDB on the text of the dates, on a wider range: the ${aggregation.type} may count documents of the day before the range and of up to two days after it` })
        const dateStages = exactDates ? [{ $match: { $expr: exactDates } }] : []
        const options = { ...timeLimit(), ...diskUse(true) }
        const run = (c, stages) => mongoErrors(() => collectionModel(c).aggregate([{ $match: filterFor(c) }, ...dateStages, ...stages]).option(options), aggregation.type == "pipeline")
        // at most `cap` values / groups per collection (one more read: are there more?)
        const capped = (perCollection, what) => {
            const over = perCollection.some(rows => rows.length > cap)
            if (over && searched.length > 1)
                warnings.push({ kind: "runtime", code: "GROUPS_TRUNCATED", message: `More than ${cap} ${what} in a collection: only the first ${cap} of each one are merged, the order and the counts across collections may miss some` })
            return { perCollection: perCollection.map(rows => rows.slice(0, cap)), over }
        }
        switch (aggregation.type) {
            case "count": {
                const counts = await Promise.all(searched.map(c => dateStages.length
                    ? run(c, [{ $count: "n" }]).then(rows => rows[0]?.n ?? 0)
                    : mongoErrors(() => collectionModel(c).countDocuments(filterFor(c), timeLimit()))))
                return { type: "count", total: counts.reduce((a, b) => a + b, 0), collections: Object.fromEntries(searched.map((c, i) => [c, counts[i]])) }
            }
            case "distinct": {
                const { perCollection, over } = capped(await Promise.all(searched.map(c => run(c, aggregate.distinctStages(aggregation, cap)))), "values")
                const { values, more } = aggregate.mergeDistinct(perCollection, aggregation)
                return { type: "distinct", field: aggregation.field, values, hasMore: more || over }
            }
            case "stats": {
                const { perCollection, over } = capped(await Promise.all(searched.map(c => run(c, aggregate.statsStages(aggregation, cap)))), "groups")
                const { groups, more } = aggregate.mergeStats(perCollection, aggregation)
                return { type: "stats", by: aggregation.by, measures: ["count", ...aggregation.measures.map(aggregate.measureLabel)], groups, hasMore: more || over }
            }
            case "fields": {
                const perCollection = await Promise.all(searched.map(c => run(c, aggregate.fieldsStages(aggregation))))
                const { documents, sampled, fields, more } = aggregate.mergeFields(perCollection, aggregation)
                return { type: "fields", documents, sampled, fields, hasMore: more }
            }
            case "sample": {
                const perCollection = await Promise.all(searched.map(c => run(c, [{ $sample: { size: aggregation.size } }])))
                const rows = perCollection.flatMap((rows, i) => rows.map(row => {
                    const obj = searched[i] == "minio" ? withFileInfo(row) : row
                    return collections ? { ...obj, _collection: searched[i] } : obj
                }))
                // shuffled (Fisher-Yates): with more collections, a sample of all of them
                for (let i = rows.length - 1; i > 0; i--) {
                    const j = Math.floor(Math.random() * (i + 1));
                    [rows[i], rows[j]] = [rows[j], rows[i]]
                }
                return { type: "sample", results: rows.slice(0, aggregation.size), hasMore: false }
            }
            case "pipeline": {
                const perCollection = await Promise.all(searched.map(c => run(c, [...aggregation.stages, { $limit: cap + 1 }])))
                const results = perCollection.flatMap((rows, i) => rows.slice(0, cap).map(row => isPlainObject(row) ? { ...row, _collection: searched[i] } : row))
                for (const [i, rows] of perCollection.entries())
                    if (rows.length > cap)
                        warnings.push({ kind: "runtime", code: "RESULTS_TRUNCATED", source: searched[i], message: `Only the first ${cap} results of the pipeline on ${searched[i]} are returned` })
                return { type: "pipeline", results, hasMore: perCollection.some(rows => rows.length > cap) }
            }
        }
    },

    // Simple search on the original sources: the MinIO files and - live, for public data - the APIs and Orion
    // (simpleSearch.js). `warnings` collects what was not searched or is incomplete (config and runtime).
    simpleSearchLimits() {
        return simpleSearch.limits()
    },

    // collections: minio (the files, read from MinIO), api / orion / sql / redis / cassandra / mongodb /
    // elasticsearch / kafka (searched live);
    // default: all of them
    async rawQuery(query, prefix, bucket, visibility, warnings = [], collections = connectors()) {
        logger.info("Raw query")
        let objects = []
        if (visibility == "public")
            bucket = "public-data"
        const options = simpleSearch.options()
        const selected = new Set(collections)
        if (options.minio !== false && selected.has("minio")) {
            // the latest version of each file; simpleSearchOptions.minioConcurrency files read at the same time
            // (default 1: one after the other), the results in the order of the listing whatever the value
            const listed = (await minioWriter.listObjects(bucket)).filter(obj => obj.size && obj.isLatest)
            const concurrency = Math.min(64, Math.max(1, Math.floor(Number(options.minioConcurrency)) || 1))
            const read = new Array(listed.length)
            let next = 0
            await Promise.all(Array.from({ length: Math.min(concurrency, listed.length) }, async () => {
                while (next < listed.length && !requestCancel.cancelled()) {
                    const index = next++
                    const obj = listed[index]
                    try {
                        const objectGot = await minioWriter.getObject(bucket, obj.name, obj.name?.split(".").pop())
                        read[index] = { raw: objectGot, record: { ...obj, bucketName: bucket }, name: obj.name }
                    }
                    catch (error) {
                        logger.error(error)
                    }
                }
            }))
            objects.push(...read.filter(Boolean))
        }
        // API / Orion records and the rows of the databases are public data: searched for the public visibility (or
        // everything, with disableAuth)
        const live = ["api", "orion", "sql", ...require("../../utils/plugins").connectors().map(connector => connector.key)]
        if ((visibility == "public" || config.authConfig?.disableAuth) && live.some(c => selected.has(c))) {
            warnings.push(...simpleSearch.limits().filter(w => w.collection != "minio" && selected.has(w.collection)))
            objects.push(...await simpleSearch.searchLive(query.value, warnings, Object.fromEntries(live.map(c => [c, selected.has(c)]))))
        }
        if (options.minio === false && selected.has("minio"))
            warnings.unshift(...simpleSearch.limits().filter(w => w.collection == "minio"))
        // no value ("Find all"): no text filter at all, only the visibility
        const value = query.value
        const contains = value
            ? obj => (typeof obj.raw == "string" ? obj.raw : JSON.stringify(obj.raw) ?? "").includes(value)
            : () => true
        return objects.filter(obj => objectFilter(obj, prefix, bucket, visibility) && contains(obj))

    },

    async querySQL(response, query, prefix, bucket, visibility) {
        /*if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(bucket))
            throw new Error('Invalid table name');
        else if (bucket == "users")
            bucket = "users_table"
        else if (bucket == "credentials")
            bucket = "credentials_table"
        else if (bucket == "default")
            bucket = "default_table"
        else if (bucket == "status")
            bucket = "status_table"
        else if (bucket == "sources")
            bucket = "sources_table"*/
        if (config.queryOptions?.SQLQuery === false)
            return response.status(400).send("SQL queries are disabled (queryOptions.SQLQuery = false)")
        while (process.postgreInit == "busy")
            await new Promise(resolve => setTimeout(resolve, 1000));
        if (!client)
            setClient()
        // PostgreSQL not reachable at the start (its error is in the log): an answer, not a crash
        if (!client)
            return response.status(503).send("PostgreSQL is not reachable")
        /*client.query(
            `SELECT 1
             FROM information_schema.tables
             WHERE table_schema = 'public'
               AND table_name = $1`,
            [bucket], async (err, res) => {
                if (err) {
                    logger.error("ERROR");
                    logger.error(err);
                    return response.status(500).json(err.toString())
                }
                else if (res.rows.length === 0) {
                    logger.error("ERROR");
                    logger.error("Table does not exist");
                    return response.status(500).json("Table does not exist")
                }
                else
                    */
                    const sql = new PgQuery(query, undefined, (err, res) => {
                        stopCancel()
                        if (requestCancel.cancelled())
                            return logger.info("Query sql cancelled by the client")
                        if (err) {
                            logger.error("ERROR");
                            logger.error(err);
                            response.status(500).json(err.toString())
                            logger.info("Query sql finished with errors")
                            return;
                        }
                        else {
                            response.send(res.rows.filter(obj => objectFilter(obj, prefix, bucket, visibility)).map(obj => obj.element && obj.name.split(".").pop() == "csv" ? { ...obj, element: json2csv(obj.element) } : obj))
                            logger.info(res.rows);
                            logger.info("Query sql finished")
                        }
                    });
                    // the client goes away (Cancel): the query taken out of the queue, or stopped on PostgreSQL
                    const stopCancel = requestCancel.onAbort(() => cancelSql(client, sql))
                    client.query(sql)
            /*}
        );*/
    }
}