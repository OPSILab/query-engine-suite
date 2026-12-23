const service = require("../services/service.js")
const logger = require('percocologger')
const config = require('../../config')
const fs = require("fs")
const simpleSearch = require("../services/simpleSearch")
const cacheRefresh = require("../services/cacheRefresh")
const aiSearch = require("../services/aiSearch")
const { connectors, collectionSettings, defaultCollections, storedCollections, parseCollections } = require("../services/collections")
const manageCollectionsView = fs.readFileSync("api/view/manage-collections.html", "utf-8")

// ?limit=&skip= of the keys / values / entries suggestions: a page ({ items, hasMore }), else undefined (legacy list)
function suggestionsPage(query) {
    if (query.limit === undefined)
        return undefined
    const limit = Number(query.limit)
    const skip = query.skip === undefined ? 0 : Number(query.skip)
    if (!Number.isInteger(limit) || limit < 1 || limit > service.SUGGESTIONS_MAX() || !Number.isInteger(skip) || skip < 0)
        throw Object.assign(new Error(`limit must be 1-${service.SUGGESTIONS_MAX()}, skip >= 0`), { status: 400 })
    return { limit, skip }
}
const isTrue = value => value === "true" || value === true
const { unwrapPage, unwrapCapped, pathSegments } = require("../services/unwrap")
const { fieldsOption, fieldsAnswer } = require("../services/extract")
const { checkFilter, httpStatus } = require('../services/queryGuards')
const { sortOption, searchOptions, aggregationOption, aggregationTypes } = require('../services/aggregate')
const dateFilter = require('../services/dateFilter')
const requestCancel = require('../services/requestCancel')

// format of the suggestions: the Advanced search file type (JSON / CSV / GeoJSON, any case), or object (no file
// type); none: every suggestion
function suggestionsFormat(query) {
    if (query.format === undefined || query.format === "")
        return undefined
    const format = String(query.format).toLowerCase()
    if (!service.SUGGESTION_FORMATS[format])
        throw Object.assign(new Error(`format must be one of ${Object.keys(service.SUGGESTION_FORMATS).join(", ")}`), { status: 400 })
    return format
}

// unwrap pages only: { <collection>: n } the rows already given of the first document (the `nextRows` of the
// previous page, see services/unwrap.unwrapPage)
function skipRowsOf(raw, error) {
    if (raw === undefined || raw === null)
        return {}
    if (typeof raw !== "object" || Array.isArray(raw))
        throw error()
    const skipRows = {}
    for (const [c, n] of Object.entries(raw)) {
        if (!connectors().includes(c) || !Number.isInteger(Number(n)) || Number(n) < 0)
            throw error()
        skipRows[c] = Number(n)
    }
    return { skipRows }
}

// Advanced search page: body.page = { limit, skip, skipRows } - in the body, the query string carries the searched fields.
// skip: a number (every collection) or { <collection>: n } (the `next` of the previous page).
// Without it: the first queryOptions.advancedSearchMaxResults results of each collection (see service.mongoQuery).
function advancedSearchPage(body) {
    if (body?.page === undefined || body.page === null)
        return undefined
    const limit = Number(body.page.limit)
    const error = () => new Error(`page: limit must be 1-${service.ADVANCED_SEARCH_MAX()}, skip >= 0 (a number or { ${connectors().join(", ")} })`)
    if (!Number.isInteger(limit) || limit < 1 || limit > service.ADVANCED_SEARCH_MAX())
        throw error()
    const validSkip = n => Number.isInteger(n) && n >= 0
    const raw = body.page.skip
    if (raw !== null && typeof raw === "object") {
        const skip = {}
        for (const [c, n] of Object.entries(raw)) {
            if (!connectors().includes(c) || !validSkip(Number(n)))
                throw error()
            skip[c] = Number(n)
        }
        return { limit, skip, ...skipRowsOf(body.page.skipRows, error) }
    }
    const skip = raw === undefined ? 0 : Number(raw)
    if (!validSkip(skip))
        throw error()
    return { limit, skip, ...skipRowsOf(body.page.skipRows, error) }
}

const queryMongo = async (req, res) => {
    logger.info(req.body, req.query)
    if (req.headers.israwquery) {
        const warnings = []
        let collections
        try {
            collections = parseCollections(req.query.collections)
        }
        catch (error) {
            return res.status(400).send(error.message)
        }
        let results
        try {
            results = await service.rawQuery(req.query, req.body.prefix, req.body.bucketName, req.headers.visibility, warnings, collections)
        }
        catch (error) {
            if (requestCancel.isCancelError(error))
                return logger.info("Raw query cancelled by the client")
            logger.error(error)
            return res.status(httpStatus(error)).send(error.message || String(error))
        }
        if (requestCancel.cancelled())
            return logger.info("Raw query cancelled by the client")
        // what was not searched / is incomplete: [{ kind, code, source?, message }], URI-encoded JSON
        if (warnings.length)
            res.set("X-Query-Warnings", encodeURIComponent(JSON.stringify(warnings)))
        res.send(results)
        return logger.info("Raw query finished")
    }
    // Advanced search
    const warnings = []
    let page, collections, resultFields, sort, aggregation, filterOptions
    try {
        resultFields = fieldsOption(req.query) // select / extract / narrow: a bad path, or more than one, 400 before the search
        if (isTrue(req.query.unwrap))
            pathSegments(req.query.unwrapPath) // a bad path: 400 before the search
        page = advancedSearchPage(req.body)
        collections = parseCollections(req.body.collections) // in the body too: the query string has the fields
        // body.sort (the documents) and body.aggregate (count / distinct / stats / pipeline instead of the documents),
        // see services/aggregate.js
        sort = sortOption(req.body.sort)
        aggregation = aggregationOption(req.body)
        // body.match ("any": at least one filter) and body.sameElement (filters on the same element of an array)
        filterOptions = searchOptions(req.body)
        if (aggregation && (page || isTrue(req.query.unwrap) || resultFields || sort))
            throw Object.assign(new Error("aggregate: not with page, unwrap, select / extract / narrow or sort (they are for the list of documents)"), { status: 400 })
    }
    catch (error) {
        return res.status(error.status || 400).send(error.message)
    }
    // ?unwrap=true (&unwrapOnlyArrayOfObjects=true, &unwrapPath=data.items): the arrays of the results unwrapped
    // (services/unwrap.js; unwrapPath: another level than the top of the documents). Options,
    // not fields: taken out of the query string (the fields of the body stay as they are). ?select= / ?extract= /
    // ?narrow=b.c: the fields of the results (services/extract.js, after unwrap), options too
    const { unwrap, unwrapOnlyArrayOfObjects, unwrapPath, select: _select, extract: _extract, narrow: _narrow, ...queryFields } = req.query
    // "JSON" file type: the fields at the top level or in the rows of JSON arrays (one query: it used to be two
    // queries whose results were concatenated, so a document matching both came twice)
    const query = req.query.format == "JSON"
        ? { ...JSON.parse(JSON.stringify(req.body.mongoQuery || queryFields)), format: "json+object" }
        : { ...req.body.mongoQuery, ...queryFields }
    // a filter without a key (an empty line of the form: { "": "" }) is no filter: as it was, it found nothing
    delete query[""]
    let result
    try {
        // the searched fields: read operators only (no $where, $expr, ...), see queryGuards
        const { format, ...fields } = query
        checkFilter(fields, 0, "query")
        if (aggregation)
            result = await service.aggregateQuery(query, req.body.prefix, req.body.bucketName, req.headers.visibility, aggregation, warnings, collections, filterOptions)
        else if (isTrue(unwrap)) {
            // the limits apply to the unwrapped results: the documents of each collection (with _collection) unwrapped,
            // then cut at the limit of the page (or at advancedSearchMaxResults), see services/unwrap
            // a date filter on a field inside the unwrapped arrays: only the elements in the range (services/dateFilter)
            const lowerFormat = format?.toLowerCase()
            const { dates } = dateFilter.splitDateFilters(fields, lowerFormat)
            const options = {
                onlyArrayOfObjects: isTrue(unwrapOnlyArrayOfObjects), path: unwrapPath,
                // with match "any" a row is not required to be in the range (the document may be found by another filter)
                ...(dates.length && filterOptions.match != "any" ? { keep: row => dateFilter.rowMatches(row, dates, lowerFormat) } : {})
            }
            const searched = (collections || defaultCollections()).filter(c => storedCollections().includes(c))
            const documents = await service.mongoQuery(query, req.body.prefix, req.body.bucketName, req.headers.visibility, page && { limit: page.limit, skip: page.skip }, warnings, searched, sort, filterOptions)
            result = page ? unwrapPage(documents, page, searched, options) : unwrapCapped(documents, service.ADVANCED_SEARCH_MAX(), searched, options, warnings)
            if (!collections) // older clients: the results as they were, without _collection
                for (const row of page ? result.results : result)
                    delete row._collection
        }
        else
            result = await service.mongoQuery(query, req.body.prefix, req.body.bucketName, req.headers.visibility, page, warnings, collections, sort, filterOptions)
        if (!aggregation)
            result = fieldsAnswer(result, resultFields)
    }
    catch (error) {
        // the client went away (Cancel): its queries were killed, nobody to answer
        if (requestCancel.isCancelError(error))
            return logger.info("Query mongo cancelled by the client")
        logger.error(error)
        return res.status(httpStatus(error)).send(error.message || String(error))
    }
    if (warnings.length)
        res.set("X-Query-Warnings", encodeURIComponent(JSON.stringify(warnings)))
    res.send(result)
    logger.info("Query mongo finished")
}

const querySQL = async (req, res) => {
    logger.info("Query sql")
    if (!req.body.query)
        return await res.status(400).send("Missing query")
    logger.info("Query : ", req.body.query)
    await service.querySQL(res, req.body.query, req.body.prefix, req.body.bucketName, req.headers.visibility)
}

function cacheEndpoint(run) {
    return async (req, res) => {
        try {
            res.send(await run(req.query || {}))
        }
        catch (error) {
            logger.error(error)
            res.status(error.status || 500).send({ error: error.message || String(error) })
        }
    }
}

module.exports = {

    queryMongo,

    // What the configuration leaves out of the simple search (shown by the frontend as a warning)
    // The collections the frontend can offer: { collections: [{ id, advancedSearch, simpleSearch, default }] }
    // advancedSearch: stored in MongoDB (collections.<id>.toMongo); simpleSearch: searched by the Simple search
    // (simpleSearchOptions); default: in queryOptions.defaultCollections (selected for a user who has not chosen
    // yet). The labels shown to the user are in the frontend config.
    getCollections: async (req, res) => {
        const byDefault = defaultCollections()
        res.send({
            collections: connectors().map(id => ({
                id,
                default: byDefault.includes(id),
                advancedSearch: collectionSettings(id).toMongo,
                // the Simple search reads api, minio, sql, redis unless off, orion and cassandra only when on
                simpleSearch: simpleSearch.searchable(id),
                // in PostgreSQL (collections.<id>.toPostgres): found by the SQL queries
                sql: collectionSettings(id).toPostgres
            })),
            // highest page sizes accepted: the frontend never asks for more (its config.json may say more)
            limits: { advancedSearch: service.ADVANCED_SEARCH_MAX(), suggestions: service.SUGGESTIONS_MAX() },
            // Advanced search body.aggregate types offered (services/aggregate.js: pipeline only if allowed)
            aggregations: aggregationTypes()
        })
    },

    // AI search: { enabled, server: { provider, model } | null, personalKeys, providers }
    aiInfo: async (req, res) => {
        res.send(aiSearch.info())
    },

    // POST /ai/search { messages, collections?, llm?: { provider, model, apiKey }, lang } -> { reply, query, warnings, dropped }.
    // The body is never logged: it may hold the key of the user.
    aiSearch: async (req, res) => {
        try {
            res.send(await aiSearch.ask(req.body, { prefix: req.body?.prefix, bucketName: req.body?.bucketName, visibility: req.headers.visibility }))
        }
        catch (error) {
            // the message of the LLM client has the key hidden
            logger.error("AI search: " + (error.message || String(error)))
            res.status(error.status || 502).send(error.message || String(error))
        }
    },

    simpleSearchLimits: async (req, res) => {
        res.send({ warnings: service.simpleSearchLimits() })
    },

    querySQL,

    // GraphQL datapoints cache (services/queryCache.js). queriesMapFilter / cacheFilter: strings that must all be in
    // the stringified query (case insensitive), as before.
    resetCache: cacheEndpoint(q => service.resetCache(q.queriesMapFilter, q.cacheFilter)),
    backupCache: cacheEndpoint(q => service.backupCache(q.queriesMapFilter, q.cacheFilter)),
    restoreCache: cacheEndpoint(q => service.restoreCache(q.queriesMapFilter, q.cacheFilter, q.timestamp, q.version, q.id)),
    resetBackup: cacheEndpoint(q => service.resetBackup(q.queriesMapFilter, q.cacheFilter, q.timestamp)),
    listCache: cacheEndpoint(q => service.listCache(q.queriesMapFilter, q.cacheFilter)),

    // POST /cache/refresh { surveys: [...] } (also ?survey=...): the cached queries of those surveys made previous and run
    // again in background (services/cacheRefresh.js); 202 { surveys, queries }. GET /cache/refresh: the run going on and
    // the last one.
    refreshCache: async (req, res) => {
        const raw = req.body?.surveys ?? req.query?.survey
        try {
            res.status(202).send(await cacheRefresh.refreshSurveys(raw))
        }
        catch (error) {
            if (!error.status)
                logger.error(error)
            res.status(error.status || 500).send(error.message || String(error))
        }
    },
    refreshCacheStatus: async (req, res) => {
        res.send(cacheRefresh.status())
    },

    assets: async (req, res) => {
        try {
            res.send(fs.readFileSync("examples/Eurostat/" + req.params.name, "utf-8"))
        }
        catch (error) {
            res.status(500).send(error || error.message)
        }
    },

    query: async (req, res) => {
        logger.info("Query: \n", req.query, "\n", "Body : \n", req.body)
        if (req.body.mongoQuery)
            return await queryMongo(req, res)
        await querySQL(req, res)
    },

    getValues: async (req, res) => {
        logger.info("values")
        try {
            res.send(await service.getValues(req.body.prefix, req.body.bucketName, req.headers.visibility, req.query.value, suggestionsPage(req.query), parseCollections(req.query.collections), suggestionsFormat(req.query)))
        }
        catch (error) {
            logger.error(error)
            res.status(error.status || 500).send(error.toString() == "[object Object]" ? error : error.toString())
        }
    },

    getEntries: async (req, res) => {
        logger.info("entries")
        let email = req.body.prefix.split("/")[0]
        if (config.updateOwner == "later" && !process.queryEngine.updatedOwners[email] && config.minioConfig.ownerInfoEndpoint) {
            try {
                await service.updateOwner(req.headers.authorization, email)
            }
            catch (error) {
                logger.error(error)
            }
        }
        try {
            res.send(await service.getEntries(req.body.prefix, req.body.bucketName, req.headers.visibility, req.query.key, req.query.value,
                suggestionsPage(req.query), { exactKey: isTrue(req.query.exactKey), exactValue: isTrue(req.query.exactValue), collections: parseCollections(req.query.collections), format: suggestionsFormat(req.query) }))
        }
        catch (error) {
            logger.error(error)
            res.status(error.status || 500).send(error.toString() == "[object Object]" ? error : error.toString())
        }
    },

    // { keys: [...] }: keys whose values are not suggested (the frontend warns the user)
    getKeysWithValuesNotIndexed: async (req, res) => {
        try {
            res.send(await service.getKeysWithValuesNotIndexed(req.body.prefix, req.body.bucketName, req.headers.visibility, parseCollections(req.query.collections)))
        }
        catch (error) {
            logger.error(error)
            res.status(error.status || 500).send(error.toString() == "[object Object]" ? error : error.toString())
        }
    },

    getKeys: async (req, res) => {
        logger.info("keys")
        try {
            res.send(await service.getKeys(req.body.prefix, req.body.bucketName, req.headers.visibility, req.query.key, suggestionsPage(req.query), parseCollections(req.query.collections), suggestionsFormat(req.query)))
        }
        catch (error) {
            logger.error(error)
            res.status(error.status || 500).send(error.toString() == "[object Object]" ? error : error.toString())
        }
    },

    minioListObjects: async (req, res) => {
        try {
            res.send(await service.minioListObjects(req.params.bucketName || req.query.bucketName))
        }
        catch (error) {
            logger.error(error)
            res.status(500).send(error.toString() == "[object Object]" ? error : error.toString())
        }
    },

    manageCollections: async (req, res) => {
        res.send(await service.manageCollections(manageCollectionsView));
    },
    deleteCollection: async (req, res) => {
        const { collectionName } = req.body;

        const protectedNames = ['system.indexes', 'users', 'roles', 'datapoints', 'dimensions', 'entities', 'entries', 'keys', 'sources', 'values', 'minio', ...connectors().map(c => collectionSettings(c).mongo)]
        if (!collectionName || protectedNames.includes(collectionName)) {
            return res.status(400).json({ message: 'Collection non valida' });
        }

        try {
            await service.deleteCollection(collectionName)
            return res.json({ message: `Collection '${collectionName}' cancellata con successo.` });
        } catch (err) {
            if (err.codeName === 'NamespaceNotFound') {
                return res.json({ message: `Collection '${collectionName}' non esiste.` });
            }
            logger.error(err);
            return res.status(500).json({ message: 'Errore durante la cancellazione' });
        }
    }
}