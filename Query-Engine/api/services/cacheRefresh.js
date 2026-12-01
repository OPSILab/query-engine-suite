// Refresh of the GraphQL datapoints cache when the datapoints of surveys change (POST /api/cache/refresh, called by the
// Source-Connector at the end of the mapping of a dataset, with the management password).
//
// The active versions of the queries of those surveys become previous (queryCache.deactivateSurveys: kept as history,
// as by resetCache), then each query is run again here, one at a time, in background, through the datapoints resolver
// itself - as a GraphQL request would: it finds no cache, reads the datapoints and writes a new version (writeCache),
// so the next request already finds it. The query is the cache key (the stringified { args } of the resolver).
// A query that fails is left without an active version: the next request writes it, as without a cache.
// The queries without a survey argument (by source, by dimensions) are not touched: reset them by hand if needed.

const logger = require("percocologger")
const { deactivateSurveys } = require("./queryCache")

const pending = []          // queries to run again, in order, without duplicates
let running = false
let last = null             // the last run: { surveys, queries, done, failed, startedAt, finishedAt }
let current = null

// The datapoints resolver (required here: it requires the models and the translation service)
const runDatapoints = args => require("../graphql/resolvers").Query.datapoints(undefined, args, {})

async function worker() {
    running = true
    while (pending.length) {
        const query = pending.shift()
        try {
            const { args } = JSON.parse(query)
            await runDatapoints(args || {})
            current.done++
        }
        catch (error) {
            current.failed++
            logger.error(`Cache refresh of ${query} failed`, error)
        }
    }
    current.finishedAt = new Date()
    last = current
    current = null
    running = false
    logger.info(`Cache refresh finished: ${last.done} queries cached again, ${last.failed} failed`)
}

// surveys: a list (or one); returns { surveys, queries } and runs them again in background
async function refreshSurveys(surveys) {
    const list = (Array.isArray(surveys) ? surveys : [surveys]).filter(s => typeof s === "string" && s.trim()).map(s => s.trim())
    if (!list.length)
        throw Object.assign(new Error("surveys: one or more survey names"), { status: 400 })
    const queries = await deactivateSurveys(list)
    logger.info(`Cache refresh of surveys ${list.join(", ")}: ${queries.length} queries`)
    for (const query of queries)
        if (!pending.includes(query))
            pending.push(query)
    if (!current)
        current = { surveys: [], queries: 0, done: 0, failed: 0, startedAt: new Date() }
    current.surveys = [...new Set([...current.surveys, ...list.map(s => s.toUpperCase())])]
    current.queries += queries.length
    if (!running)
        worker().catch(error => logger.error("Cache refresh stopped", error))
    return { surveys: list, queries: queries.length }
}

function status() {
    return { running, pending: pending.length, current, last }
}

// tests: resolves when the queries in background have been run
async function idle() {
    while (running)
        await new Promise(resolve => setTimeout(resolve, 10))
}

module.exports = { refreshSurveys, status, idle }
