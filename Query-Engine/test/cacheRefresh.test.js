// Refresh of the datapoints cache of the surveys whose datapoints changed (services/cacheRefresh.js, POST /api/cache/refresh),
// through the real router, the GraphQL resolvers and a real MongoDB (see helpers/db.js).
const { stub, load, config, resetConfig } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))
stub("api/services/translationService.js", { translateDataPointsBatch: async dps => dps })

let server, apollo, baseUrl, Orion, rows, cacheRefresh, queryCache

before(async () => {
    await db.setup(__filename)
    Orion = load("api/services/collections.js").collectionModel("orion")
    rows = () => load("api/models/QueriesMap.js").collection
    cacheRefresh = load("api/services/cacheRefresh.js")
    queryCache = load("api/services/queryCache.js")
    const { ApolloServer } = require("@apollo/server")
    apollo = new ApolloServer({ typeDefs: load("api/graphql/typeDefs.js"), resolvers: load("api/graphql/resolvers.js") })
    await apollo.start()
    const app = express()
    app.use(express.json())
    app.use("/api", load("api/routes/router.js"))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    baseUrl = `http://127.0.0.1:${server.address().port}/api`
})
after(async () => {
    server?.close()
    await apollo?.stop()
    await db.teardown()
})

const dp = (survey, region, value) => ({ source: "EUROSTAT", survey, region, dimensions: [region, "2021"], value })
const gql = async query => {
    const response = await apollo.executeOperation({ query }, { contextValue: { req: { headers: {}, body: {} } } })
    return JSON.parse(JSON.stringify(response.body.singleResult)).data.datapoints.map(d => d.value)
}
const NAMA = '{ datapoints(survey: "nama_10r3gdp", sortBy: ["region"]) { value } }'
const DEMO = '{ datapoints(survey: "DEMO_R_GIND3") { value } }'
const ALL = '{ datapoints(source: "EUROSTAT", sortBy: ["region"]) { value } }'
const versions = async survey => (await rows().find(survey === null ? { survey: { $exists: false } } : { survey }).sort({ version: 1 }).toArray())
    .map(r => [r.version, r.state, r.count])
const refresh = (body, secret = "s3cret") => fetch(`${baseUrl}/cache/refresh`, {
    method: "POST", headers: { "Content-Type": "application/json", ...(secret ? { "X-Management-Secret": secret } : {}) }, body: JSON.stringify(body)
})

beforeEach(async () => {
    await cacheRefresh.idle()
    await queryCache.idle()
    resetConfig()
    config.managementSecret = "s3cret"
    config.authConfig.disableAuth = true
    await Orion.collection.deleteMany({})
    await rows().deleteMany({})
    await Orion.collection.insertMany([dp("NAMA_10R3GDP", "LOVECH", 1), dp("NAMA_10R3GDP", "TRENTO", 2), dp("DEMO_R_GIND3", "LOVECH", 9)])
    // cached by the requests, as usual
    assert.deepEqual(await gql(NAMA), [1, 2])
    assert.deepEqual(await gql(DEMO), [9])
    assert.deepEqual(await gql(ALL), [1, 9, 2])
})

describe("cache refresh", () => {
    test("the queries of the survey made again (the old version kept as previous), the others untouched", async () => {
        // the survey mapped again: new values
        await Orion.collection.deleteMany({ survey: "NAMA_10R3GDP" })
        await Orion.collection.insertMany([dp("NAMA_10R3GDP", "LOVECH", 10), dp("NAMA_10R3GDP", "TRENTO", 20), dp("NAMA_10R3GDP", "VARNA", 30)])
        assert.deepEqual(await gql(NAMA), [1, 2]) // still the cache
        const response = await refresh({ surveys: ["nama_10r3gdp"] })
        assert.equal(response.status, 202)
        assert.deepEqual(await response.json(), { surveys: ["nama_10r3gdp"], queries: 1 })
        await cacheRefresh.idle()
        assert.deepEqual(await versions("NAMA_10R3GDP"), [[1, "previous", 2], [2, "active", 3]])
        assert.deepEqual(await gql(NAMA), [10, 20, 30]) // from the new version
        assert.deepEqual(await versions("NAMA_10R3GDP"), [[1, "previous", 2], [2, "active", 3]])
        assert.deepEqual(await versions("DEMO_R_GIND3"), [[1, "active", 1]])
        assert.deepEqual(await versions(null), [[1, "active", 3]]) // without a survey argument: not touched
        // the state: as the other cache endpoints (authentication disabled here: with authConfig.adminToken)
        assert.equal((await fetch(`${baseUrl}/cache/refresh`)).status, 403)
        config.authConfig.adminToken = "adm"
        const { running, last } = await (await fetch(`${baseUrl}/cache/refresh`, { headers: { "X-Admin-Token": "adm" } })).json()
        assert.deepEqual([running, last.surveys, last.queries, last.done, last.failed], [false, ["NAMA_10R3GDP"], 1, 1, 0])
    })

    test("?survey= too; a survey without cached queries: nothing to do", async () => {
        const response = await fetch(`${baseUrl}/cache/refresh?survey=UNKNOWN`, { method: "POST", headers: { "X-Management-Secret": "s3cret" } })
        assert.deepEqual([response.status, await response.json()], [202, { surveys: ["UNKNOWN"], queries: 0 }])
        await cacheRefresh.idle()
        assert.deepEqual(await versions("NAMA_10R3GDP"), [[1, "active", 2]])
    })

    test("refused: without the management password or with a wrong one (403), not configured (403), no survey (400)", async () => {
        assert.equal((await refresh({ surveys: ["NAMA_10R3GDP"] }, null)).status, 403)
        assert.equal((await refresh({ surveys: ["NAMA_10R3GDP"] }, "wrong")).status, 403)
        assert.equal((await refresh({ surveys: [] })).status, 400)
        assert.equal((await refresh({ surveys: [" ", 3] })).status, 400)
        config.managementSecret = ""
        assert.equal((await refresh({ surveys: ["NAMA_10R3GDP"] }, "")).status, 403)
        assert.deepEqual(await versions("NAMA_10R3GDP"), [[1, "active", 2]])
    })
})
