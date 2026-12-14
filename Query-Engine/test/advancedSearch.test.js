// Advanced search (POST /api/query with mongoQuery) through the real router, bodyCheck and auth, on a real
// MongoDB (see helpers/db.js: npm run test:db). MinIO and PostgreSQL connectors are stubbed (not used here).
const { stub, load, config, resetConfig } = require("./helpers/env")
const db = require("./helpers/db")
const { publicKey, makeToken } = require("./helpers/jwt")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/postgresConnector.js", () => ({ query: () => { } }))

const PREFIX = "anna@demetrix.it/data model mapper"
// in their collections: minio (files, with a MinIO record), orion (datapoints), api (apiConnector records)
const DOCS = [
    { name: PREFIX + "/mine.json", record: { bucketName: "pilot" }, city: "Rome", json: [{ city: "Rome" }] },
    { name: "bob@demetrix.it/data model mapper/b.json", record: { bucketName: "pilot" }, city: "Rome" },
    { name: "public-a.json", record: { bucketName: "public-data" }, json: [{ city: "Rome", n: 1 }, { city: "Oslo" }] },
    { name: "public-b.json", record: { bucketName: "public-data" }, city: "Rome", json: [{ city: "Rome" }] },
    { name: "public.csv", record: { bucketName: "public-data" }, csv: [{ city: "Rome" }] },
    { name: "map.geojson", record: { bucketName: "public-data" }, features: [{ properties: { city: "Rome" }, geometry: { type: "Polygon", coordinates: [[[12.5, 41.9], [12.6, 41.9]]] } }] },
    { name: "Datapoint", source: "EUROSTAT", fromUrl: "https://eurostat/nama.xml", survey: "NAMA", dimensions: ["Lovech", "Euro per inhabitant", "2020"], value: 1, kind: "item", n: 100 },
    { name: "Text code", source: "https://api.example.org/codes", code: "007" },
    // a CSV file: every value is text ("2024", "false"); a JSON file with the same values as number / boolean
    { name: "stations.csv", record: { bucketName: "public-data" }, csv: [{ station: "S06", installed: "2024", active: "false", count: "0" }, { station: "S01", installed: "2023", active: "true", count: "3" }] },
    { name: "stations.json", record: { bucketName: "public-data" }, json: [{ station: "S06", installed: 2024, active: false, count: 0 }] },
    { name: "Flags", source: "https://api.example.org/flags", enabled: true, disabled: false, empty: null },
    // an API answering a GeoJSON: its source at the top level, the villages in the features
    {
        name: "Villages", source: "https://api.example.org/villages", type: "FeatureCollection", features: [
            { type: "Feature", properties: { village: "Etara", population: 120 }, geometry: { type: "Point", coordinates: [25.3, 42.8] } },
            { type: "Feature", properties: { village: "Bozhentsi", population: 30 }, geometry: { type: "Point", coordinates: [25.4, 42.87] } }
        ]
    },
    ...Array.from({ length: 7 }, (_, i) => ({ name: "Item " + i, source: "https://api.example.org/items", kind: "item", n: i }))
]
const collectionOf = d => d.record ? "minio" : d.survey ? "orion" : "api"

let server, baseUrl

before(async () => {
    await db.setup(__filename)
    const collections = load("api/services/collections.js")
    for (const c of ["api", "orion", "minio"])
        await collections.collectionModel(c).collection.insertMany(DOCS.filter(d => collectionOf(d) == c).map(d => ({ ...d })))
    const app = express()
    app.use(express.json())
    app.use("/api", load("api/routes/router.js"))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    baseUrl = `http://127.0.0.1:${server.address().port}/api`
})
after(async () => {
    server?.close()
    await db.teardown()
})
beforeEach(() => {
    resetConfig()
    console.debug = () => { }
    Object.assign(config.authConfig, { disableAuth: true, clientId: "query-engine", publicKey, userInfoEndpoint: "", introspect: false })
})

// as the frontend sends it: the fields in the body and in the query string (with the file type as format)
async function search(mongoQuery, { format, page, collections, visibility = "public", token, query = {} } = {}) {
    const params = new URLSearchParams({ ...(format ? { format } : {}), ...Object.fromEntries(Object.entries(mongoQuery).map(([k, v]) => [k, typeof v == "string" ? v : JSON.stringify(v)])), ...query })
    const res = await fetch(`${baseUrl}/query?${params}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", visibility, ...(token ? { Authorization: "Bearer " + token } : {}) },
        body: JSON.stringify({ mongoQuery, ...(page ? { page } : {}), ...(collections ? { collections } : {}) })
    })
    const header = res.headers.get("x-query-warnings")
    return { status: res.status, body: res.status == 200 ? await res.json() : await res.text(), warnings: header ? JSON.parse(decodeURIComponent(header)) : [] }
}
const names = list => list.map(d => d.name).sort()
const ALL = { collections: ["api", "orion", "minio"] }

describe("file types", () => {
    test("no type / Object: top-level fields", async () => {
        assert.deepEqual(names((await search({ city: "Rome" })).body), ["bob@demetrix.it/data model mapper/b.json", "anna@demetrix.it/data model mapper/mine.json", "public-b.json"].sort())
    })

    test("JSON: top-level fields or JSON rows, each document once", async () => {
        const { body } = await search({ city: "Rome" }, { format: "JSON" })
        assert.deepEqual(names(body), [PREFIX + "/mine.json", "bob@demetrix.it/data model mapper/b.json", "public-a.json", "public-b.json"].sort())
    })

    test("CSV rows, GeoJSON properties and coordinates", async () => {
        assert.deepEqual(names((await search({ city: "Rome" }, { format: "CSV" })).body), ["public.csv"])
        assert.deepEqual(names((await search({ city: "Rome" }, { format: "GeoJSON" })).body), ["map.geojson"])
        assert.deepEqual(names((await search({ coordinates: "12.6" }, { format: "GeoJSON" })).body), ["map.geojson"])
        assert.deepEqual(names((await search({ coordinates: "99" }, { format: "GeoJSON" })).body), [])
    })

    test("GeoJSON: top-level fields too (the source of an API record), alone or with feature properties", async () => {
        const villages = "https://api.example.org/villages"
        const geojson = (query, collections = ["api", "minio"]) => search(query, { format: "GeoJSON", collections }).then(r => names(r.body))
        assert.deepEqual(await geojson({ source: villages }), ["Villages"])                              // top level only
        assert.deepEqual(await geojson({ source: villages, village: "Etara" }), ["Villages"])            // top level + a feature
        assert.deepEqual(await geojson({ source: villages, village: "Rome" }), [])
        assert.deepEqual(await geojson({ source: villages, coordinates: "42.87" }), ["Villages"])
        assert.deepEqual(await geojson({ source: villages, coordinates: "99" }), [])
        // the properties of the same feature: Etara has 120 inhabitants, not 30
        assert.deepEqual(await geojson({ village: "Etara", population: "120" }), ["Villages"])
        assert.deepEqual(await geojson({ village: "Etara", population: "30" }), [])
        assert.deepEqual(await geojson({ source: villages, village: "Etara", population: "30" }), [])
        // only GeoJSON documents: an API record with the same top-level field and no features is not one
        assert.deepEqual(await geojson({ source: "https://api.example.org/codes" }), [])
        // JSON: the top-level fields, as for any document
        assert.deepEqual(names((await search({ source: villages }, { format: "JSON", collections: ["api"] })).body), ["Villages"])
    })

    test("GeoJSON with more than 6 fields: each one at the top level or in any feature", async () => {
        const query = { source: "https://api.example.org/villages", name: "Villages", type: "FeatureCollection", village: "Etara", population: "30", a: { $exists: false }, b: { $exists: false } }
        assert.deepEqual(names((await search(query, { format: "GeoJSON", collections: ["api"] })).body), ["Villages"]) // 30: another feature
    })

    test("a key without a value ({ $exists: true }, as the frontend's Exists filter sends it): the documents with that field", async () => {
        const exists = { $exists: true }
        assert.deepEqual(names((await search({ survey: exists }, ALL)).body), ["Datapoint"])
        assert.deepEqual(names((await search({ survey: { $exists: false } }, { collections: ["orion"] })).body), [])
        // JSON: top-level fields or JSON rows; CSV rows; GeoJSON feature properties
        assert.deepEqual(names((await search({ n: exists }, { format: "JSON" })).body), [...Array.from({ length: 7 }, (_, i) => "Item " + i), "public-a.json"].sort())
        assert.deepEqual(names((await search({ city: exists }, { format: "CSV" })).body), ["public.csv"])
        assert.deepEqual(names((await search({ population: exists }, { format: "GeoJSON", collections: ["api"] })).body), ["Villages"])
    })

    test("an array field matches any of its elements (dimensions = Lovech)", async () => {
        assert.deepEqual(names((await search({ dimensions: "Lovech" }, ALL)).body), ["Datapoint"])
    })

    test("a number typed in the form matches numbers and text (datapoints' value is a number)", async () => {
        assert.deepEqual(names((await search({ value: "1" }, ALL)).body), ["Datapoint"])
        assert.deepEqual(names((await search({ value: "1.0" }, ALL)).body), ["Datapoint"])
        assert.deepEqual(names((await search({ n: "1" }, { format: "JSON" })).body), ["Item 1", "public-a.json"]) // JSON rows and top-level fields
        assert.deepEqual(names((await search({ code: "007" })).body), ["Text code"])
        assert.deepEqual(names((await search({ value: "1x" })).body), [])
    })

    test("numbers, true, false, null typed in the form match the value and the same text (CSV values are text)", async () => {
        assert.deepEqual(names((await search({ installed: "2024" }, { format: "CSV" })).body), ["stations.csv"])
        assert.deepEqual(names((await search({ active: "false" }, { format: "CSV" })).body), ["stations.csv"])
        assert.deepEqual(names((await search({ count: "0" }, { format: "CSV" })).body), ["stations.csv"])
        assert.deepEqual(names((await search({ installed: "2024", active: "false" }, { format: "JSON" })).body), ["stations.json"])
        assert.deepEqual(names((await search({ enabled: "true" })).body), ["Flags"])
        assert.deepEqual(names((await search({ disabled: "false" })).body), ["Flags"])
        assert.deepEqual(names((await search({ source: "https://api.example.org/flags", empty: "null" })).body), ["Flags"])
        // the same values with the operators of the form (One of / Not equal) keep their types
        assert.deepEqual(names((await search({ installed: '{"$in":["2024"]}' }, { format: "CSV" })).body), ["stations.csv"])
        assert.deepEqual(names((await search({ installed: '{"$in":[2024]}' }, { format: "CSV" })).body), [])
    })

    test("MinIO results carry fileName / path / fileType", async () => {
        const [doc] = (await search({ city: "Rome" }, { format: "CSV" })).body
        assert.deepEqual([doc.fileName, doc.path, doc.fileType], [undefined, "public.csv", "csv"])
    })
})

describe("unwrap", () => {
    test("?unwrap=true: the rows of the JSON arrays one by one, with the document's fields as ../<field>", async () => {
        const { body } = await search({ city: "Rome" }, { format: "JSON", collections: ["minio"], query: { unwrap: "true" } })
        const rows = body.filter(item => item["../name"] == "public-a.json")
        const pick = row => ({ city: row.city, n: row.n, unWrappedFrom: row.unWrappedFrom, record: row["../record"], path: row["../path"], _collection: row._collection })
        assert.deepEqual(rows.map(pick), [
            { city: "Rome", n: 1, unWrappedFrom: "json", record: { bucketName: "public-data" }, path: "public-a.json", _collection: "minio" },
            { city: "Oslo", n: undefined, unWrappedFrom: "json", record: { bucketName: "public-data" }, path: "public-a.json", _collection: "minio" }
        ])
        assert.ok(rows.every(row => !("json" in row) && !("../json" in row))) // the array itself is not repeated
        // a document without arrays: as it is
        assert.ok(body.some(item => item.name == "bob@demetrix.it/data model mapper/b.json" && !item.unWrappedFrom))
    })

    test("arrays of values too, unless unwrapOnlyArrayOfObjects=true", async () => {
        const unwrapped = (await search({ dimensions: "Lovech" }, { ...ALL, query: { unwrap: "true" } })).body
        assert.deepEqual(unwrapped.map(item => [item.value, item.unWrappedFrom, item["../name"]]),
            [["Lovech", "dimensions", "Datapoint"], ["Euro per inhabitant", "dimensions", "Datapoint"], ["2020", "dimensions", "Datapoint"]])
        const onlyObjects = (await search({ dimensions: "Lovech" }, { ...ALL, query: { unwrap: "true", unwrapOnlyArrayOfObjects: "true" } })).body
        assert.deepEqual(onlyObjects.map(item => [item.name, item.unWrappedFrom]), [["Datapoint", undefined]])
    })

    test("unwrapPath: another level; a bad path: 400", async () => {
        const unwrapped = (await search({ name: "map.geojson" }, { collections: ["minio"], query: { unwrap: "true", unwrapPath: "features" } })).body
        assert.deepEqual(unwrapped.map(item => [item.unWrappedFrom, item.properties?.city, item["../name"]]), [["features", "Rome", "map.geojson"]])
        assert.equal((await search({ name: "map.geojson" }, { collections: ["minio"], query: { unwrap: "true", unwrapPath: "features." } })).status, 400)
    })

    test("the options are not fields of the search; the limit of a page counts the unwrapped results", async () => {
        assert.equal((await search({ kind: "item" }, { collections: ["api"], query: { unwrap: "false" } })).body.length, 7)
        // public-a.json has two rows: one per page, the document cut between them
        const rowsOf = async page => (await search({ name: "public-a.json" }, { format: "JSON", collections: ["minio"], page, query: { unwrap: "true" } }))
        const first = (await rowsOf({ limit: 1, skip: 0 })).body
        assert.deepEqual([first.results.map(r => r.city), first.hasMore, first.next, first.nextRows], [["Rome"], true, { minio: 0 }, { minio: 1 }])
        const second = (await rowsOf({ limit: 1, skip: first.next, skipRows: first.nextRows })).body
        assert.deepEqual([second.results.map(r => r.city), second.hasMore], [["Oslo"], false])
        assert.equal((await rowsOf({ limit: 1, skip: 0, skipRows: { minio: -1 } })).status, 400)
    })

    test("without a page: at most advancedSearchMaxResults unwrapped results per collection, with the warning", async () => {
        config.queryOptions.advancedSearchMaxResults = 2
        const { body, warnings } = await search({ dimensions: "Lovech" }, { ...ALL, query: { unwrap: "true" } })
        assert.equal(body.length, 2) // 3 values of dimensions
        assert.deepEqual(warnings.map(w => [w.code, w.source]), [["RESULTS_TRUNCATED", "orion"]])
    })
})

describe("select / extract / narrow", () => {
    test("?narrow: only the selected field at its level, through the arrays; with unwrap, the path of the rows", async () => {
        const { body } = await search({ name: "Villages" }, { collections: ["api"], query: { narrow: "features.properties.village" } })
        assert.deepEqual(body.map(doc => [doc.name, doc.source, doc._collection]), [["Villages", "https://api.example.org/villages", "api"]])
        assert.deepEqual(body[0].features, [
            { type: "Feature", properties: { village: "Etara" }, geometry: { type: "Point", coordinates: [25.3, 42.8] } },
            { type: "Feature", properties: { village: "Bozhentsi" }, geometry: { type: "Point", coordinates: [25.4, 42.87] } }
        ])
        const rows = (await search({ name: "Villages" }, { collections: ["api"], query: { unwrap: "true", unwrapPath: "features", narrow: "properties.village,geometry.type" } })).body
        assert.deepEqual(rows.map(row => [row.properties, row.geometry, row.type, row.unWrappedFrom, row["../name"]]), [
            [{ village: "Etara" }, { type: "Point" }, "Feature", "features", "Villages"],
            [{ village: "Bozhentsi" }, { type: "Point" }, "Feature", "features", "Villages"]
        ])
    })

    test("?select: only the selected fields, with their structure", async () => {
        const { body } = await search({ name: "Villages" }, { collections: ["api"], query: { select: "features.properties.village" } })
        assert.deepEqual(body.map(({ _id, ...doc }) => [typeof _id, doc]),
            [["string", { features: [{ properties: { village: "Etara" } }, { properties: { village: "Bozhentsi" } }], _collection: "api" }]])
    })

    test("?extract: the value, the source in onTopLevel; with unwrap, one per row", async () => {
        const { body } = await search({ name: "Villages" }, { collections: ["api"], query: { extract: "features.properties.village" } })
        assert.deepEqual(body, [{ value: ["Etara", "Bozhentsi"], extractedFrom: "features.properties.village", onTopLevel: { source: "https://api.example.org/villages", name: "Villages" }, _collection: "api" }])
        const rows = (await search({ name: "Villages" }, { collections: ["api"], query: { unwrap: "true", unwrapPath: "features", extract: "properties" } })).body
        assert.deepEqual(rows.map(row => [row.village, row.population, row.onTopLevel.source, row.unWrappedFrom]), [
            ["Etara", 120, "https://api.example.org/villages", "features"],
            ["Bozhentsi", 30, "https://api.example.org/villages", "features"]
        ])
    })

    test("not fields of the search; a page keeps its limits; bad paths or two options: 400", async () => {
        const page = (await search({ kind: "item" }, { collections: ["api"], page: { limit: 3, skip: 0 }, query: { narrow: "n" } })).body
        assert.deepEqual([page.results.map(doc => Object.keys(doc).sort().join()), page.hasMore], [["_collection,n", "_collection,n", "_collection,n"], true])
        for (const query of [{ narrow: "n..x" }, { select: "n", extract: "n" }, { extract: "n,kind" }])
            assert.equal((await search({ kind: "item" }, { collections: ["api"], query })).status, 400)
    })
})

describe("collections", () => {
    test("without `collections` (older clients): API records and MinIO files only, as before - no datapoints, no _collection", async () => {
        const legacy = (await search({ kind: "item" })).body
        assert.deepEqual([legacy.length, legacy.some(r => r.name == "Datapoint"), legacy.some(r => "_collection" in r)], [7, false, false])
        assert.deepEqual(names((await search({ value: "1" })).body), [])
    })

    test("queryOptions.defaultCollections decides what the requests without `collections` search", async () => {
        config.queryOptions.defaultCollections = ["api", "orion"]
        assert.deepEqual(names((await search({ value: "1" })).body), ["Datapoint"])
        config.queryOptions.defaultCollections = ["orion"]
        assert.deepEqual(names((await search({ kind: "item" })).body), ["Datapoint"])
        for (const invalid of [[], ["ftp"], "api"]) { // invalid: the default (api, minio)
            config.queryOptions.defaultCollections = invalid
            assert.equal((await search({ kind: "item" })).body.length, 7, JSON.stringify(invalid))
        }
    })

    test("only the chosen collections with `collections`; _collection on every result", async () => {
        const all = (await search({ kind: "item" }, ALL)).body
        assert.deepEqual([...new Set(all.map(r => r._collection))].sort(), ["api", "orion"])
        const api = (await search({ kind: "item" }, { collections: ["api"] })).body
        assert.deepEqual([api.length, [...new Set(api.map(r => r._collection))]], [7, ["api"]])
        assert.deepEqual(names((await search({ kind: "item" }, { collections: ["orion", "minio"] })).body), ["Datapoint"])
        assert.deepEqual((await search({ kind: "item" }, { collections: [] })).body, [])
    })

    test("unknown collection: 400; a collection not stored in MongoDB is skipped", async () => {
        assert.equal((await search({ kind: "item" }, { collections: ["ftp"] })).status, 400)
        config.collections.orion.toMongo = false
        assert.deepEqual(names((await search({ kind: "item" }, { collections: ["orion"] })).body), [])
    })

    test("another connector declared in config.collections (sql): searched, listed, its own default; undeclared: 400", async () => {
        const declare = () => { config.collections.sql = { mongo: "sqlrows", toMongo: true, toPostgres: false } }
        declare()
        const collections = load("api/services/collections.js")
        await collections.collectionModel("sql").collection.deleteMany({})
        await collections.collectionModel("sql").collection.insertMany([
            { source: "postgres://db.example:5432/city/public.events", sourceId: 1, kind: "item", n: 200 },
            { source: "mysql://db.example:3306/shop/orders", sourceId: 7, kind: "order", n: 300 }
        ])
        const found = (await search({ kind: "item" }, { collections: ["sql"] })).body
        assert.deepEqual(found.map(r => [r.n, r._collection]), [[200, "sql"]])
        const all = (await search({ kind: "item" }, { collections: ["api", "orion", "minio", "sql"] })).body
        assert.deepEqual([...new Set(all.map(r => r._collection))].sort(), ["api", "orion", "sql"])
        // pages: its own skip
        const page = (await search({ kind: "item" }, { page: { limit: 3, skip: { sql: 0, api: 6 } }, collections: ["api", "sql"] })).body
        assert.deepEqual(page.results.map(r => r.n).sort(), [200, 6])
        // GET /collections: after the three; sql in the Simple search (read live) unless simpleSearchOptions.sql false
        const listed = async () => (await (await fetch(`${baseUrl}/collections`)).json()).collections.map(c => [c.id, c.advancedSearch, c.simpleSearch])
        assert.deepEqual(await listed(), [["api", true, true], ["orion", true, false], ["minio", true, true], ["sql", true, true]])
        config.simpleSearchOptions.sql = false
        config.collections.other = { mongo: "others" } // no Simple search for it
        assert.deepEqual((await listed()).slice(3), [["sql", true, false], ["other", true, false]])
        delete config.collections.other
        config.queryOptions.defaultCollections = ["sql"]
        assert.deepEqual((await search({ kind: "order" })).body.map(r => r.n), [300])
        assert.ok((await (await fetch(`${baseUrl}/collections`)).json()).collections.find(c => c.id == "sql").default)
        // not declared (or without a mongo name, or a bad id): unknown
        resetConfig()
        Object.assign(config.authConfig, { disableAuth: true })
        assert.equal((await search({ kind: "item" }, { collections: ["sql"] })).status, 400)
        config.collections.sql = { toMongo: true }
        config.collections["bad-id"] = { mongo: "x" }
        assert.equal((await search({ kind: "item" }, { collections: ["sql"] })).status, 400)
        assert.deepEqual((await (await fetch(`${baseUrl}/collections`)).json()).collections.map(c => c.id), ["api", "orion", "minio"])
    })

    test("fileInfo only on MinIO files", async () => {
        const [item] = (await search({ name: "Item 1" })).body
        assert.equal(item.fileType, undefined)
    })
})

describe("pages", () => {
    test("{ results, hasMore, skip, next }: per collection, sorted; next = skip of the collections with more", async () => {
        const first = (await search({ kind: "item" }, { page: { limit: 3 }, ...ALL })).body
        assert.deepEqual(first.results.filter(r => r._collection == "api").map(r => r.n), [0, 1, 2])
        assert.deepEqual(first.results.filter(r => r._collection == "orion").map(r => r.n), [100])
        assert.deepEqual([first.hasMore, first.limit, first.skip, first.next], [true, 3, { api: 0, orion: 0, minio: 0 }, { api: 3 }])
        const second = (await search({ kind: "item" }, { page: { limit: 3, skip: first.next }, collections: Object.keys(first.next) })).body
        assert.deepEqual([second.results.map(r => r.n), second.next], [[3, 4, 5], { api: 6 }])
        const last = (await search({ kind: "item" }, { page: { limit: 3, skip: { api: 6 } }, collections: ["api"] })).body
        assert.deepEqual([last.results.map(r => r.n), last.hasMore, last.next], [[6], false, {}])
    })

    test("a number as skip: every collection", async () => {
        const page = (await search({ kind: "item" }, { page: { limit: 3, skip: 6 }, ...ALL })).body
        assert.deepEqual(page.results.map(r => r.n), [6])
    })

    test("pages apply to what the user may see", async () => {
        config.authConfig.disableAuth = false
        const token = makeToken({ azp: "query-engine", email: PREFIX })
        const page = (await search({ city: "Rome" }, { visibility: "private", token, page: { limit: 1 } })).body
        assert.deepEqual([names(page.results), page.hasMore], [[PREFIX + "/mine.json"], false])
    })

    test("invalid page: 400", async () => {
        for (const page of [{ limit: 0 }, { limit: 1001 }, { limit: "x" }, { limit: 5, skip: -1 }, { limit: 5, skip: { ftp: 1 } }, { limit: 5, skip: { api: -1 } }])
            assert.equal((await search({ kind: "item" }, { page })).status, 400, JSON.stringify(page))
    })

    test("without a page: at most advancedSearchMaxResults per collection, a warning for each one with more", async () => {
        config.queryOptions.advancedSearchMaxResults = 5
        const { body, warnings } = await search({ kind: "item" }, ALL)
        assert.equal(body.length, 6) // 5 api + 1 orion
        assert.deepEqual(warnings.map(w => [w.kind, w.code, w.source]), [["runtime", "RESULTS_TRUNCATED", "api"]])
        config.queryOptions.advancedSearchMaxResults = 7
        assert.deepEqual((await search({ kind: "item" }, ALL)).warnings, [])
        config.queryOptions.advancedSearchMaxResults = 5
        assert.deepEqual((await search({ kind: "item" })).body.length, 5) // older clients: the same limit
    })
})

describe("operators", () => {
    test("only read operators: $where, $function, $expr... 400, nothing run", async () => {
        for (const query of [{ $where: "sleep(1000) || true" }, { city: { $function: { body: "return true", args: [], lang: "js" } } }, { $expr: { $eq: [1, 1] } }]) {
            const { status, body } = await search(query)
            assert.equal(status, 400, JSON.stringify(query))
            assert.match(body, /not allowed/)
        }
    })

    test("a query string field with a nested operator ([$where]): 400", async () => {
        const res = await fetch(`${baseUrl}/query?city[$where]=1`, { method: "POST", headers: { "Content-Type": "application/json", visibility: "public" }, body: JSON.stringify({}) })
        assert.equal(res.status, 400)
    })
})

describe("visibility", () => {
    test("with authentication: private, public", async () => {
        config.authConfig.disableAuth = false
        const token = makeToken({ azp: "query-engine", email: PREFIX })
        assert.deepEqual(names((await search({ city: "Rome" }, { visibility: "private", token })).body), [PREFIX + "/mine.json"])
        assert.deepEqual(names((await search({ city: "Rome" }, { format: "JSON", visibility: "public", token })).body), ["public-a.json", "public-b.json"])
        assert.equal((await search({ city: "Rome" })).status, 401)
    })
})
