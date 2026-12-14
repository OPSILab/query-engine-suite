// The MongoDB collections of the Source-Connector, one per connector (config.collections, same names as in the
// Source-Connector config; only mongo / toMongo / toPostgres are used here - toPostgres only to tell the frontend
// which data the SQL queries can find):
//
//   api    apiConnector records ("sources")     public data
//   orion  Orion datasets, datapoints ("datapoints")   public data
//   minio  MinIO files ("minio")                 private / shared / public by bucket and path
//
// The other connectors of the Source-Connector (e.g. sql, the rows of external databases) are not known here: each
// one is a collection only when config.collections declares it, with its MongoDB collection:
//   collections: { ..., sql: { mongo: "sql", toMongo: true, toPostgres: false, originField: "source" } }
// Their data is public, like the API records; the Simple search does not read them.
//
// The queries (Advanced search, Simple search, suggestions, GraphQL sources) can be restricted to some of them:
// `collections` = list of ids. A collection with toMongo: false is never searched in MongoDB.

const mongoose = require("mongoose")
const config = require("../../config")

// The connectors always there, in this order; the ones of config.collections after them (connectors())
const CONNECTORS = ["api", "orion", "minio"]
const ID = /^[a-zA-Z][a-zA-Z0-9_]*$/

// Every collection: the three above, then the others declared in config.collections (an id of letters, digits and
// _, a `mongo` name); a declaration without them is left out, warned once.
const warnedDeclarations = new Set()
function connectors() {
    const declared = config.collections && typeof config.collections == "object" ? config.collections : {}
    const others = []
    for (const [id, settings] of Object.entries(declared)) {
        if (CONNECTORS.includes(id))
            continue
        if (ID.test(id) && typeof settings?.mongo == "string" && settings.mongo) {
            others.push(id)
            continue
        }
        if (!warnedDeclarations.has(id)) {
            warnedDeclarations.add(id)
            require("percocologger").warn(`collections.${id}: an id of letters, digits and _ and a "mongo" collection name are needed, left out`)
        }
    }
    return [...CONNECTORS, ...others]
}
// Requests without `collections` (clients written before the collections existed): queryOptions.defaultCollections.
// Fallback: what the single `sources` collection held, API records and MinIO files - not the datapoints, which
// were in their own collection.
const DEFAULT_COLLECTIONS = ["api", "minio"]

let warnedDefault
function defaultCollections() {
    const configured = config.queryOptions?.defaultCollections
    if (configured === undefined || configured === null)
        return DEFAULT_COLLECTIONS
    const all = connectors()
    const valid = Array.isArray(configured) && configured.length > 0 && configured.every(id => all.includes(id))
    if (valid)
        return [...new Set(configured)]
    if (!warnedDefault) {
        warnedDefault = true
        require("percocologger").warn(`queryOptions.defaultCollections must be a non-empty list of ${all.join(" / ")}: using ${DEFAULT_COLLECTIONS.join(", ")}`)
    }
    return DEFAULT_COLLECTIONS
}
// same defaults as the Source-Connector's
const DEFAULTS = {
    api: { mongo: "sources", toMongo: true, toPostgres: true },
    orion: { mongo: "datapoints", toMongo: true, toPostgres: false },
    minio: { mongo: "minio", toMongo: true, toPostgres: true }
}
// the field holding the origin url of a record (GraphQL sources(source: ...)); the other connectors: their
// originField, else "source"
const ORIGIN_FIELD = { api: "source", orion: "fromUrl", minio: "source" }

function collectionSettings(connector) {
    if (!connectors().includes(connector))
        throw new Error(`Unknown collection "${connector}" (${connectors().join(" | ")})`)
    const s = { ...DEFAULTS[connector], ...(config.collections?.[connector] || {}) }
    return {
        connector,
        mongo: s.mongo,
        toMongo: s.toMongo !== false,
        // copied to PostgreSQL by the Source-Connector (queryOptions.SQLQuery false: no SQL at all)
        toPostgres: s.toPostgres === true && config.queryOptions?.SQLQuery !== false,
        originField: ORIGIN_FIELD[connector] || (typeof s.originField == "string" && s.originField ? s.originField : "source")
    }
}

const storedCollections = () => connectors().filter(c => collectionSettings(c).toMongo)

// Schemaless model on the collection named in the config (one per name, created at the first use)
const schema = new mongoose.Schema({}, { strict: false, versionKey: false })
function collectionModel(connector) {
    const { mongo } = collectionSettings(connector)
    const name = "collection:" + mongo
    return mongoose.models[name] || mongoose.model(name, schema, mongo)
}

// `collections` of a request: an array or a comma separated string of ids. undefined / null / "" -> undefined
// (every collection); an unknown id -> error with status 400.
function parseCollections(value) {
    if (value === undefined || value === null || value === "")
        return undefined
    const ids = Array.isArray(value) ? value : String(value).split(",")
    const list = [...new Set(ids.map(id => String(id).trim()).filter(Boolean))]
    const all = connectors()
    const unknown = list.filter(id => !all.includes(id))
    if (unknown.length)
        throw Object.assign(new Error(`Unknown collections: ${unknown.join(", ")} (${all.join(" | ")})`), { status: 400 })
    return list
}

module.exports = { CONNECTORS, connectors, DEFAULT_COLLECTIONS, defaultCollections, DEFAULTS, collectionSettings, storedCollections, collectionModel, parseCollections }
