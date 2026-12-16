// Simple search on the original sources besides MinIO: the APIs polled by the Source-Connector
// (apiConnectorConfig.apiUrls, same format as in the Source-Connector config) and Orion, called live; and the
// databases and topics of its sqlConnector / redisConnector / cassandraConnector / mongodbConnector /
// elasticsearchConnector / kafkaConnector, read live (simpleSearchDatabases.js).
// Nothing here reads or writes the MongoDB / PostgreSQL of the suite.
//
// config.simpleSearchOptions (see config.template.js):
//   minio / api / orion      which sources are searched (orion is off by default: its entities are metadata, every
//                            search downloads the data they refer to - and maps them, with a mapID - however large)
//   sql / redis / cassandra / mongodb / elasticsearch / kafka   the tables, sources, indices and topics of
//                            sqlConnectorConfig / redisConnectorConfig / cassandraConnectorConfig / mongodbConnectorConfig /
//                            elasticsearchConnectorConfig / kafkaConnectorConfig (cassandra, mongodb and kafka off by
//                            default: their rows / documents / messages are read one by one)
//   maxRedisKeys, maxStreamEntries, maxCassandraRows, maxMongoDocs, maxKafkaMessages   keys, latest stream entries,
//                            rows, documents, latest messages per partition read per source
//   maxTableRows             rows read per table of the sql connector that is not SQL (Google Sheets, Delta Lake,
//                            Iceberg, Hudi, Hive: read and compared here)
//   maxPages                 pages read from a paginated API
//   maxOrionEntities         Orion entities downloaded per search
//   maxResults               matching records returned by the live sources
//   timeout                  ms, per request
// An API with `simpleSearch: false` in apiUrls is never searched.
// api can also be an object: { enabled: true, mappedApis: "live" | "mapped" }. mappedApis: the APIs with a mapID (the
// Source-Connector stores their answer mapped by the Data Model Mapper) searched in their answer as it is ("live", the
// default: as before) or in the objects the mapper makes of it ("mapped": the same mapper call as the Source-Connector,
// utils/dataMapper.js, at every search: slower, the same records as those stored). An API can choose for itself with
// simpleSearch: "live" | "mapped" in apiUrls.
//
// Warnings ({ kind: "config" | "runtime", code, source?, message }) tell the caller what was not searched or is
// incomplete: limits() for the configuration, searchLive() also for the failures and truncations of this search.

const httpClient = require('../../utils/httpClient')
const dmm = require('../../utils/dmmEndpoints')
const { hideFields, hiddenPaths } = require('./hideFields')
const logger = require('percocologger')
const config = require('../../config')

const databases = require('./simpleSearchDatabases')
const { mappingOf, mapItems } = require('../../utils/dataMapper')
// the live requests aborted when the client cancels the search (signal() is undefined outside a request)
const requestCancel = require('./requestCancel')

const plugins = require('../../utils/plugins')
// the connectors of the plugins (plugins/<id>, connector): on or off by default (searchByDefault), their limits
const DEFAULTS = {
    minio: true, api: true, orion: false, sql: true,
    maxPages: 20, maxOrionEntities: 20, maxResults: 1000, timeout: 30000, minioConcurrency: 1, maxTableRows: 10000,
    mappedApis: "live",
    ...Object.assign({}, ...plugins.connectors().map(connector => ({ [connector.key]: connector.searchByDefault !== false, ...(connector.searchLimits || {}) })))
}
const ORION_PAGE = 1000

const MAPPED_MODES = ["live", "mapped"]

function options() {
    const o = { ...DEFAULTS, ...(config.simpleSearchOptions || {}) }
    // api as an object: { enabled, mappedApis }
    if (o.api && typeof o.api == "object") {
        if (o.api.mappedApis !== undefined)
            o.mappedApis = o.api.mappedApis
        o.api = o.api.enabled !== false
    }
    return o
}

// How an API is searched: "live" (its answer as it is) or "mapped" (by the Data Model Mapper, an API with a mapID)
function apiSearchMode(api, o = options()) {
    if (!mappingOf(api))
        return "live"
    const mode = MAPPED_MODES.includes(api.simpleSearch) ? api.simpleSearch : o.mappedApis
    return mode == "mapped" ? "mapped" : "live"
}

// The collections the Simple search reads (GET /api/collections, simpleSearch): minio, api and sql unless turned off,
// orion only when turned on, those of the plugins as their searchByDefault says (e.g. cassandra, mongodb and kafka only
// when turned on, redis and elasticsearch unless turned off); the others never
function searchable(collection) {
    const o = options()
    const plugin = plugins.connectorOf(collection)
    if (collection == "orion" || plugin?.searchByDefault === false)
        return o[collection] === true
    if (["minio", "api", "sql"].includes(collection) || plugin)
        return o[collection] !== false
    return false
}

function apis() {
    return Array.isArray(config.apiConnectorConfig?.apiUrls) ? config.apiConnectorConfig.apiUrls : []
}

const warning = (kind, code, message, source) => source === undefined ? { kind, code, message } : { kind, code, source, message }

// What the configuration leaves out of the simple search. `collection` (minio / api / orion): the collection the
// warning is about, so that the frontend shows only those of the selected collections.
function limits() {
    const o = options()
    const warnings = []
    const add = (collection, w) => warnings.push({ ...w, collection })
    if (o.minio === false)
        add("minio", warning("config", "MINIO_DISABLED", "MinIO files are not searched (simpleSearchOptions.minio = false)"))
    if (o.api === false) {
        if (apis().length)
            add("api", warning("config", "API_DISABLED", "API sources are not searched (simpleSearchOptions.api = false)"))
    }
    else
        for (const api of apis())
            if (api.simpleSearch === false)
                add("api", warning("config", "API_EXCLUDED", `API "${api.name}" is not searched (simpleSearch: false)`, api.name))
    if (o.orion !== true)
        add("orion", warning("config", "ORION_DISABLED", "Orion sources are not searched (simpleSearchOptions.orion = false)"))
    for (const connector of databases.CONNECTORS)
        for (const w of databases.configWarnings(connector, searchable(connector)))
            add(connector, w)
    return warnings
}

// ---- requests

function basicAuth(credentials) {
    return "Basic " + Buffer.from(credentials.username + ":" + credentials.password).toString("base64")
}

const tokens = {} // authUrl -> { token, expiry }

async function fetchToken(header) {
    const { authUrl, credentials, authProfile } = header
    let response
    if (authProfile === "basic")
        response = await httpClient.request({ method: (authUrl.requestType || "POST").toLowerCase(), url: authUrl.value, headers: { Authorization: basicAuth(credentials) }, timeout: options().timeout })
    else if (authProfile == "OAuth 2.0 Client Credentials Grant")
        response = await httpClient.post(authUrl.value,
            new URLSearchParams({ client_id: credentials.client_id, client_secret: credentials.client_secret, grant_type: "client_credentials" }).toString(),
            { headers: { "Content-Type": "application/x-www-form-urlencoded" }, timeout: options().timeout })
    else
        throw new Error("No auth profile detected")
    return {
        token: "Bearer " + response.data.access_token,
        expiry: response.data.expires_in ? Date.now() + response.data.expires_in * 1000 : null
    }
}

// Same headers the Source-Connector's apiConnector sends: bearer tokens (fixed or obtained from authUrl, cached
// until they expire) and basic auth with alwaysSend; plain text values are sent as they are (e.g. "X-Scope-OrgID").
async function apiHeaders(api) {
    const headers = {}
    for (const [name, header] of Object.entries(api.headers || {})) {
        if (typeof header === "string" || typeof header === "number")
            headers[name] = String(header)
        else if (header?.type === "bearerToken") {
            const fixedValid = header.value && (!header.expiry || Date.now() < new Date(header.expiry).getTime())
            if (fixedValid)
                headers[name] = header.value
            else {
                const key = header.authUrl?.value
                if (!tokens[key] || (tokens[key].expiry && Date.now() >= tokens[key].expiry))
                    tokens[key] = await fetchToken(header)
                headers[name] = tokens[key].token
            }
        }
        else if (header?.type === "basic" && header.alwaysSend)
            headers[name] = basicAuth(header.credentials)
    }
    return headers
}

function valueAt(obj, param) {
    if (Array.isArray(param))
        return param.reduce((value, p) => value?.[p], obj)
    return obj?.[param]
}

function formatDate(date, format) {
    if (format === "YYYY-MM-DD")
        return date.toISOString().split("T")[0]
    if (format === "millis")
        return date.getTime()
    // other formats: no value, as in apiConnector (httpClient leaves the parameter out)
}

const asItems = data => Array.isArray(data) ? data : [data]

// Pages of records of one API, read the way apiConnector polls it - from the beginning: batch values, every
// page of a paginated API (up to maxPages), an incremental API with its end date only (no start date).
async function* apiPages(api, warnings) {
    const o = options()
    const headers = await apiHeaders(api)
    const get = (url, params) => httpClient.get(url, { headers, params, timeout: o.timeout, signal: requestCancel.signal() })

    if (api.batch) {
        const batch = (await get(api.batch.from)).data
        const values = (api.batch.pick ? batch[api.batch.pick] : batch).map(item => valueAt(item, api.batch.param))
        for (const value of values) {
            const url = api.url.replace("{batch}", value)
            yield { origin: url, items: asItems((await get(url)).data) }
        }
    }
    else if (api.pagination) {
        const p = api.pagination
        const hasNext = typeof p.condition === "function" ? p.condition : response => asItems(response.data).length > 0
        let offset = p.offset || 0
        for (let page = 1; ; page++) {
            const url = api.url + (api.url.includes("?") ? "&" : "?") + `${p.limitParam}=${p.limit}&${p.offsetParam}=${offset}`
            const response = await get(url)
            yield { origin: api.url, items: asItems(response.data) }
            if (!hasNext(response))
                break
            if (page >= o.maxPages) {
                warnings.push(warning("runtime", "API_TRUNCATED", `API "${api.name}": only the first ${o.maxPages} pages were searched (simpleSearchOptions.maxPages)`, api.name))
                break
            }
            offset += p.limit
        }
    }
    else if (api.incremental) {
        const ip = api.incrementalParams || {}
        const endDate = new Date()
        if (ip.endDateLogic != "inclusive")
            endDate.setDate(endDate.getDate() + 1)
        const params = { ...(ip.endDateParam ? { [ip.endDateParam]: formatDate(endDate, ip.endDateFormat) } : {}), ...(api.queryParams || {}) }
        yield { origin: api.url, items: asItems((await get(api.url, params)).data) }
    }
    else {
        const response = api.method?.toLowerCase() === "post"
            ? await httpClient.post(api.url, api.body, { headers, timeout: o.timeout, signal: requestCancel.signal() })
            : await get(api.url)
        yield { origin: api.url, items: asItems(response.data) }
    }
}

// ---- Orion

let mapperToken // { token, expiry }

// Keycloak token for the data model mapper (password grant with authConfig.clientId / username / password, like
// the Source-Connector's updateJWT). Kept in memory only.
async function getMapperToken(force) {
    if (!force && mapperToken && (!mapperToken.expiry || Date.now() < mapperToken.expiry))
        return mapperToken.token
    const a = config.authConfig || {}
    const response = await httpClient.post(
        `${a.idmHost}/realms/${a.authRealm || "master"}/protocol/openid-connect/token`,
        new URLSearchParams({ grant_type: "password", client_id: a.clientId, username: a.username, password: a.password }).toString(),
        { headers: { "Content-Type": "application/x-www-form-urlencoded" }, timeout: options().timeout }
    )
    mapperToken = {
        token: response.data.access_token,
        expiry: response.data.expires_in ? Date.now() + (response.data.expires_in - 10) * 1000 : null
    }
    return mapperToken.token
}

function extractValue(ent, attr) {
    const v = ent?.[attr]
    if (v && typeof v === "object" && "value" in v)
        return v.value
    return v
}

function downloadURLOf(ent) {
    const attr = config.orion?.attrWithUrl || "datasetUrl"
    const url = extractValue(ent, attr) || ent?.[attr + ":value"] || ent?.value
    return typeof url === "string" ? url : undefined
}

async function orionEntities(max) {
    const o = options()
    if (config.orion?.useNgsiBroker) {
        const entities = asItems((await httpClient.get(config.orion.ngsiBrokerUrl, { timeout: o.timeout, signal: requestCancel.signal() })).data)
        return { entities: entities.slice(0, max), more: entities.length > max }
    }
    const type = config.orion?.subscribeType || "DistributionDCAT-AP"
    const base = `${config.orion?.orionBaseUrl}/ngsi-ld/v1/entities?type=${encodeURIComponent(type)}`
    const entities = []
    for (let offset = 0; entities.length <= max; offset += ORION_PAGE) {
        const page = asItems((await httpClient.get(`${base}&limit=${ORION_PAGE}&offset=${offset}`, { timeout: o.timeout, signal: requestCancel.signal() })).data)
        entities.push(...page)
        if (page.length < ORION_PAGE)
            break
    }
    return { entities: entities.slice(0, max), more: entities.length > max }
}

// The records of the dataset an entity points to: the file as it is, or - with a mapID - the datapoints the data
// model mapper produces from it (same calls as the Source-Connector's Orion notification handler).
async function* orionDatasetPages(ent, downloadURL) {
    const o = options()
    const mapID = ent.mapID || config.mapID
    if (!mapID) {
        const data = (await httpClient.get(downloadURL, { timeout: o.timeout, signal: requestCancel.signal() })).data
        yield asItems(data?.data?.datapoints || data)
        return
    }
    const format = String(extractValue(ent, "format") || "xml").toLowerCase()
    const sourceDataType = format === "xml" ? "sdmx-xml" : format
    let yielded = false
    for (let attempt = 0; ; attempt++) {
        try {
            const auth = { Authorization: `Bearer ${await getMapperToken(attempt > 0)}` }
            let map
            try {
                map = await httpClient.get(dmm.endpoint("getMapEndpoint"), { params: { description: downloadURL }, headers: auth, timeout: o.timeout, signal: requestCancel.signal() })
            }
            catch (error) {
                if (error.response?.status != 404)
                    throw error
            }
            const body = {
                sourceDataType,
                sourceDataURL: downloadURL,
                decodeOptions: { decodeFrom: sourceDataType },
                config: { NGSI_entity: false, ignoreValidation: true, writers: [], disableAjv: true, mappingReport: true, newSdmxDecode: !!map?.data }
            }
            const mapped = map?.data
                ? await httpClient.post(dmm.endpoint("mapEndpoint"), { ...body, mapDescription: downloadURL }, { headers: auth, timeout: o.timeout, signal: requestCancel.signal() })
                : await httpClient.post(dmm.endpoint("parseEndpoint"), body, { headers: auth, timeout: o.timeout, signal: requestCancel.signal() })
            const outputId = mapped.data[mapped.data.length - 1].MAPPING_REPORT.outputId
            let lastId
            for (let index = 0; ; index++) {
                const chunk = (await httpClient.get(dmm.endpoint("sessionEndpoint") + "id=" + outputId + "&lastId=" + lastId + "&index=" + index, { headers: auth, timeout: o.timeout, signal: requestCancel.signal() })).data
                if (!Array.isArray(chunk) || !chunk.length)
                    return
                yielded = true
                yield chunk
                lastId = chunk[chunk.length - 1]?._id
            }
        }
        catch (error) {
            if (attempt == 0 && !yielded && (error.response?.status == 401 || error.response?.status == 403))
                continue // token refused: once more with a new one
            throw error
        }
    }
}

// ---- search

const matches = (item, value) => !value || (typeof item === "string" ? item : JSON.stringify(item) ?? "").includes(value)

// Records of the APIs (and of Orion, if enabled) containing `value`, shaped like the MinIO simple search results
// ({ raw, name, record }) with record.from = origin: they are public data (visibility.isApiRecord).
// which: { api, orion } - the live sources to search (the collections selected by the user), both by default
// which: the live sources to search ({ api, orion, sql, redis, cassandra }: those not false)
async function searchLive(value, warnings = [], which = { api: true, orion: true }) {
    const o = options()
    const results = []
    let full = false
    const add = (raw, name, origin, extra) => {
        if (full || !matches(raw, value))
            return
        if (results.length >= o.maxResults) {
            full = true
            warnings.push(warning("runtime", "MAX_RESULTS", `Only the first ${o.maxResults} results of the live sources (APIs, Orion, databases) are returned (simpleSearchOptions.maxResults)`))
            return
        }
        results.push({ raw, name, source: origin, record: { from: origin, ...extra } })
    }

    const searches = []
    if (o.api !== false && which.api !== false)
        for (const api of apis().filter(api => api.simpleSearch !== false))
            searches.push((async () => {
                // hideFields: searched and shown with the pseudonyms the Source-Connector stores (the same
                // hideFieldsSecret), never with the values in clear; without the key the API is not searched
                let hidden
                try {
                    hidden = hiddenPaths(api).length > 0
                }
                catch (error) {
                    warnings.push(warning("config", "API_HIDDEN_FIELDS", `API "${api.name}" is not searched: ${error.message}`, api.name))
                    return
                }
                if (hidden && !config.hideFieldsSecret) {
                    warnings.push(warning("config", "API_HIDDEN_FIELDS", `API "${api.name}" is not searched: it has hideFields and hideFieldsSecret is not set`, api.name))
                    return
                }
                const mapping = apiSearchMode(api, o) == "mapped" ? mappingOf(api) : undefined
                try {
                    for await (const { origin, items } of apiPages(api, warnings)) {
                        const plain = items.map(item => {
                            if (hidden && (typeof item != "object" || item === null))
                                throw new Error("the answer is not JSON, hideFields cannot be applied")
                            return hidden ? hideFields(item, api, config.hideFieldsSecret) : item
                        })
                        if (!mapping)
                            for (const item of plain)
                                add(item, api.name, origin, { api: api.name })
                        else {
                            // as the Source-Connector stores them: mapped (after the hideFields), a text answer sent as it is
                            const data = mapping.sourceDataType != "json" && plain.length == 1 && typeof plain[0] == "string" ? plain[0] : plain
                            const mapped = await mapItems(data, { ...mapping, endpoint: dmm.endpoint("mapEndpoint"), getToken: force => getMapperToken(force), timeout: o.timeout, signal: requestCancel.signal() })
                            for (const item of mapped)
                                add(item, api.name, origin, { api: api.name, mapID: mapping.mapID })
                        }
                        if (full)
                            break
                    }
                }
                catch (error) {
                    logger.error(`Simple search: API ${api.name} failed`, error.response?.status || error.message)
                    warnings.push(warning("runtime", "API_ERROR", `API "${api.name}" could not be searched (${error.response?.status ? "HTTP " + error.response.status : error.message})`, api.name))
                }
            })())

    if (o.orion === true && which.orion !== false)
        searches.push((async () => {
            let listed
            try {
                listed = await orionEntities(o.maxOrionEntities)
            }
            catch (error) {
                logger.error("Simple search: Orion entities could not be read", error.message)
                warnings.push(warning("runtime", "ORION_ERROR", `Orion could not be searched (${error.response?.status ? "HTTP " + error.response.status : error.message})`, "orion"))
                return
            }
            if (listed.more)
                warnings.push(warning("runtime", "ORION_TRUNCATED", `Only the first ${o.maxOrionEntities} Orion entities were searched (simpleSearchOptions.maxOrionEntities)`, "orion"))
            for (const ent of listed.entities) {
                const id = ent.id || ent["@id"]
                const format = extractValue(ent, "format")
                const downloadURL = downloadURLOf(ent)
                if ((format && String(format).toLowerCase() != "xml") || !downloadURL || full)
                    continue // same entities the Source-Connector ingests
                try {
                    for await (const items of orionDatasetPages(ent, downloadURL)) {
                        for (const item of items)
                            add(item, id, downloadURL, { orion: id })
                        if (full)
                            break
                    }
                }
                catch (error) {
                    logger.error(`Simple search: Orion entity ${id} failed`, error.response?.status || error.message)
                    warnings.push(warning("runtime", "ORION_ERROR", `Orion entity ${id} could not be searched (${error.response?.status ? "HTTP " + error.response.status : error.message})`, id))
                }
            }
        })())

    // the databases: each table / source of the connectors turned on
    const context = { add, full: () => full, warnings, options: o }
    for (const connector of databases.CONNECTORS)
        if (searchable(connector) && which[connector] !== false)
            searches.push(...databases.searches(connector, value, context))

    await Promise.all(searches)
    return results
}

module.exports = { limits, searchLive, searchable, apiHeaders, apiPages, options, apiSearchMode, _reset: () => { for (const k in tokens) delete tokens[k]; mapperToken = undefined } }
