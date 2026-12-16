// The Simple search on the databases the Source-Connector copies, read live like the APIs: its sqlConnector (here) and
// the connectors of the plugins (plugins/<id>: cassandra, redis, mongodb, elasticsearch, kafka...; each one's
// search.js, with the same client as its connector), with the same configuration (sqlConnectorConfig.tables and the
// lists of the plugins, e.g. kafkaConnectorConfig.topics, in this config too). A table / source with
// `simpleSearch: false` is never searched; a connector whose plugin has searchByDefault: false only when turned on.
//
//   sql        the database searches: LIKE %value% on every column as text (any case: the rows found are then
//              compared by add(), exact case, as every source), at most maxResults rows; the columns read first with a
//              SELECT of no row
//   the others: see the search.js of their plugin
//
// Each function calls add(raw, name, origin, extra) for every row / key / entry read (add() compares it with the value
// searched and stops at maxResults: full() then says so) and pushes its warnings (truncated, failed). Every request
// has simpleSearchOptions.timeout.

const sqlClients = require("../../utils/sqlClients")
const plugins = require("../../utils/plugins")
const { sqlOrigin, plainValue } = require("../../utils/sourceOrigins")

const config = require("../../config")

const warning = (kind, code, message, source) => source === undefined ? { kind, code, message } : { kind, code, source, message }

// The sources of a connector in the configuration: the SQL tables, or the list of the connector of a plugin
function entriesOf(connector) {
    const plugin = plugins.connectorOf(connector)
    const list = connector == "sql" ? config.sqlConnectorConfig?.tables : plugin ? config[plugin.configKey]?.[plugin.list] : undefined
    return (Array.isArray(list) ? list : []).filter(entry => entry && typeof entry == "object")
}

// A promise that fails after `ms` (the request itself is not stopped: its answer is ignored)
function withTimeout(promise, ms, what) {
    if (!(ms > 0))
        return promise
    let timer
    return Promise.race([
        promise.finally(() => clearTimeout(timer)),
        new Promise((_, reject) => { timer = setTimeout(() => reject(new Error(`${what}: no answer in ${ms} ms`)), ms) })
    ])
}

const errorText = error => error?.message || String(error)

// ---- SQL: the database searches

async function searchSql(entry, value, { add, full, warnings, options }) {
    const name = entry.name || entry.table
    const origin = sqlOrigin(entry)
    const errors = sqlClients.checkTable(entry)
    if (errors.length)
        return warnings.push(warning("config", "SQL_CONFIG", `SQL table "${name}" is not searched: ${errors.join("; ")}`, name))
    let session
    try {
        session = await withTimeout(sqlClients.open(entry.client, entry.connection), options.timeout, "connection")
        if (sqlClients.clientOf(entry.client).rows) {
            // not SQL (Google Sheets, Delta Lake, Iceberg, Hudi, Hive, Prometheus, Loki): the rows read, at most maxTableRows, compared here
            const max = options.maxTableRows
            let read = 0
            const pages = session.pages(entry, Math.min(1000, max))
            for (; ;) {
                const next = await withTimeout(pages.next(), options.timeout, "rows")
                if (next.done)
                    break
                for (const row of next.value)
                    add(plainValue(row), name, origin, { sql: name })
                read += next.value.length
                if (full())
                    break
                if (read >= max) {
                    warnings.push(warning("runtime", "SQL_TRUNCATED", `SQL table "${name}": only its first ${read} rows are searched (simpleSearchOptions.maxTableRows)`, name))
                    break
                }
            }
            return
        }
        const columns = await withTimeout(session.columns(sqlClients.columnsSelect(entry)), options.timeout, "columns")
        const { sql, params } = sqlClients.searchSelect(entry, columns, value, options.maxResults)
        const rows = await withTimeout(session.query(sql, params), options.timeout, "search")
        for (const row of rows) {
            if (full())
                break
            add(plainValue(row), name, origin, { sql: name })
        }
        if (rows.length >= options.maxResults)
            warnings.push(warning("runtime", "SQL_TRUNCATED", `SQL table "${name}": only the first ${options.maxResults} rows found are searched (simpleSearchOptions.maxResults)`, name))
    }
    catch (error) {
        warnings.push(warning("runtime", "SQL_ERROR", `SQL table "${name}" could not be searched (${errorText(error)})`, name))
    }
    finally {
        if (session)
            Promise.resolve(session.close()).catch(() => { })
    }
}

// The connectors searched here: sql, then those of the plugins (plugins/<id>, connector: its search.js)
const connectors = () => ["sql", ...plugins.connectors().map(connector => connector.key)]
const searchOf = connector => connector == "sql" ? searchSql : plugins.connectorOf(connector).search
const labelOf = connector => connector == "sql" ? "SQL tables" : plugins.connectorOf(connector).label || connector
const oneOf = connector => connector == "sql" ? "SQL table" : plugins.connectorOf(connector).one || connector

// The searches of a connector: one per table / source (simpleSearch: false left out)
function searches(connector, value, context) {
    const search = searchOf(connector)
    return entriesOf(connector).filter(entry => entry.simpleSearch !== false).map(entry => search(entry, value, context))
}

// What the configuration leaves out: the connector off (with sources), a table / source with simpleSearch: false
function configWarnings(connector, enabled) {
    const entries = entriesOf(connector)
    const prefix = connector.toUpperCase()
    if (!enabled)
        return entries.length ? [warning("config", prefix + "_DISABLED", `${labelOf(connector)} are not searched (simpleSearchOptions.${connector} = ${connector != "sql" && plugins.connectorOf(connector)?.searchByDefault === false ? "false, the default" : "false"})`)] : []
    return entries.filter(entry => entry.simpleSearch === false)
        .map(entry => {
            const name = entry.name || entry.table || entry.match || entry.stream || entry.collection || entry.index || entry.topic
            return warning("config", prefix + "_EXCLUDED", `${oneOf(connector)} "${name}" is not searched (simpleSearch: false)`, name)
        })
}

module.exports = {
    get CONNECTORS() { return connectors() }, searches, configWarnings, entriesOf, withTimeout, warning, errorText,
    // tests: another client for the search of the connector of a plugin (none: the real one again)
    setClientFactory: (connector, factory) => {
        const plugin = plugins.connectorOf(connector)
        if (plugin)
            require(`../../plugins/${plugin.plugin}/search`).setClientFactory(factory)
    }
}
