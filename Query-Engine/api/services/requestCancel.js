// The work of a request stopped when its client goes away before the answer: the Cancel of the frontend (it aborts its
// HTTP request), a closed tab, a curl stopped. The connection closes before the answer is sent, and then:
// - the MongoDB queries of the request are killed: they carry the comment "qe-request:<id>" (queryGuards.timeLimit,
//   used by every query of the searches), found with $currentOp among the operations of the user of the Query-Engine
//   and stopped with killOp. A user can kill its own operations with no special role; MongoDB 4.2 and later (4.4 too);
// - no query starts any more (timeLimit throws a CancelledError);
// - the PostgreSQL query is cancelled (pg_cancel_backend) or taken out of the queue (onAbort, service.querySQL);
// - the live requests of the Simple search are aborted (signal()).
// Without the middleware (tests, background jobs started outside a request) nothing changes.
// A request answered normally is never touched, also when the work it started goes on (e.g. the cache refresh).

const { AsyncLocalStorage } = require("async_hooks")
const crypto = require("crypto")
const mongoose = require("mongoose")
const logger = require("percocologger")

const storage = new AsyncLocalStorage()
const PREFIX = "qe-request:"
// a query sent just before the cancel may show up in $currentOp a moment later: looked for again after this delay
const SECOND_PASS_MS = 500

class CancelledError extends Error {
    constructor() {
        super("Request cancelled by the client")
        this.name = "CancelledError"
        this.cancelled = true
        this.status = 499
    }
}

const current = () => storage.getStore()

// The comment of the MongoDB queries of this request, undefined outside a request
const comment = () => current() && PREFIX + current().id

// The signal of this request (aborted when its client goes away), undefined outside a request
const signal = () => current()?.controller.signal

const cancelled = () => !!current()?.controller.signal.aborted

// Throws when the request was cancelled: called before a query starts
function throwIfCancelled() {
    if (cancelled())
        throw new CancelledError()
}

// Work to do if the request is cancelled (e.g. cancel the PostgreSQL query); returns a function that removes it
function onAbort(callback) {
    const context = current()
    if (!context)
        return () => { }
    context.onAbort.add(callback)
    return () => context.onAbort.delete(callback)
}

// An error caused by the cancel: ours, or the one of MongoDB for a killed operation (Interrupted, 11601), or the
// abort of a live request
function isCancelError(error) {
    return !!error && (error.cancelled || ((error.code === 11601 || error.codeName === "Interrupted" || error.name === "AbortError" || error.code === "ERR_CANCELED") && cancelled()))
}

// The MongoDB operations whose comment is `tag`, killed: how many
async function killMongoOperations(tag, db = mongoose.connection?.db) {
    if (!db)
        return 0
    const admin = db.client.db("admin")
    const operations = await admin.aggregate([
        { $currentOp: { allUsers: false, idleConnections: false } },
        { $match: { $or: [{ "command.comment": tag }, { "cursor.originatingCommand.comment": tag }, { "originatingCommand.comment": tag }] } },
        { $project: { opid: 1 } }
    ]).toArray()
    let killed = 0
    for (const { opid } of operations)
        try {
            await admin.command({ killOp: 1, op: opid })
            killed++
        }
        catch (error) {
            logger.debug?.("killOp", opid, error.message)
        }
    return killed
}

async function abort(context, req) {
    if (context.controller.signal.aborted)
        return
    context.controller.abort(new CancelledError())
    for (const callback of context.onAbort)
        try {
            await callback()
        }
        catch (error) {
            logger.error("Cancel of a request", error)
        }
    let killed = 0
    const tag = PREFIX + context.id
    try {
        killed = await killMongoOperations(tag)
        await new Promise(resolve => setTimeout(resolve, SECOND_PASS_MS))
        killed += await killMongoOperations(tag)
    }
    catch (error) {
        logger.error("Cancel of the MongoDB queries of a request", error.message)
    }
    logger.info(`Request cancelled by the client: ${req.method} ${req.originalUrl || req.url}` + (killed ? `, ${killed} MongoDB operations stopped` : ""))
}

// Express middleware: every request gets its context; when the connection closes before the answer, abort
function middleware(req, res, next) {
    const context = { id: crypto.randomUUID(), controller: new AbortController(), onAbort: new Set() }
    res.on("close", () => {
        if (!res.writableEnded)
            abort(context, req).catch(error => logger.error("Cancel of a request", error))
    })
    storage.run(context, next)
}

module.exports = { middleware, comment, signal, cancelled, throwIfCancelled, onAbort, isCancelError, killMongoOperations, CancelledError, PREFIX, _storage: storage }
