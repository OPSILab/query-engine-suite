---
layout: default
title: MongoDB connector
---

# MongoDB connector

The `mongodbConnector` of the Source-Connector copies collections of **other MongoDB servers** (another body, another
project) into the `mongodb` collection of the suite, where the Advanced search, the suggestions, the aggregations and
GraphQL find them. Off by default. The suite's own MongoDB is not read this way.

```js
sourceConnectors: { ..., mongodbConnector: true },
mongodbConnectorConfig: {
  pollInterval: 1000 * 60 * 60 * 24,
  batchSize: 1000,
  sources: [
    {
      name: "Events",
      connection: { uri: "mongodb://reader:...@db.example.org:27017/?authSource=admin" },
      database: "city", collection: "events",
      filter: { status: "published" },     // optional: a MongoDB query, reading operators only
      incrementalField: "updatedAt",       // optional: only the new documents at each poll
      startValue: new Date("2026-01-01"),  // optional, with incrementalField
      idField: "_id"                       // the sourceId (default _id)
    }
  ]
}
```

The Query-Engine searches the copies once its `config.collections` declares the collection
(`mongodb: { mongo: "mongodb", toMongo: true }`); the frontend shows the **MongoDB** pill.

- `connection`: `uri` (`mongodb://…` or `mongodb+srv://…`, with the credentials and the options), or `host`, `port`
  (27017), `user`, `password`, `authSource`, `tls`; `options` for the driver as they are.
- `filter`: only reading operators (`$eq`, `$in`, `$gte`, `$regex`, `$and`, `$or`, `$elemMatch`, …): `$where`,
  `$expr`, `$function` and the like are refused (the source is not polled, the log says why).
- **Without `incrementalField`**: every poll reads the whole collection (its filter), page by page in the order of
  `_id`, and replaces what was stored for it; documents deleted there disappear here too. The first page is read
  before anything is deleted: a server that does not answer leaves the stored copies.
- **With `incrementalField`** (a date of the last change, or a growing field such as an `_id` made of ObjectIds): only
  the documents with a greater value, in its order; a page ends with all the documents of its last value. A document
  read again (its `updatedAt` changed) replaces its copy (by `idField`); documents deleted there stay here, documents
  without the field are not read. The position is kept in `incrementalstate` (`_id` = the source).
- The documents: the fields as they are; `ObjectId`, `Decimal128` as text, binary data as base64; `sourceId` the
  `idField` (an ObjectId as text); with another `idField` the `_id` of the source is kept as `_id_original`; `source`
  `mongodb://host:port/database/collection` (the hosts of the uri, never the user or the password); `datePolled`.
- Use a user that can only read.

## Subscribe: the changes as they happen

`subscribe: true` on a source: no polls for it, its changes are followed with **change streams** (MongoDB 4.0 or
later, a **replica set** or a sharded cluster: a standalone server has no change streams).

```js
{ name: "Events", connection: { uri: "mongodb://reader:...@db1,db2,db3/?replicaSet=rs0" }, database: "city",
  collection: "events", filter: { status: "published" }, subscribe: true }
```

- The first time the collection is read as by a poll (whole, or from `incrementalField` / `startValue`); the changes
  made meanwhile are applied after it, nothing is lost.
- Then every change as it happens: insert / update / replace → the document (all of it, read again), delete →
  removed. With a `filter`, a document changed so that it no longer matches is removed, one that starts matching is
  added. The collection dropped or renamed: everything removed and read again.
- The position (the resume token) is kept in `incrementalstate`: a restart goes on from there. If MongoDB no longer has
  that point in its oplog (stopped too long), everything is read again. A server that does not answer: tried again
  every `mongodbConnectorConfig.retryInterval` ms (a minute); within that the driver resumes by itself.
- `idField` must be `_id` (a delete only says the `_id`). The user needs the `changeStream` and `find` actions (the
  `read` role has them).

## Simple search

With `simpleSearchOptions.mongodb: true` (off by default) and the same `mongodbConnectorConfig.sources` in its config,
the Query-Engine also searches the sources live: it reads the documents of the filter, at most `maxMongoDocs`
(10000), and compares them, because MongoDB cannot look for a value in every field without a text index.
[Details](query-engine.html#simple-search-on-the-databases).
