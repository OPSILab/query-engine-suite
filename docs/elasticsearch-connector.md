---
layout: default
title: Elasticsearch / OpenSearch connector
---

# Elasticsearch / OpenSearch connector

The `elasticsearchConnector` of the Source-Connector copies the documents of **Elasticsearch** or **OpenSearch**
indices into the `elasticsearch` collection of the suite, where the Advanced search, the suggestions, the aggregations
and GraphQL find them. Off by default. It speaks their REST API with the HTTP client of the suite: no driver, the
same for both.

```js
sourceConnectors: { ..., elasticsearchConnector: true },
elasticsearchConnectorConfig: {
  pollInterval: 1000 * 60 * 60 * 24,
  batchSize: 1000,                          // documents per request (at most 10000)
  indices: [
    {
      name: "Events",
      client: "elasticsearch",              // or opensearch: only the source changes
      connection: { url: "https://es.example.org:9200", user: "reader", password: "..." },
      index: "events",                      // a name, a pattern (logs-*) or several (a,b)
      query: { term: { status: "published" } },  // optional: a query of the Query DSL
      incrementalField: "@timestamp",       // optional: only the new documents at each poll
      startValue: "2026-01-01"              // optional, with incrementalField
    }
  ]
}
```

The Query-Engine searches the copies once its `config.collections` declares the collection
(`elasticsearch: { mongo: "elasticsearch", toMongo: true }`); the frontend shows the **Elasticsearch** pill.

- `connection`: `url` (http or https, the port included), and `user` / `password` (basic), or `apiKey` (Elasticsearch:
  the base64 key, sent as `ApiKey …`), or any `headers`.
- **Without `incrementalField`**: every poll reads the whole index (its query) with a scroll and replaces what was
  stored for it; documents deleted there disappear here too. The first page is read before anything is deleted.
- **With `incrementalField`** (a date such as `@timestamp`, or a growing number): only the documents with a greater
  value, sorted by it; a page ends with all the documents of its last value. A document read again (its timestamp
  changed) replaces its copy (by `_id`); documents deleted there stay here, documents without the field are not read.
  The position is the sort value of the last document (epoch milliseconds for a date), kept in `incrementalstate`.
- The documents: the `_source` of each hit, `esIndex` (its index: useful with a pattern), `sourceId` its `_id`,
  `source` `elasticsearch://host:port/<index>` (or `opensearch://`), never the user, the password or the key;
  `datePolled`.
- Only searches are sent (`_search`, scroll); use a user or a key that can only read the indices.

## Simple search

`simpleSearchOptions.elasticsearch` (on by default) with the same `elasticsearchConnectorConfig.indices` in the
Query-Engine config: the index itself searches, with the query of the source and the value as words in every field
(`simple_query_string`) or inside a word (`*value*`, `query_string`), at most `maxResults` hits per index.
[Details](query-engine.html#simple-search-on-the-databases).

The tests use a small fake of the REST API (`test/helpers/fakeSearch.js`): the first run on a real Elasticsearch or
OpenSearch is worth a look at the log.
