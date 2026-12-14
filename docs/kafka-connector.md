---
layout: default
title: Kafka connector
---

# Kafka connector

The `kafkaConnector` of the Source-Connector copies the messages of **Kafka** topics into the `kafka` collection of
the suite, where the Advanced search, the suggestions, the aggregations and GraphQL find them. Off by default. With
[kafkajs](https://kafka.js.org/) (pure JavaScript, no native library). It also reads the change events of
**Debezium** (CDC): the rows of the tables of PostgreSQL, MySQL, SQL Server, Oracle, MongoDB... as they change.

```js
sourceConnectors: { ..., kafkaConnector: true },
kafkaConnectorConfig: {
  clientId: "source-connector",
  batchSize: 500,                           // messages written at a time (at most 10000)
  retryInterval: 60000,                     // brokers that do not answer at the start: tried again after this
  topics: [
    {
      name: "Orders",
      connection: {
        brokers: ["kafka1:9092", "kafka2:9092"],   // or "kafka1:9092,kafka2:9092"
        ssl: true,                                 // or the options of tls.connect
        sasl: { mechanism: "scram-sha-512", username: "reader", password: "..." }  // plain / scram-sha-256 / scram-sha-512
      },
      topic: "orders",
      format: "json",                       // json (default) / text / debezium
      mode: "append",                       // append (default) / upsert
      groupId: "source-connector:Orders",   // default source-connector:<name>
      fromBeginning: true                   // default true
    }
  ]
}
```

The Query-Engine searches the copies once its `config.collections` declares the collection
(`kafka: { mongo: "kafka", toMongo: true }`); the frontend shows the **Kafka** pill.

## How it reads

- **Not polled**: one consumer per topic, always connected, in the consumer group `groupId`. The messages are written
  as they arrive. Brokers that do not answer at the start: tried again every `retryInterval` ms; once connected,
  kafkajs reconnects and restarts the consumer by itself.
- **The position** is the one the group commits in Kafka, only after the messages are stored: a restart goes on from
  there, a failure (MongoDB down) reads them again. A message stored twice replaces its copy (every document has its
  `sourceId`), never a duplicate.
- **The first time** (the group has no position yet): the whole topic (`fromBeginning: true`), or only the messages
  that arrive from then on (`false`).
- **To read a topic again from the start**: another `groupId` (or reset the offsets of the group with the Kafka tools).
- A topic written to neither MongoDB nor PostgreSQL (`collections.kafka`), a wrong entry, or the same topic twice:
  logged, not read.

## The documents

| `format` | A message becomes |
|---|---|
| `json` | a JSON object: its fields; any other value (a number, an array, a text that is not JSON): `value` |
| `text` | `value`: the text of the message |
| `debezium` | the row after the change (see below) |

Every document also has `kafkaKey` (the key of the message as text, or null), `kafkaPartition`, `kafkaOffset`,
`kafkaTimestamp`, `source` (`kafka://<brokers>/<topic>`, never the user or the password), `sourceId`, `datePolled`. A
field of the message with one of these names is kept as `<name>_original`.

| `mode` | `sourceId` | |
|---|---|---|
| `append` | `partition:offset` | every message a document |
| `upsert` | the key | one document per key: the latest message; a message without value (a tombstone) removes it; a message without key is appended |

The key: a JSON object of one field (as the primary keys of Debezium) gives that value, of more fields their JSON.

## Debezium

`format: "debezium"`: the events of the Debezium connectors, with the JSON converter, with or without the schema
(`{ schema, payload }` or just the payload).

| `op` | |
|---|---|
| `c`, `r` (snapshot), `u` | the row `after` the change, by the key of the message (the primary key of the table): the latest state of each row |
| `d` | the row removed |
| `t` | the table truncated: everything of the topic removed |

The tombstones that follow a delete are skipped. A table without primary key (no key): every event appended. Each
row has `debeziumOp` and `debeziumTable` (`db.schema.table`). Debezium writes one topic per table
(`<prefix>.<schema>.<table>`): one entry per topic. Decimals are numbers only with `decimal.handling.mode` `double` or
`string` in the Debezium connector (the default, `precise`, gives base64 bytes); dates are as the converter writes
them (often epoch numbers: `time.precision.mode`).

## Simple search

`simpleSearchOptions.kafka` (**off by default**) with the same `kafkaConnectorConfig.topics` in the Query-Engine
config: at every search a consumer of a group of its own (nothing committed: the topic is only read) reads the latest
`maxKafkaMessages` (1000) messages of every partition and compares them, as the other sources. `upsert` and
`debezium`: the latest message of each key, the deleted ones left out. Joining a group takes a few seconds on a real
broker; within `timeout` what was read is searched (`KAFKA_TRUNCATED`).
[Details](query-engine.html#simple-search-on-the-databases).

The tests use a small fake of kafkajs (`test/helpers/fakeKafka.js`): the first run on a real Kafka is worth a look at
the log.
