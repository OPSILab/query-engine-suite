---
layout: default
title: Orion notifications
---

# Orion notifications

Orion holds `DistributionDCAT-AP` entities: each one describes a dataset and points to its download url. When an
entity changes, Orion notifies the Source-Connector, which downloads the dataset (through the Data Model Mapper) and
replaces its datapoints in the `orion` collection.

## Flow of one notification

```mermaid
sequenceDiagram
  participant O as Orion
  participant SC as Source-Connector
  participant D as Data Model Mapper
  participant DB as MongoDB / PostgreSQL

  O->>SC: POST /api/orion/subscribe/:mapID (entities)
  Note over SC: queued, processed one at a time
  SC->>D: GET /api/map?description=<dataset url>
  alt a map exists
    SC->>D: POST /api/map/transform?streamMode=true
  else 404: no map
    SC->>D: POST /api/parse?streamMode=true
  end
  D-->>SC: { id } (session started)
  loop until the session is completed and no part is left
    SC->>D: GET /api/output?id&index=n
    alt a part is ready
      D-->>SC: datapoints of part n+1
      SC->>DB: insert
      SC->>D: GET /api/feedback?id&part=n+1
      Note over D: writes the next part, empties the acknowledged one
    else nothing yet
      D-->>SC: []
      SC->>D: GET /api/reportSync?id
      D-->>SC: { completed, status, parts, MAPPING_REPORT }
    end
  end
```

1. **mapID.** Taken from the url (`/api/orion/subscribe/<mapID>`, or `?mapID=`), from the entity, or from `mapID` in
   the configuration (also for `POST /api/orion/subscribe`, without mapID in the url). Without a mapID the dataset is downloaded and stored as it is, without the mapper.
2. **Map or parse.** The Source-Connector asks the mapper for a map of the dataset url. Only a 404 ("no map") means
   *parse instead*; any other error (token refused, mapper down) is an error of this attempt.
3. **Streamed session.** The request carries `streamMode=true`, `waitForFeedback: true` and `deleteAckedParts: true`:
   the mapper answers at once with a session id and writes the result in parts. It writes a part, then **waits for
   the feedback** before the next one, so parts never pile up faster than they are stored.
4. **Reading.** The Source-Connector reads part after part. A part is read whole until it is acknowledged and never
   read again after: an empty answer means "not written yet" or "no more parts", and `GET /api/reportSync` tells them
   apart. The session ends when the mapper says `completed` and one more look finds nothing.
5. **Storing.** At the first non-empty part the datapoints of that dataset are replaced (or upserted by `dupl_hash` with
   `upsertRecords`), so a dataset mapped twice is never stored twice.
6. **Cache.** Once the dataset is stored, the Query-Engine is asked to make again the cached queries of its surveys
   ([refresh](cache.html#refresh-when-the-datapoints-change)), with `cacheRefresh.queryEngineUrl` set. A failure is only
   logged: the notification is not failed, the old cache stays.

Details on the mapper side: `backend/docs/streaming-sessions.md` in the Data Model Mapper repository. The mapper must
store its parts somewhere (`sessionLocation.filesystem` or `sessionLocation.mongo` true), otherwise every read is empty
and the session ends with no datapoints.

## The queue

Notifications are processed **one at a time, in arrival order**, whoever sends them (Orion, or the recovery check
below). An error ends that notification only: the next ones go on. This keeps two mappings of the same dataset from
running in parallel and inserting the same rows twice, and keeps the mapper from being flooded.

`GET /api/queue` shows it:

```json
{
  "queue": 3,
  "processing": { "receivedAt": "...", "startedAt": "...", "entities": [ { "id": "...", "url": "https://..." } ] },
  "waiting": [ { "receivedAt": "...", "entities": [ { "id": "...", "url": "https://..." } ] } ]
}
```

At most 20 entities are listed per notification (`moreEntities` counts the rest). The Source connector page of the
frontend shows the same, refreshing every 3 seconds while the queue is not empty.

**Limits.**

- The queue lives in memory. A restart of the Source-Connector loses the notifications still waiting; the recovery
  check at startup finds those datasets again (their entities differ from the stored ones).
- One Source-Connector instance only: two instances would each have their own queue.

## Recovery check (lost notifications)

`verifyLostSubscriptionOrion` reads every entity from Orion (or from `ngsiBrokerUrl` with `useNgsiBroker`), compares
it with the stored copy, and sends a notification to itself for each entity that changed: to its own notification
route (`http://localhost:<sourceConnectorPort, else port>/api/orion/subscribe/…`), with the mapID of
`orion.notificationUrl` (the segment after `/orion/subscribe/`), else `config.mapID`. It runs:

- at startup, if `orion.subscribe` is true;
- every `orion.checkSubscriptionInterval` ms, if set;
- on `PUT /api/query`.

Its notifications go through the same queue. With a very short interval the same dataset can be queued more than once
before the first run has finished: the runs are executed one after the other and each replaces the datapoints of the
dataset, so the data is not duplicated, only the work repeated.

New entities whose attributes match `orion.skippingParams` are not synchronised; entities already stored keep being
updated (to stop them, delete them from the entities collection). A value is the exact text of the attribute, or a
pattern, `"regex:<pattern>"` or a RegExp in `config.js`: `accessUrl: ["regex:/sdmx/2\\.1/dataflow/"]` skips every
Eurostat metadata url (`…/dataflow/ESTAT/<dataset>?…`), also of the datasets added later. An invalid pattern never
matches (a warning in the log). With `orion.idra.enabled` patterns are not needed: see
[one distribution per dataset](#one-distribution-per-dataset-idra).

## One distribution per dataset (Idra)

Only distributions in XML are synchronised (`format` of the entity; the others are skipped). A Eurostat dataset has
two of them, the data (`…/data/<dataset>?format=sdmx_2.1_structured…`) and its metadata
(`…/dataflow/ESTAT/<dataset>?…`), and an Orion entity does not say which dataset it belongs to. Without Idra the
metadata is kept out by `orion.skippingParams`.

With `orion.idra.enabled` the Source-Connector asks Idra, the catalogue that puts the distributions in Orion
(`utils/idraCatalog.js`), which dataset a new distribution belongs to. It reads the whole catalogue
(`GET <baseUrl>/client/cataloguesInfo` for the nodes, then `POST <baseUrl>/client/search` page by page) and links every
distribution to its dataset by url (`downloadURL` / `accessURL`): the id of an Orion entity is not the id of the
distribution in Idra. The dataset is its `identifier` (the same dataset harvested in two nodes is one).

The rule: **the first distribution of a dataset mapped successfully is the one kept**.

| The distribution | What happens |
| --- | --- |
| already stored (found by id or by url) | as without Idra: updated when `byteSize`, `checksum` or `modifiedDate` change |
| new, and another distribution of its dataset is stored | skipped (`…: the dataset <id> is synchronized through <url> (Idra), skipping...`) |
| new, no distribution of its dataset stored yet (the first time) | mapped as without Idra; stored only if the mapping gave datapoints |
| new, Idra cannot tell (unreachable, the url unknown) | the behaviour without Idra, `orion.skippingParams` included |

The first time a dataset arrives, its metadata may be tried before the data (if it comes first): the mapping gives
no datapoints, so it is not stored (`…: no datapoints, not stored (orion.idra.enabled)`) and is tried again only until
the data is stored; from then on it is skipped without being downloaded. So with Idra `orion.skippingParams` can stay
empty; kept, it still avoids that first attempt and protects when Idra cannot tell.

The catalogue is kept for `orion.idra.cacheTtl`; an url not found makes it read again (at most every
`orion.idra.retryAfter`: Idra creates the Orion entities right after harvesting). `orion.idra.enabled: false` (the
default): nothing is asked to Idra, the behaviour is the one before (a mapping without datapoints is stored too).

## Emptying the entities

The collection `entities` keeps each entity already synchronised as it was: a notification maps again only the
entities that changed. `DELETE /api/entities` empties it (logged user + `X-Management-Secret`, the
[management password](authentication.html#management-password); `GET /api/entities` counts them), so that every entity
is mapped again, as a new one:

- at its next notification, or at the next recovery check (startup with `orion.subscribe`,
  `orion.checkSubscriptionInterval`, `PUT /api/query`), which then finds **every** entity changed: all the datasets are
  downloaded and mapped again, one after the other in the queue;
- the datapoints already stored are not deleted: each dataset replaces its own (upsert by `dupl_hash`, or its records
  replaced by url), so nothing is duplicated;
- the entities matching `orion.skippingParams` are then new ones, so they are no longer synchronised.

Refused (409) while notifications are waiting or being processed (`GET /api/queue`): they read and write the
entities. Answer: `{ "deleted": <n> }`; who asked is in the log of the Source-Connector.

## When something goes wrong

| Situation | What happens |
|---|---|
| The mapper refuses the token (401, or 403 from older mappers) during a read | the token is refreshed once and the read repeated |
| The token is refused when the session is started | the token is refreshed and the whole notification retried once |
| A connection reset by the mapper during a read or a feedback | the request is repeated at once (twice at most) |
| The feedback fails | retried 5 times with growing pauses, then the notification fails |
| The mapper does not know the session or does not answer (restarted, session expired) | given up after `dmmSessionLostTimeoutMs` (default 5 min) |
| The session is alive but nothing moves | given up after `dmmNoProgressTimeoutMs` (default 30 min) |
| The session ends with an error | the notification fails with the mapper's error |
| The Source-Connector stops reading | the mapper gives up after `streamFeedbackTimeoutMs` (default 30 min) |

Every one of these requests is in the [status log](status-log.html).

## No token on the notification route

Orion cannot send a Keycloak token (it would expire inside the subscription), so `POST /api/orion/subscribe/:mapID`
(and `POST /api/orion/subscribe`) is **open**, like a webhook, also with authentication enabled. Every other route of
the Source-Connector still requires a token. Keep the Source-Connector port reachable only by Orion and the
frontend's network: anyone who reaches the route can ask for a dataset to be mapped again (the queue serialises such
requests, and an unchanged entity is skipped).
