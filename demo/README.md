# Query-Engine demo

The Advanced search with mock data: MongoDB, Query-Engine and frontend only, no Source-Connector, MinIO, Orion,
PostgreSQL or Keycloak. Each **ready search** (the buttons of the Advanced search) shows one feature of the MongoDB queries.

```bash
cd demo
docker compose up -d --build      # first time: builds the images and loads the mock data
# open http://localhost:4400
docker compose down               # stops it, keeps the data
docker compose down -v            # stops it and deletes the data: the next "up" loads the mock data again
```

**Ready images, without the repo.** The CI (`.github/workflows/build-demo.yml`) publishes the demo on Docker Hub at
every change of the demo, the Query-Engine or the frontend on `master`: only `docker-compose.hub.yml` is needed (it
can be downloaded alone), the mock data and the configuration are inside the images.

```bash
docker compose -f docker-compose.hub.yml up -d     # open http://localhost:4400
docker compose -f docker-compose.hub.yml pull      # the latest images (then up -d again)
docker compose -f docker-compose.hub.yml down -v   # stops it and deletes the data
```

| Image (tags `latest`, `sha-<commit>`) | Built from |
|---|---|
| `engineeringopsilab/query-engine-suite-demo-mongo` | `mongo:4.4` + `mongo-init/` (`images/mongo.Dockerfile`) |
| `engineeringopsilab/query-engine-suite-demo-query-engine` | `../Query-Engine` + `query-engine/config.js` (`images/query-engine.Dockerfile`) |
| `engineeringopsilab/query-engine-suite-demo-frontend` | `../frontend` (`BASE_HREF=/`) + `frontend/config.json`, `frontend/query-examples.json` (`images/frontend.Dockerfile`) |

Before pushing, the CI starts the demo from the new images and checks it (the 320 API documents, `GET
/api/collections`, the page and its `config.json`). The two compose files use the same ports: one at a time. With
`docker-compose.hub.yml` the configuration is the one of the images: to change it, use `docker-compose.yml`, or the
variables below.

**Behind a reverse proxy (a demo on a server).** The urls of a deployment stay out of the repository: in a `.env` next
to `docker-compose.hub.yml` (`.env` is in `.gitignore`; copy `.env.example`):

```bash
DEMO_CONFIG_OVERRIDES='{"dashboardBaseURL": "https://example.org/query-engine-frontend-demo", "queryEngineBaseUrl": "https://example.org/query-engine-demo", "beopenApiBaseUrl": "https://example.org/query-engine-demo"}'
DEMO_BASE_HREF=/query-engine-frontend-demo/
```

`DEMO_CONFIG_OVERRIDES`, a JSON object between single quotes, is merged into the `config.json` of the image at every
start of the frontend container (only the keys given; the rest, e.g. the ready searches, stays the one of the image).
`DEMO_BASE_HREF` is the path the reverse proxy publishes the frontend at (it strips it before forwarding to 4400): the
image, built for `/`, serves it without being built again. `docker compose -f docker-compose.hub.yml up -d` after a
change of the `.env` applies it; its log says what was changed (`40-runtime-config: …`). Both come from
`frontend/docker/40-runtime-config.sh`, in every image of the frontend (variables `CONFIG_OVERRIDES` and `BASE_HREF`).

| Folder / file | |
|---|---|
| `docker-compose.yml` | `mongo` (mongo:4.4, volume `mongo-data`), `query-engine` and `frontend`, both built from this repo (`../Query-Engine`, `../frontend`) |
| `docker-compose.hub.yml` | the same three services from the images on Docker Hub (above), nothing mounted |
| `images/` | the Dockerfiles of those images |
| `.env.example` | the settings of a deployment behind a reverse proxy, for `docker-compose.hub.yml` (copied as `.env`, never committed) |
| `mongo-init/01-mock-data.js` | the mock data, loaded by the MongoDB image the first time (empty volume) into the `QueryEngineDemo` database |
| `query-engine/config.js` | the Query-Engine configuration, mounted on `/app/config.js`: no login, aggregation pipelines allowed, the three collections searched by default |
| `frontend/config.json` | the frontend configuration, mounted: the ready searches (`presetSearches`), no login, notices |
| `frontend/query-examples.json` | examples of the GraphQL editor on the demo data |

Ports (localhost only): **4400** frontend, **3401** Query-Engine, **27417** MongoDB (Compass / mongosh:
`mongodb://localhost:27417/QueryEngineDemo`). Changing the Query-Engine port: also `queryEngineBaseUrl` and
`beopenApiBaseUrl` in `frontend/config.json`. `config.json` and `query-examples.json` are read when the page is opened:
edit them and reload, no rebuild. The mock data is reloaded only with `down -v`.

## The mock data

| Collection | Documents | Content |
|---|---|---|
| `sources` (Sources) | 240 | weather observations of 8 stations, one a day in November 2026 (`source` …/v1/observations): `city`, `country`, `sensor.{id, model, name}`, `created` (text, `Z`, or `+01:00` for Sarajevo), `temperature`, `humidity` (missing for Mostar and half of Helsinki), `status` ok / warning / error, `error` object on the errors, `tags` |
| | 40 | request logs (…/v1/requests), each with a `data` array of calls: `endpoint`, `status`, `code`, `durationMs`, `created` (BSON date). In 10 documents a call is `error` + `500`; in 10 others `error` (503) and `500` (warning) are in two different calls |
| | 12 | app downloads per month (…/v1/appDownloads), December 2025 … November 2026: `month` (`2026-01`), `date` (its first day, `2026-01-01`: the statistics by month and year), `apps.italy` / `apps.bulgaria` / `apps.bosnia` `.{android, ios}`, `totals` |
| | 28 | bookings of an incremental API (…/v1/bookings): `booking.{property, nights, price, checkIn}`, `guest`, and `from` / `to`, the window of the request (in `config.js` the API is declared incremental with these params) |
| `datapoints` (Datapoints) | 100 | Eurostat-like datapoints: `tour_occ_nim` (nights, IT / BG / BA / FI, 2024-12 … 2025-11, domestic and foreign, `dimensions.{geo, time, c_resid, …}`, `value`) and `tour_cap_nat` |
| `minio` (MinIO) | 4 | files of the `public-data` bucket: `stations.csv` (rows in `csv`), `events.json` (rows in `json`), `trails.geojson` (`features`), `project.json` (an object) |
| `keys`, `values`, `entries` | | the suggestions of the Advanced search fields, as the Source-Connector would index them |

All values are computed, not random: every ready search finds the same results each time (except *Sample*).

## The ready searches

Click a group, then a button: it fills the form (filters, result, options), then press **Apply query**. The tooltip of a
button lists its filters. Expected results in the last column.

| Group | Button | Shows | Results |
|---|---|---|---|
| 1. Filters | String: observations | equal value | 240 (50 per page) |
| | Number: 25–35 °C | `$gte` / `$lte` on numbers | 13 (warm spell in Rome and Mostar) |
| | Number: from 30 °C | only a minimum (`$gte`) | 4 |
| | Number: up to −5 °C | only a maximum (`$lte`), negative | 7 (Helsinki) |
| | One of: Sofia, Plovdiv | `$in` | 60 |
| | One of: codes 404, 503 | `$in` with numbers (the text and the number), through the `data` array | 20 |
| | Not equal: status ≠ ok | `$ne` | 37 |
| | Not equal: nights ≠ 1 | `$nin` of the text and the number, on the bookings (without the `source` filter the documents without the field match too: 418) | 22 |
| | Contains: model "pro" | `$regex`, any case | 120 (WX-200 Pro, AirSense Pro) |
| | Starts with: 2025-0… | `^` regex, on the datapoints | 18 (Italy, January–September) |
| | Date: 16 Nov (UTC) | date range on text dates (`Z` and `+01:00`) | 8 |
| | Date in array: 20 Nov | date range on BSON dates inside `data` | 4 |
| | Date: before 3 Nov (local time) | only an end, in the time zone of the browser (`"utc": false`) | 16 (1 and 2 November, any European time zone) |
| | Exists: error | `$exists: true` | 14 |
| | Missing: humidity | `$exists: false` | 45 |
| 2. Filter options | Any: error or Helsinki | `match: "any"` | 42 |
| | All: error and Helsinki | the same filters, default `all` | 2 |
| | Any: 1 Nov or error | `match: "any"` with a date and an Exists filter | 22 (8 of 1 November, 14 errors) |
| | Same element: error 500 | `sameElement: "data"` (`$elemMatch`) | 10 |
| | Any element: error, 500 | the same filters without it | 20 (also error 503 + warning 500) |
| | Same element: stats | `sameElement` in an aggregation: `stats` by `service` | 1 group: `booking` 10 |
| 3. Fields of the results | Select: apps.italy | `?select=month,apps.italy` | 12, only those fields |
| | Extract: apps.bulgaria | `?extract=` | 12 `{ android, ios, extractedFrom, onTopLevel }` |
| | Narrow: apps.bosnia | `?narrow=` | 12, `apps` with only `bosnia`, the rest as it is |
| | Extract: incremental API | `onTopLevel` with `from` / `to` of the request | 28 |
| 4. Sort and aggregations | Sort: warmest first | `sort: -temperature, city` | 240, Rome 32.1 °C first |
| | Count: per collection | `count` | api 320, orion 100, minio 0 |
| | Count: date in array | an exact date filter in an aggregation, inside `data` | api 4 |
| | Count: index in path (warning) | a date filter on `data.0.created`: applied on a wider range, warning `DATE_FILTER_APPROXIMATE` | api 4, with the warning |
| | Distinct: countries | `distinct` on `dimensions.geo` | BA, BG, FI, IT (24 each) |
| | Distinct: codes in data | `distinct` through an array | 200, 404, 500, 503 with their counts |
| | Distinct: tags | `distinct` on an array of values | outdoor 240, calibrated 120 |
| | Stats: nights by country | `stats` by two fields, `sum` / `avg` / `max` | 8 groups, IT DOM first |
| | Stats: temperature by day | `stats` by `created:day` | 30 days, average / min / max |
| | Stats: city and week | `created:week`, `stdDev`, `distinct(status)` | city × ISO week |
| | Stats: downloads by month | `date:month` | 12 months, 2025-12 (Android 1900, iOS 1140) … 2026-11 (3440, 2020) |
| | Stats: downloads by year | `date:year`, `sum` / `avg` | 2025: 1 month, Android 1900; 2026: 11 months, Android 30140, average iOS 1620 |
| | Fields: request logs | `fields` | the paths of the documents with counts and types |
| | Sample: 5 at random | `sample` | 5, different each time |
| | Pipeline: $bucket | `pipeline`: temperature bands | 5 bands with the cities |
| | Pipeline: $unwind | `pipeline`: calls per endpoint, average time, errors | 10 slowest endpoints |
| | Pipeline: $out (refused) | a stage that writes: not allowed | error 400, with the stages allowed |
| 5. Other collections | Datapoints: Italy | the Orion collection, sorted by period | 24 |
| | MinIO: GeoJSON files | a MinIO file by a top-level field | 1 (`trails.geojson`) |
| | MinIO: all files | `record.bucketName` | 4 |

## By hand (the buttons can't set these)

- **File type** (pills CSV / JSON / GeoJSON): the fields inside the rows of the MinIO files. CSV: `model` = `WX-100` or
  `active` = `false` (`stations.csv`: CSV values are text, a number or true / false typed finds them too); JSON: `event` = `Truffle fair` (`events.json`; JSON also searches the top-level fields of every
  document); GeoJSON: `difficulty` = `easy` (`trails.geojson`).
- **Unwrap**: *String: observations* → no; *Same element: error 500*, then **Unwrap arrays** with level `data`: one
  row per call, with the fields of the document as `../`.
- **Collections** (Search in): uncheck Sources to search only datapoints and files.
- **Suggestions**: type in a key field (`da…` → `data.code`, `data.status`, …) or a value.
- **GraphQL**: the *Demo - …* examples of the editor (`sources`, `sourcesCount` on the demo data).

## Not in the demo

- **Simple search**: it searches live sources (APIs, MinIO, Orion), none here: no results.
- **Query SQL**: no PostgreSQL. The Query-Engine logs one `PostgreSQL connection error` at startup: expected.
- **GraphQL `datapoints` / `surveys`**: they need the `dimensions` collection of the Source-Connector; `sources` works.
- **Configuration** page: it reads the Source-Connector. **Source connector** and **Cache** pages: logged users only.
- **Login, visibility, layout choice per user**: authentication is disabled (`disableAuth`, `enableAuthentication:
  false`), every document is visible and the layout of the ready searches is the one of `config.json`
  (`presetSearchesLayout: "groups"`).
