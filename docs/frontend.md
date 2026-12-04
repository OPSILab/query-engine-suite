---
layout: default
title: Frontend
---

# Frontend

The Angular app of the Data Space. It reads its settings from `assets/config.json` at startup (template:
`frontend/config.template.json`); development notes are in `frontend/local.md`.

## Pages

| Page | Route | Shown to | Purpose |
|---|---|---|---|
| Query engine | `/` | everyone who can open the app | Simple search, Advanced search, SQL, GraphQL |
| Status log | `/status-log` | everyone (credentials hidden from non-administrators) | [Status log](status-log.html) |
| Configuration | `/configuration` | everyone | what can be seen of the Source-Connector configuration, read only (below) |
| Source connector | `/source-connector` | logged users | rebuild, [reset of the APIs](incremental-apis.html#reset) (incremental or not), [backups of the API data](source-connector.html#backups-of-the-api-data), [Orion queue](orion-notifications.html#the-queue) |
| Cache | `/cache` | logged users | [versions, backups, deactivation](cache.html) |

Source connector and Cache are hidden from the menu when nobody is logged in, and their routes are guarded.

**Configuration.** The sources enabled (MinIO, Orion, external APIs), how often the APIs are polled, and every API:
url, method, how it is read (single request, paginated, batch), incremental or not and, if it is, the start date
(`startDateValue`) and the longest window of one request (`maxWindow`; "not applied" without an end date param). It
comes from `GET /api/config` of the Source-Connector, which shows nothing secret: no headers, keys, tokens or bodies;
user and password dropped from the urls and the values of the credential-like query params hidden.

![Configuration](assets/img/configuration.png)

**Links to a search.** `/?key=source&value=<url-encoded value>` opens the Advanced search with that filter filled in
(repeat `key` / `value` for more filters). The search starts when the user presses *Apply query*.

**Filters of the Advanced search.** Value types: *String* (equal), *Number* (min / max), *One of* (comma-separated
values), *Not equal*, *Contains*, *Starts with* (any case), *Date* (a range), *Exists*, *Missing*. *Filters*: *All*
(every filter) or *At least one*; *Same element of* an array (e.g. `data`): its filters on the same element. See
[Other filters](query-engine.html#other-filters-at-least-one-filter-same-element).

**Result of the Advanced search.** With a Query-Engine that offers them, the *Result* pills choose what the search
gives: *Documents* (page by page, with an optional sort: `-dimensions.time, value`, a `-` or `desc` for descending),
or instead a summary of all the documents found: *Count*, *Distinct values* of a field, *Statistics* (group by fields,
also by period of a date field - `created:day`, `:week`, `:month`, `:year`, in the time zone of the browser - measures
such as `avg(value), max(value), stdDev(value), distinct(geo)`, sort and limit), *Fields* (which fields the documents
have, how many and of which types), *Sample* (documents at random), *Pipeline* (a JSON list of MongoDB stages, only
if the Query-Engine allows it). Count, distinct values, statistics and fields are one table; *Unwrap* and *Fields of
the results* are for the documents only. See [Sort and aggregations](query-engine.html#sort-and-aggregations).

**Download.** *Download CSV / JSON*, above the results: the results on screen (with *Load more results*, the pages
loaded so far). JSON: the list of the documents (with `_collection`), or the table of an aggregation. CSV: one row
per document or per row of a table, the nested fields as dotted columns (`dimensions.geo`), arrays of values joined
with `; `; UTF-8 for Excel.

**Notices for the visitors.** `notices` in `config.json`, read when the page is opened (no rebuild):

```json
"notices": {
  "global": [
    { "level": "warning", "text": { "it": "Manutenzione sabato 9-12", "en": "Maintenance on Saturday 9-12" }, "to": "2026-11-22" },
    { "level": "info", "text": "New Eurostat datasets", "link": { "url": "https://example.org/news", "text": "Details" } }
  ],
  "simpleSearch": [], "advancedSearch": [], "sqlQuery": [],
  "graphqlQuery": ["The first GraphQL query of the day may be slow."]
}
```

| Section | Where |
|---|---|
| `global` | a bar under the header, on every page, only when a notice is shown; the visitor can close one (it stays closed in that browser until its text changes) |
| `simpleSearch`, `advancedSearch`, `sqlQuery`, `graphqlQuery` | in the query card, in yellow, after the notices the mode already shows (e.g. the sources not stored in MongoDB); empty: only those |

A notice is a text, or `{ text, level?, from?, to?, link? }`: `text` a string or `{ "en": "…", "it": "…" }` (the
language of the site, else English); `level` `"info"` (blue) or `"warning"` (yellow, default; the global bar only);
`from` / `to` the period it is shown in (`YYYY-MM-DD` or a date and time; a date alone as `to` includes that day);
`link` an http(s) url or `{ url, text }`.

![Notices](assets/img/notices.png)

**Ready searches.** `presetSearches` in `config.json` adds buttons that fill the Advanced search filters:

```json
"presetSearches": [
  { "label": "Regrowth observations", "filters": [ { "key": "source", "value": "https://api.regrowth.example/observations" } ] },
  { "label": "Created in January, with a city", "filters": [
    { "key": "created", "from": "2026-01-01", "to": "2026-02-01" },
    { "key": "city", "exists": true }
  ] },
  { "label": "App downloads (Bulgaria)",
    "filters": [ { "key": "source", "value": "https://api.example.org/analyticsAppDownloads/" } ],
    "fields": { "mode": "narrow", "paths": ["apps.bulgaria"] } }
]
```

A filter is one of the value types of the Advanced search: `{ key, value }` a value (String); `{ key, from, to }` a date
range (Date: from included, to excluded, one bound is enough; `YYYY-MM-DD` or a date and time; UTC unless
`"utc": false`, the time zone of the browser); `{ key, "exists": true }` the field is there, any value (Exists);
`{ key, "exists": false }` it is not (Missing); `{ key, "min", "max" }` a range of numbers (Number); `{ key, "in":
["IT", "FR"] }` (or `"IT, FR"`, One of); `{ key, "not" }` (Not equal); `{ key, "contains" }`, `{ key, "startsWith" }`.

`result`, `match`, `sameElement` (optional): what the button sets besides the filters, as the **Result** and **Filters**
rows: `"result": { "type": "stats", "by": ["created:day"], "measures": ["avg(value)"], "sort": "created:day",
"order": "asc", "limit": 31 }` - `type` `documents` (with `sort`: `"-created, value"` or a list), `count`, `distinct`
(`field`, `sort` `count` / `value`, `limit`), `stats` (`by`, `measures`, `sort`, `order`, `limit`), `fields`
(`documents`, `limit`), `sample` (`size`), `pipeline` (`stages`, a list); `"match": "any"` (at least one filter);
`"sameElement": "data"`. A button without them sets the documents, every filter and no same element; it is green only
while the form has its own.

`fields` (optional): the fields of the results of the button, as the **Fields of the results** row of the
Advanced search - `mode` `select`, `extract` or `narrow`, `paths` a list (or a comma-separated text) of dotted paths;
see [Fields of the results](query-engine.html#fields-of-the-results-select-extract-narrow). A button without `fields`
clears the fields typed before; a button is green only while the filters and the fields are its own, so two buttons
with the same filters and different fields (one country each) are told apart. The tooltip of a button shows its full
name, then one line per filter, then its fields.

**Groups and layout.** `"group": "<name>"` puts a button in a group; a group can also hold its buttons:
`{ "group": "Wisita", "searches": [ { "label": …, "filters": … }, … ] }`. `presetSearchesLayout` (next to
`presetSearches`) decides how they are shown:

| `presetSearchesLayout` | |
|---|---|
| `"buttons"` (default) | one row of buttons, each as wide as its label; the groups are not shown |
| `"cards"` | a card per group, all of the same size, its buttons (all of the same size) one under the other, scrolling past five |
| `"groups"` | a row of group buttons; the buttons of the group clicked appear below them, in a grid |
| `"expand"` | a row of group buttons; the group clicked opens in place, on a row of its own, with its buttons inside |

The groups are in the order of their first button, the buttons without a group in a last one, **Other searches**. The
groups have a color of their own in each theme (`--ds-group` in `styles.scss`, a hue beside the accent of the
theme), the buttons as above; a group holding the button whose filters are
in the form shows it (a dot, or the green border of the card). In the layouts with groups the label of a button too long
for it is cut: the tooltip has it in full.

A user logged in can choose the layout with the four icons at the right of **Ready searches**: the choice is remembered
in that browser (`localStorage`, `qe.presetSearchesLayout`) and applies only while logged in; `presetSearchesLayout` stays
the default (choosing it again forgets the choice, so a later change of `config.json` applies again). Without a login
the icons are not shown and the layout is the one of `config.json`.

## Login modes

| `config.json` | Mode | Behaviour |
|---|---|---|
| `"enableAuthentication": false` | disabled | no login at all, no Login / Logout links; Source connector and Cache are not available |
| `"enableAuthentication": true` | required | the login is needed to open the app; Logout in the bar |
| `"enableAuthentication": true, "authNotRequired": true` | optional | the app opens without logging in, the bar shows **Log in**; after logging in, the pages for logged users appear |

![Not logged in](assets/img/not-logged-in.png)

![Logged in](assets/img/logged-in.png)

These settings change only the frontend. What a backend answers without a token is decided by its own configuration
(see [Authentication](authentication.html#backends-with-authentication-disabled)). For example, with the frontend in
*optional* mode and the Query-Engine requiring a token, a user who did not log in gets 401 from the queries.

**The current user.** By default the frontend asks `{beopenApiBaseUrl}/api/user` (the dashboard it used to live in),
and shows "Could not load the current user" when that fails. A standalone frontend sets `"userFromToken": true`: the
user (e-mail, name) is read from the claims of the access token, with no request.

**The login.** Authorization code flow with PKCE (`angular-auth-oidc-client`), the client id of
`environment.keycloak.client_id`. In Keycloak the client is public, with valid redirect URI
`{dashboardBaseURL}/keycloak-auth/callback`, valid post logout redirect URI `{dashboardBaseURL}` (or `+`) and web origin
the url of the frontend: the browser itself asks Keycloak for the tokens. The tokens are kept in `localStorage` (shared
by the tabs) and the access token is renewed with the refresh token while the app is open; when the Keycloak session
ends, the next page that needs the login goes back to Keycloak. Logout ends the Keycloak session as well.

## `config.json` reference

| Key | Meaning |
|---|---|
| `queryEngineBaseUrl` | base url of the Query-Engine |
| `graphqlUrl` | GraphQL endpoint, when it is not `{queryEngineBaseUrl}/graphql` (e.g. behind a proxy) |
| `sourceConnectorBaseUrl` | base url of the Source-Connector (Source connector page) |
| `beopenApiBaseUrl` | base url of `/api/user`; also used for the Query-Engine when `queryEngineBaseUrl` is missing |
| `dashboardBaseURL` | public url of the frontend: Keycloak redirects back to `{dashboardBaseURL}/keycloak-auth/callback` |
| `enableAuthentication`, `authNotRequired` | login modes, above |
| `userFromToken` | read the user from the token instead of `/api/user` |
| `keycloak.baseURL` | OIDC endpoint of the realm: `https://<host>/auth/realms/<realm>/protocol/openid-connect` (`/auth` only if your Keycloak has that path) |
| `keycloak.issuer` | only when the tokens carry another issuer than the realm url of `baseURL` (Keycloak reached through another host name) |
| `defaultTheme` | `light`, `dark` or `system`, until the user chooses |
| `fontScale` | text size factor (e.g. `1.5`) |
| `collectionLabels` | names shown for the collections, e.g. `{ "api": "Sources", "orion": "Datapoints", "minio": "MinIO" }` |
| `advancedSearchPageSize`, `suggestionsPageSize` | page sizes; never above the limits the Query-Engine announces |
| `presetSearches` | ready Advanced searches, above |
| `statusLogSince` | `{ "errors": "YYYY-MM-DD", "successes": "YYYY-MM-DD" }`: since when each kind of request is collected, shown on the Status log page |

## Credentials typed in the pages

| Field | Page | Kept |
|---|---|---|
| Management password | Source connector (reset), Cache (delete backup) | in the form only, sent with the request |
| Admin token | Cache, when the Query-Engine has authentication disabled | in memory while the Cache page is open; cleared on leaving it |

Neither is stored in the browser.
