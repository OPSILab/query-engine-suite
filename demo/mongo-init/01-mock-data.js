// Mock data of the Query-Engine demo. Run once by the MongoDB image (docker-entrypoint-initdb.d) when the volume is
// empty: `docker compose down -v` and `up` again to start over. Plain JavaScript, for both the legacy `mongo` shell
// (mongo:4.4) and `mongosh`. Same shapes as the Source-Connector writes them:
//   sources     API records (apiConnector): the record + source (url of the API), sourceId (its id), datePolled
//   datapoints  Orion / Eurostat datapoints: source, survey, fromUrl, dimensions, value
//   minio       MinIO files: { json | csv | <the fields of a JSON object / GeoJSON>, record, name }
//   keys / values / entries   the suggestions of the Advanced search (what the Source-Connector indexes)
// Every value is computed (no randomness): the ready searches of the frontend find the same results every time.

var demo = db.getSiblingDB("QueryEngineDemo");

var OBS = "https://api.demo.example/v1/observations";
var REQ = "https://api.demo.example/v1/requests";
var DL = "https://api.demo.example/v1/appDownloads";
var BK = "https://api.demo.example/v1/bookings";
var POLLED = "2026-12-01T03:00:00.000Z";

function pad(n) { return (n < 10 ? "0" : "") + n; }
function round1(x) { return Math.round(x * 10) / 10; }
// a number from 0 to 1, always the same for the same seed
function wave(seed) { var x = Math.sin(seed * 12.9898) * 43758.5453; return x - Math.floor(x); }

// ---------------------------------------------------------------- sources: weather observations (one per station per day)
var stations = [
  { id: "S01", city: "Roma", country: "IT", model: "WX-200 Pro", base: 16 },
  { id: "S02", city: "Milano", country: "IT", model: "WX-100", base: 11 },
  { id: "S03", city: "Trento", country: "IT", model: "WX-200 Pro", base: 7 },
  { id: "S04", city: "Sofia", country: "BG", model: "AirSense Lite", base: 6 },
  { id: "S05", city: "Plovdiv", country: "BG", model: "AirSense Pro", base: 9 },
  { id: "S06", city: "Sarajevo", country: "BA", model: "WX-100", base: 5 },
  { id: "S07", city: "Mostar", country: "BA", model: "AirSense Lite", base: 12 },
  { id: "S08", city: "Helsinki", country: "FI", model: "WX-200 Pro", base: -1 }
];
var observations = [];
for (var day = 1; day <= 30; day++) {
  stations.forEach(function (s, i) {
    var seed = day * 10 + i;
    var hour = 6 + i;
    // most dates in UTC (Z), Sarajevo's with the local offset: the date filters read both
    var created = "2026-11-" + pad(day) + "T" + pad(hour) + ":00:00" + (s.id == "S06" ? "+01:00" : "Z");
    // a warm spell in Rome and Mostar in the first week (temperatures from 25 to 32)
    var warm = (s.id == "S01" || s.id == "S07") && day <= 7 ? 14 : 0;
    var r = wave(seed);
    var status = r < 0.06 ? "error" : r < 0.16 ? "warning" : "ok";
    var doc = {
      sourceId: "obs-" + s.id + "-" + pad(day),
      sensor: { id: s.id, model: s.model, name: "Station " + s.city },
      city: s.city,
      country: s.country,
      created: created,
      temperature: round1(s.base + warm - day * 0.15 + (wave(seed + 0.5) - 0.5) * 6),
      status: status,
      tags: s.model.indexOf("Pro") >= 0 ? ["outdoor", "calibrated"] : ["outdoor"],
      datePolled: POLLED,
      source: OBS
    };
    // no humidity sensor in Mostar, and in Helsinki on the even days: the Exists / Missing filters
    if (!(s.id == "S07" || (s.id == "S08" && day % 2 == 0)))
      doc.humidity = Math.round(45 + wave(seed + 0.25) * 50);
    if (status == "error")
      doc.error = { code: "E" + (100 + Math.round(r * 1000)), message: "sensor timeout" };
    observations.push(doc);
  });
}

// ---------------------------------------------------------------- sources: request logs, each with a data array
// Built for the "same element" option: in some documents one element of data is { status: "error", code: 500 }, in
// others "error" and 500 are in two different elements (an error 503 and a warning 500).
var services = ["booking", "maps", "payments", "auth"];
var requests = [];
for (var d = 16; d <= 25; d++) {
  services.forEach(function (service, j) {
    var n = requests.length;
    var data = [];
    var count = 3 + (n % 4);
    for (var k = 0; k < count; k++) {
      var code = 200, status = "ok";
      if (n % 4 == 0 && k == 1) { status = "error"; code = 500; }
      if (n % 4 == 1 && k == 0) { status = "error"; code = 503; }
      if (n % 4 == 1 && k == 2) { status = "warning"; code = 500; }
      if (n % 4 == 2 && k == 1) { status = "error"; code = 404; }
      data.push({
        endpoint: "/" + service + "/" + ["list", "detail", "search", "update", "export", "health"][k],
        status: status,
        code: code,
        durationMs: Math.round(40 + wave(n * 7 + k) * 900),
        // BSON dates here (the observations have text dates): the date filters read both
        created: new Date(Date.UTC(2026, 10, d, 8 + k * 3, 15 * j, 0))
      });
    }
    requests.push({
      sourceId: "req-" + service + "-" + d,
      service: service,
      date: "2026-11-" + pad(d),
      environment: j % 2 == 0 ? "production" : "staging",
      data: data,
      datePolled: POLLED,
      source: REQ
    });
  });
}

// ---------------------------------------------------------------- sources: app downloads per country (nested objects)
var downloads = [];
for (var m = 0; m < 12; m++) {
  var month = m == 0 ? "2025-12" : "2026-" + pad(m);
  var apps = {
    italy: { android: 1200 + m * 85, ios: 900 + m * 60 },
    bulgaria: { android: 400 + m * 30, ios: 150 + m * 12 },
    bosnia: { android: 300 + m * 25, ios: 90 + m * 8 }
  };
  downloads.push({
    month: month,
    // the first day of the month as a date (month is only "YYYY-MM"): the statistics by month and by year
    date: month + "-01",
    apps: apps,
    totals: {
      android: apps.italy.android + apps.bulgaria.android + apps.bosnia.android,
      ios: apps.italy.ios + apps.bulgaria.ios + apps.bosnia.ios
    },
    datePolled: POLLED,
    source: DL
  });
}

// ---------------------------------------------------------------- sources: bookings of an incremental API (from / to)
var properties = ["Agriturismo Le Querce", "Rifugio Val di Sole", "Guesthouse Rila", "Han Mostar"];
var bookings = [];
for (var b = 0; b < 28; b++) {
  var week = Math.floor(b / 7);
  var checkIn = new Date(Date.UTC(2026, 10, 1 + week * 7 + (b % 7)));
  bookings.push({
    sourceId: "BK-" + (1001 + b),
    guest: { country: ["IT", "DE", "BG", "FI", "BA"][b % 5], adults: 1 + (b % 3) },
    booking: {
      property: properties[b % 4],
      nights: 1 + (b % 5),
      price: 60 + (b % 4) * 35 + (b % 5) * 10,
      checkIn: checkIn.toISOString().slice(0, 10)
    },
    // the window of the request that returned the record, added by the Source-Connector (incrementalParams)
    from: new Date(Date.UTC(2026, 10, 1 + week * 7)).toISOString().slice(0, 10),
    to: new Date(Date.UTC(2026, 10, 8 + week * 7)).toISOString().slice(0, 10),
    datePolled: new Date(Date.UTC(2026, 10, 8 + week * 7, 3)).toISOString(),
    source: BK
  });
}

// ---------------------------------------------------------------- datapoints: Eurostat (Orion), nights spent by country
var countries = [
  { geo: "IT", dom: 18000000, for: 15000000 },
  { geo: "BG", dom: 1300000, for: 1600000 },
  { geo: "BA", dom: 250000, for: 420000 },
  { geo: "FI", dom: 1500000, for: 600000 }
];
// summer peak: a factor for each month (January = 0)
var season = [0.55, 0.6, 0.7, 0.8, 0.95, 1.25, 1.6, 1.75, 1.2, 0.85, 0.6, 0.65];
var datapoints = [];
var NIM = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/tour_occ_nim";
countries.forEach(function (c) {
  for (var t = 0; t < 12; t++) {
    var time = t == 0 ? "2024-12" : "2025-" + pad(t);
    var factor = season[t == 0 ? 11 : t - 1];
    ["DOM", "FOR"].forEach(function (resid) {
      datapoints.push({
        source: "eurostat",
        survey: "tour_occ_nim",
        surveyName: "Nights spent at tourist accommodation establishments - monthly data",
        region: "EU",
        fromUrl: NIM,
        timestamp: "2026-11-30T02:00:00.000Z",
        dimensions: { freq: "M", c_resid: resid, unit: "NR", nace_r2: "I551-I553", geo: c.geo, time: time },
        value: Math.round((resid == "DOM" ? c.dom : c.for) * factor)
      });
    });
  }
  datapoints.push({
    source: "eurostat",
    survey: "tour_cap_nat",
    surveyName: "Number of establishments, bedrooms and bed-places",
    region: "EU",
    fromUrl: "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/tour_cap_nat",
    timestamp: "2026-11-30T02:00:00.000Z",
    dimensions: { freq: "A", accommod: "BEDPL", unit: "NR", nace_r2: "I551-I553", geo: c.geo, time: "2025" },
    value: Math.round(c.dom / 7)
  });
});

// ---------------------------------------------------------------- minio: four files of the public-data bucket
function file(name, size, content) {
  var record = {
    name: name, bucketName: "public-data", etag: "demo-" + name.length + "-" + size,
    lastModified: new Date(Date.UTC(2026, 10, 20, 10)), size: size, insertedBy: "demo@example.org"
  };
  var doc = { record: record, name: name };
  for (var k in content) doc[k] = content[k];
  return doc;
}
var minio = [
  file("demo/stations.csv", 412, {
    csv: stations.map(function (s) {
      return { station: s.id, city: s.city, country: s.country, model: s.model, installed: "2024-0" + (1 + (s.id.charCodeAt(2) % 9)) + "-15", active: s.id == "S06" ? "false" : "true" };
    })
  }),
  file("demo/events.json", 980, {
    json: [
      { event: "Truffle fair", city: "Trento", date: "2026-11-14", attendees: 1200, tags: ["food", "fair"] },
      { event: "Rose festival", city: "Plovdiv", date: "2026-06-06", attendees: 5400, tags: ["festival"] },
      { event: "Old bridge diving", city: "Mostar", date: "2026-07-26", attendees: 8000, tags: ["sport", "festival"] },
      { event: "Christmas market", city: "Milano", date: "2026-12-05", attendees: 15000, tags: ["market", "food"] },
      { event: "Film festival", city: "Sarajevo", date: "2026-08-14", attendees: 100000, tags: ["festival", "film"] }
    ]
  }),
  file("demo/trails.geojson", 1530, {
    type: "FeatureCollection",
    features: [
      { type: "Feature", properties: { name: "Sentiero dei Larici", region: "Trentino", difficulty: "easy", lengthKm: 6.5 }, geometry: { type: "LineString", coordinates: [[10.71, 46.31], [10.74, 46.33], [10.77, 46.34]] } },
      { type: "Feature", properties: { name: "Seven Rila Lakes", region: "Rila", difficulty: "medium", lengthKm: 12 }, geometry: { type: "LineString", coordinates: [[23.31, 42.2], [23.32, 42.22]] } },
      { type: "Feature", properties: { name: "Blagaj Tekke", region: "Herzegovina", difficulty: "easy", lengthKm: 3 }, geometry: { type: "Point", coordinates: [17.9, 43.26] } },
      { type: "Feature", properties: { name: "Nuuksio loop", region: "Uusimaa", difficulty: "hard", lengthKm: 18.4 }, geometry: { type: "LineString", coordinates: [[24.51, 60.29], [24.55, 60.31]] } }
    ]
  }),
  file("demo/project.json", 260, {
    project: "SMARTERA demo", version: 2, owner: { team: "Data Space", contact: "demo@example.org" }, languages: ["it", "en", "bg"]
  })
];

// ---------------------------------------------------------------- suggestions: keys / values / entries
// As the Source-Connector indexes them (utils/common.js entryPairs, utils/entriesStore.js): dotted keys through
// objects and arrays of objects, each value of an array of scalars on its own, values as text.
var keyMap = {}, valueMap = {}, entryMap = {};
function isPlain(v) { return v !== null && typeof v == "object" && !Array.isArray(v) && !(v instanceof Date); }
function isScalar(v) { return v === null || typeof v != "object" || v instanceof Date; }
function text(v) { return typeof v == "string" ? v : v instanceof Date ? JSON.stringify(v.toISOString()) : JSON.stringify(v); }
function pairs(key, value, depth, out) {
  if (Array.isArray(value) && value.length && value.every(isScalar))
    value.forEach(function (item) { out.push([key, item]); });
  else if (depth < 8 && isPlain(value) && Object.keys(value).length)
    for (var k in value) pairs(key + "." + k, value[k], depth + 1, out);
  else if (depth < 8 && Array.isArray(value) && value.length && value.every(isPlain))
    value.forEach(function (item) { for (var k in item) pairs(key + "." + k, item[k], depth + 1, out); });
  else out.push([key, value]);
  return out;
}
function add(map, id, doc, connector, format) {
  var row = map[id] || (map[id] = doc);
  row.visibility = ["public-data"];
  row.connectors = row.connectors || [];
  row.formats = row.formats || [];
  if (row.connectors.indexOf(connector) < 0) row.connectors.push(connector);
  if (row.formats.indexOf(format) < 0) row.formats.push(format);
}
function index(obj, connector, format) {
  for (var field in obj) {
    if (field == "_id") continue;
    pairs(field, obj[field], 0, []).forEach(function (p) {
      if (p[1] === undefined) return;
      var value = text(p[1]);
      add(keyMap, p[0], { key: p[0] }, connector, format);
      add(valueMap, value, { value: value }, connector, format);
      add(entryMap, p[0] + "\u0000" + value, { key: p[0], value: value }, connector, format);
    });
  }
}
observations.concat(requests, downloads, bookings).forEach(function (doc) { index(doc, "api", "object"); });
datapoints.forEach(function (doc) { index(doc, "orion", "object"); });
minio.forEach(function (doc) {
  if (doc.csv) doc.csv.forEach(function (row) { index(row, "minio", "csv"); });
  else if (doc.json) doc.json.forEach(function (row) { index(row, "minio", "json"); });
  else if (doc.features) {
    doc.features.forEach(function (f) { index(f.properties, "minio", "geojson"); });
    index({ name: doc.name }, "minio", "object");
  }
  else index(doc, "minio", "object");
});
function values(map) { return Object.keys(map).map(function (k) { return map[k]; }); }

// ---------------------------------------------------------------- write
demo.getCollection("sources").insertMany(observations.concat(requests, downloads, bookings));
demo.getCollection("datapoints").insertMany(datapoints);
demo.getCollection("minio").insertMany(minio);
demo.getCollection("keys").insertMany(values(keyMap));
demo.getCollection("values").insertMany(values(valueMap));
demo.getCollection("entries").insertMany(values(entryMap));

demo.getCollection("sources").createIndex({ source: 1 });
demo.getCollection("datapoints").createIndex({ survey: 1 });
demo.getCollection("keys").createIndex({ connectors: 1, key: 1 });
demo.getCollection("values").createIndex({ connectors: 1, value: 1 });
demo.getCollection("entries").createIndex({ connectors: 1, key: 1, value: 1 });

print("Query-Engine demo: " + demo.getCollection("sources").countDocuments({}) + " sources, " + demo.getCollection("datapoints").countDocuments({}) +
  " datapoints, " + demo.getCollection("minio").countDocuments({}) + " files, " + demo.getCollection("keys").countDocuments({}) + " keys");
