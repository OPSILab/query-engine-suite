// Parquet files of MinIO for the Simple search (utils/parquetFiles.js, minioConnector.getObject): an array of rows.
// The files of test/fixtures/parquet were written by pyarrow (snappy, zstd).
const { load } = require("./helpers/env")
const { test, describe, before } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")
const { Readable } = require("stream")

const FIXTURES = path.join(__dirname, "fixtures", "parquet")
const files = {}
let minio

before(() => {
    require("minio").Client.prototype.getObject = function (bucket, name, callback) {
        const content = files[name]
        if (content === undefined)
            return callback(new Error("NoSuchKey"))
        const chunks = []
        for (let i = 0; i < content.length; i += 300)
            chunks.push(content.subarray(i, i + 300))
        callback(null, Readable.from(chunks))
    }
    minio = load("inputConnectors/minioConnector.js")
})

describe("Parquet files", () => {
    test("getObject: the rows of a .parquet file (snappy, zstd); a broken one: an error", async () => {
        for (const name of ["readings.snappy.parquet", "readings.zstd.parquet"]) {
            files[name] = fs.readFileSync(path.join(FIXTURES, name))
            const rows = await minio.getObject("bucket", name, "parquet")
            assert.deepEqual(rows.map(r => [r.id, r.sensor, r.city, r.big]), [[1, "S1", "Rome", "9007199254740993"], [2, "S2", "Sofia", 7], [3, "S3", null, 8]])
            assert.ok(rows[0].at instanceof Date)
            // what the Simple search compares
            assert.ok(JSON.stringify(rows).includes("Sofia"))
        }
        files["broken.parquet"] = Buffer.from("not parquet")
        await assert.rejects(minio.getObject("bucket", "broken.parquet", "parquet"))
    })
})
