// lib/configFile.js: the values of a config.js read without running it, and changed keeping the rest of the text.
const { test, describe } = require("node:test")
const assert = require("node:assert/strict")
const cf = require("../lib/configFile")

const TEXT = `const secrets = require("./secrets.js")
// the configuration
module.exports = {
  mongo: secrets.mongo, // the url
  port: 3000,
  minioConfig: {
    endPoint: 'play.min.io', // a comment
    port: 9000
  },
  pollInterval: 1000 * 60 * 60,
  negative: -1,
  empty: {},
  comments: {
    // only a comment
  },
  sourceConnectors: {
    apiConnector: true,
    kafkaConnector: false      // the Kafka topics
  },
  apiUrls: [{ name: "A", condition: (response) => (response.data.length > 0) }],
  "quoted-key": "x",
  pattern: /a+/,
  template: \`plain\`
}
`

describe("readValues", () => {
    test("literals as values, the rest as { $computed: source }", () => {
        const { editable, values } = cf.readValues(TEXT)
        assert.equal(editable, true)
        assert.deepEqual(values.mongo, { $computed: "secrets.mongo" })
        assert.deepEqual([values.port, values.pollInterval, values.negative, values.minioConfig.endPoint], [3000, 3600000, -1, "play.min.io"])
        assert.deepEqual(values.apiUrls[0].condition, { $computed: "(response) => (response.data.length > 0)" })
        assert.deepEqual([values["quoted-key"], values.pattern, values.template], ["x", { $computed: "/a+/" }, "plain"])
    })

    test("module.exports = require(...): where it points; a variable; something else: not editable", () => {
        assert.deepEqual(cf.readValues('module.exports = require("../common/config.js");\n'), { editable: false, redirect: "../common/config.js" })
        assert.deepEqual(cf.readValues("const config = { a: 1 }\nmodule.exports = config\n").values, { a: 1 })
        assert.equal(cf.readValues("module.exports = build()\n").editable, false)
        assert.match(cf.readValues("module.exports = {").reason, /not valid JavaScript/)
    })
})

describe("setValue / setValues", () => {
    test("only the value replaced: comments, functions, computed values and the other lines as they were", () => {
        const text = cf.setValues(TEXT, [{ path: ["port"], value: 3100 }, { path: ["minioConfig", "port"], value: 9001 }])
        assert.equal(text, TEXT.replace("port: 3000", "port: 3100").replace("port: 9000", "port: 9001"))
    })

    test("a property added after the last one (comma, comment of the line kept with its property), objects created on the way", () => {
        const text = cf.setValues(TEXT, [
            { path: ["sourceConnectors", "sqlConnector"], value: true },
            { path: ["minioConfig", "useSSL"], value: false },
            { path: ["empty", "a"], value: "b" },
            { path: ["comments", "x"], value: 1 },
            { path: ["authConfig", "adminRoles"], value: ["admin", "data-steward"] }
        ])
        assert.match(text, /kafkaConnector: false,      \/\/ the Kafka topics\n    sqlConnector: true\n  }/)
        assert.match(text, /port: 9000,\n    useSSL: false\n  }/)
        assert.match(text, /empty: \{\n    a: "b"\n  \}/)
        assert.match(text, /comments: \{\n    x: 1,\n    \/\/ only a comment/)
        assert.match(text, /template: `plain`,\n  authConfig: \{\n    adminRoles: \["admin", "data-steward"\]\n  \}\n\}/)
        assert.equal(cf.readValues(text).values.authConfig.adminRoles[1], "data-steward")
        assert.deepEqual(cf.readValues(text).values.mongo, { $computed: "secrets.mongo" })
    })

    test("a list rewritten keeps the functions of its entries; a computed value replaced only when asked", () => {
        const { values } = cf.readValues(TEXT)
        const text = cf.setValues(TEXT, [
            { path: ["apiUrls"], value: [...values.apiUrls, { name: "B", url: "http://b", incrementalParams: { maxWindow: 86400000 } }] },
            { path: ["mongo"], value: "mongodb://localhost:27017/qes" }
        ])
        assert.match(text, /condition: \(response\) => \(response\.data\.length > 0\)/)
        assert.match(text, /mongo: "mongodb:\/\/localhost:27017\/qes", \/\/ the url/)
        const read = cf.readValues(text).values
        assert.deepEqual(read.apiUrls.map(a => a.name), ["A", "B"])
        assert.equal(read.apiUrls[1].incrementalParams.maxWindow, 86400000)
    })

    test("serialize: identifiers unquoted, strings in double quotes, short lists on one line", () => {
        assert.equal(cf.serialize({ a: 1, "b-c": "x", list: [1, 2], nested: { ok: true }, none: undefined }, ""),
            '{\n  a: 1,\n  "b-c": "x",\n  list: [1, 2],\n  nested: {\n    ok: true\n  }\n}')
    })

    test("JSON: the same indentation, the values changed or removed", () => {
        const json = '{\n    "a": 1,\n    "b": { "c": 2 }\n}\n'
        assert.equal(cf.setJsonValues(json, [{ path: ["b", "c"], value: 3 }, { path: ["d", "e"], value: true }, { path: ["a"], value: undefined }]),
            '{\n    "b": {\n        "c": 3\n    },\n    "d": {\n        "e": true\n    }\n}\n')
    })
})
