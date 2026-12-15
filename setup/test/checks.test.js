// lib/checks.js: the public key of the realm read from Keycloak, as PEM.
const { test } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")
const checks = require("../lib/checks")

test("pem: the base64 of Keycloak gets its header; a PEM stays as it is", () => {
    const pem = checks.pem(" MIIB" + "A".repeat(70) + " ")
    assert.equal(pem, `-----BEGIN PUBLIC KEY-----\nMIIB${"A".repeat(60)}\n${"A".repeat(10)}\n-----END PUBLIC KEY-----`)
    assert.equal(checks.pem(pem), pem)
    assert.equal(checks.pem(""), "")
})

test("realmKey: from <idmHost>/realms/<realm>; a wrong realm explained", async () => {
    const server = http.createServer((req, res) => req.url == "/auth/realms/demo" ? res.end(JSON.stringify({ public_key: "MIIBkey" })) : (res.statusCode = 404, res.end("{}")))
    await new Promise(resolve => server.listen(0, "127.0.0.1", resolve))
    const idmHost = `http://127.0.0.1:${server.address().port}/auth/`
    try {
        assert.deepEqual(await checks.check("", "realmKey", { idmHost, authRealm: "demo" }), { ok: true, message: "public key of the realm read", value: "-----BEGIN PUBLIC KEY-----\nMIIBkey\n-----END PUBLIC KEY-----" })
        const wrong = await checks.check("", "realmKey", { idmHost, authRealm: "other" })
        assert.equal(wrong.ok, false)
        assert.match(wrong.message, /HTTP 404: is the realm right\?/)
        assert.equal((await checks.check("", "realmKey", {})).message, "Keycloak url missing")
    }
    finally {
        server.close()
    }
})
