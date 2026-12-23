// The client of the LLMs, shared by the AI search of the Query-Engine and the assistant of the guided setup (which
// requires this file: the same code, never two copies).
//
// provider: "openai" (any API compatible with OpenAI's chat completions: OpenAI, Azure OpenAI, Mistral, Ollama, LM
// Studio, vLLM...), "anthropic", or "gemini" (Google AI Studio through its OpenAI compatible API). Each one has a
// default address (PROVIDERS); `url` changes it - so the address is always chosen by whoever configures the server, never
// by a user of the AI search (see api/services/aiSearch.js: SSRF).

const PROVIDERS = {
    openai: { url: "https://api.openai.com/v1" },
    anthropic: { url: "https://api.anthropic.com" },
    gemini: { url: "https://generativelanguage.googleapis.com/v1beta/openai" }
}
const MASK = "***"
const plainObject = value => value !== null && typeof value == "object" && !Array.isArray(value)

const short = (text, size = 240) => {
    const value = String(text || "").replace(/\s+/g, " ").trim()
    return value.length > size ? value.slice(0, size - 1) + "…" : value
}

// A string without the credentials of an address: scheme://user:password@host, user:password@host (Kafka brokers)
function maskString(text) {
    return text
        .replace(/([a-z][a-z0-9+.-]*:\/\/)[^\/\s@]+@/gi, `$1${MASK}@`)
        .replace(/^[^\s\/@:]+:[^\s\/@]+@/, `${MASK}@`)
}

// One answer of the LLM: its text
async function complete(ai, system, messages, { fetch: fetchImpl = globalThis.fetch } = {}) {
    const provider = String(ai?.provider || "")
    if (!PROVIDERS[provider])
        throw new Error(provider ? `unknown provider "${provider}" (openai, anthropic or gemini)` : "the assistant is off: choose its provider")
    if (!ai.model)
        throw new Error("the model is missing")
    const base = String(ai.url || PROVIDERS[provider].url).replace(/\/+$/, "")
    const key = String(ai.apiKey || "")
    const extra = plainObject(ai.options) ? ai.options : {}
    let url, headers, body
    if (provider == "anthropic") {
        url = `${base}/v1/messages`
        headers = { "content-type": "application/json", "anthropic-version": "2023-06-01", ...(key ? { "x-api-key": key } : {}) }
        body = { model: ai.model, max_tokens: Number(ai.maxTokens) || 4096, system, messages, ...extra }
    }
    else {
        url = `${base}/chat/completions`
        headers = { "content-type": "application/json", ...(key ? { authorization: `Bearer ${key}`, ...(/\.azure\.com/i.test(base) ? { "api-key": key } : {}) } : {}) }
        body = { model: ai.model, messages: [{ role: "system", content: system }, ...messages], ...extra }
    }
    const hide = text => key ? String(text).split(key).join(MASK) : String(text)
    let res
    try {
        res = await fetchImpl(url, { method: "POST", headers, body: JSON.stringify(body), signal: AbortSignal.timeout(Number(ai.timeout) || 60000) })
    }
    catch (error) {
        throw new Error(hide(error.name == "TimeoutError" ? `no answer from ${base} in time` : `${base} not reachable: ${error.cause?.message || error.message}`))
    }
    const text = await res.text()
    let data
    try {
        data = JSON.parse(text)
    }
    catch {
        data = null
    }
    if (!res.ok) {
        const message = data?.error?.message || data?.message || text
        throw new Error(hide(`${provider} ${res.status}: ${short(message, 300)}`))
    }
    const answer = provider == "anthropic"
        ? (data?.content || []).filter(part => part.type == "text").map(part => part.text).join("")
        : data?.choices?.[0]?.message?.content
    if (typeof answer != "string")
        throw new Error("the answer has no text")
    return answer
}

module.exports = { PROVIDERS, MASK, plainObject, short, maskString, complete }
