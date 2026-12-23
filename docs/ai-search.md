---
layout: default
title: AI search
---

# AI search

Optional, off by default. A fifth mode of the search page, **AI search**: the user writes what he looks for in words
(*the Italian values above 10, newest first*) and an LLM proposes the search - an Advanced search, a Simple search, a
SQL query or a GraphQL query - that the user checks and runs. It translates a request into the language of the
Query-Engine; it does not run anything and it does not read any data.

## How it works

1. The user writes the request in the panel. The conversation stays in the page; **New conversation** starts again.
2. The Query-Engine (`POST /api/ai/search`) tells the LLM: the **names of the fields** the user can see in the
   collections of **Search in** (the keys of the suggestions, with the visibility of the user: his private files, the
   shared ones, the public data), and how the four searches work. **No value, no document, no result is sent.**
3. The LLM answers with a short reply and a proposal. The Query-Engine checks the proposal (below) and sends it to the
   page, which shows it in words (the filters as the *Ready searches* show them, or the SQL / GraphQL text).
4. **Apply to the form** puts it in the form of its mode (the Advanced search in the way a *Ready search* does:
   filters, result, fields of the results, collections), where it can be changed; **Apply and search** also starts the
   search, as if **Apply Query** was pressed. The proposal is run only by the user.

The panel warns when the proposal uses a field that is in none of the collections searched (the LLM may have invented
it; with many fields the list given to the LLM is cut at `ai.search.maxKeys` per collection, then there is no warning).

Because the LLM never sees the data, it does not know the values: *Rome* is written as *Rome*, a code as the user
wrote it. The form shows what was understood, and its autocompletes help to change a value.

## What is checked

Whatever the LLM answers, the Query-Engine keeps only what is valid; the rest is listed under *Left out*:

- **Advanced search**: each filter has a field path and one of the known shapes (value, one of, not, contains, starts
  with, range of numbers, range of dates, exists); fields of the results; the result (count, distinct values,
  statistics, fields, sample, documents with a sort, a pipeline) is checked by the same code as the Advanced search
  (`aggregate.js`: a pipeline only with the stages and operators it allows, and only when
  `queryOptions.advancedSearchPipeline` allows it); the collections are only those the LLM was told about.
- **SQL**: one `SELECT` (or `WITH ... SELECT`), without comments, `;`, `INTO`, `FOR UPDATE`, functions of the server
  (`pg_*`, `lo_*`, `dblink`, `set_config`...), `information_schema`, or the tables of the users and the credentials.
- **GraphQL**: a query that is valid for the schema (a field that does not exist is refused); never a mutation.

These checks are a second protection. The first is that nothing is run by the Query-Engine: the user runs the search
from the form, with his own rights - the same as writing it himself. As for the SQL card, the PostgreSQL user of the
Query-Engine should be one that can only read.

## Which LLM

The settings are the `ai` of the Query-Engine `config.js` (the guided setup has them in the step **Operations**):

```js
ai: {
  provider: "openai",          // "openai" (OpenAI, Azure OpenAI, Mistral, Ollama, LM Studio, vLLM...), "anthropic" or "gemini" (Google AI Studio)
  url: "http://llm.example.org:11434/v1",   // empty: the address of the provider
  model: "a-model",
  apiKey: "",                  // never committed (empty for a local model)
  timeout: 60000,
  search: {
    enabled: true,             // the AI search is off unless this is true
    personalKeys: false,       // true: a user may use its own provider, model and key
    maxKeys: 300,              // field names given to the LLM, for each collection
    perMinute: 20              // requests of each user in a minute
  }
}
```

- **The model of the server** (`provider`, `model`, `url`, `apiKey`): used by everybody, with a key that stays in the
  configuration of the Query-Engine. It can be a model of your own (Ollama, vLLM) on another machine: the Query-Engine
  calls it, it needs no access to the databases and should have none.
- **The model of the user** (`search.personalKeys: true`): the user chooses *My own model* in the panel and writes
  provider (OpenAI, Anthropic or Google AI Studio), model and key. The key stays in the memory of the page (it is gone
  when the page is closed or reloaded), is sent with each request, is used by the Query-Engine to call the provider
  and is **never kept, logged or written**. The provider and the model are remembered in the browser, the key is not.
  The address is always the one of the provider: the user cannot make the server call an address of his choice.
- With both, the panel offers the choice. With authentication on the mode is for logged users only, and the requests of
  each user are limited (`perMinute`).

The text sent to the LLM for a request is about 5 000 characters plus the field names (300 per collection at most): a
small local model is enough.

## Endpoints

| | |
|---|---|
| `GET /api/ai/info` | `{ enabled, server: { provider, model } \| null, personalKeys, providers }`: what the page needs to show the mode. No secret; no login needed. |
| `POST /api/ai/search` | body `{ messages: [{ role, content }], collections?, llm?: { provider, model, apiKey }, lang? }` (login as the other searches, header `visibility`); answer `{ reply, query, warnings, dropped, model? }`. `query` is `null` when the LLM asks a question or nothing valid was left. Not logged. |

## Not yet

The LLM does not call tools and does not see results: it cannot look at a value to find the right spelling, or read the
answer to refine the search. An MCP server with read-only tools is the way to add that (and to let the AI clients of
the users search the same data); it is not part of this page.
