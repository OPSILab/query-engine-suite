# Contributing

Rules of the project, for people and AI assistants. Read [docs/development.md](docs/development.md) first: what
each part of the code does and which files a change of a given kind touches.

## Before changing code

- Look for every place the change reaches: a database of the SQL connector, a connector, a configuration key or a
  page of the frontend touch several files (the checklists of `docs/development.md`). Search the name in the whole
  repository.
- The files of `Source-Connector/utils/` and `Query-Engine/utils/` listed in `Query-Engine/test/sharedFiles.test.js`
  are the same in both: change one, copy it to the other.

## Rules

- **Off unless configured.** A new connector, database or feature does nothing until its configuration turns it on;
  an existing configuration without the new keys works as before. With authentication off, GraphQL stays open.
- **No real addresses or secrets** in code, templates, examples, tests or docs: `example.org` / `example.com` names,
  empty values, placeholders. Never commit `config.js`, `token.js`, `secrets.js`, `config.*.js` (but
  `config.template.js`), `frontend/src/assets/config.json`, `.env` files.
- **Keep the line endings** of each file (many are CRLF): edit, do not rewrite.
- **English** in code, comments and docs; the changelog in Italian and English.
- **Tests** with every change: new behaviour has its test; the suites of `Source-Connector`, `Query-Engine`,
  `setup` and `frontend` pass. Tests use the test databases (`npm run test:db`) or fakes, never a production system.
- **Docs** with every change: the page of the topic, `docs/configuration.md` for a key, `docs/development.md` when the
  map of the code changes (its test fails when a backend file is not named there), `docs/_data/navigation.yml` for a
  new page.
- **Changelog** with every change: a line in `frontend/src/assets/changelog/it/<year>/W<nn>.md` and in `en/` (new
  week: `index.json` too), marked *(da committare)* / *(not committed)* until it is committed; then the mark goes and
  the commit is added to the list at the top of the week.
- **Plugins**: every SQL database, table that is not SQL and connector besides the core ones is a plugin,
  `plugins/<id>` in both backends (the interface: `utils/plugins.js`).
  The core never names a plugin; a test of the core that uses one skips itself without it.
- **Optional drivers** for databases few installations use: `optionalDriver: true` in the plugin, installed by the
  guided setup or by the `SQL_DRIVERS` build arg, not in `package.json`.

## Working notes

Things that are easy to get wrong and slow to rediscover.

- **Line endings.** Many files are CRLF (e.g. `Source-Connector/index.js`, `Query-Engine/api/services/service.js`,
  the Dockerfiles, several frontend components and templates). Check with `file <path>` before editing; a script
  that rewrites a file must keep them (Python: `open(path, newline="")`).
- **Shared code.** `utils/plugins.js`, `sqlClients.js`, `sqlCommon.js`, `tableSources.js`, `sourceOrigins.js` and the
  others listed in `Query-Engine/test/sharedFiles.test.js`, and the whole `plugins/` folder, are the same in both
  backends: edit the Source-Connector copy, copy it to the Query-Engine, run that test.
- **Plugins.** Their `index.js` requires `client.js` / `connector.js` / `search.js` lazily, so a plugin costs nothing
  until it is used. A core test that needs a plugin uses `needs("<id>")` (`Source-Connector/test/helpers/plugins.js`)
  so it skips itself when the plugin is removed. The guided setup reads `plugins/<id>/wizard.js` (`SETUP_PLUGIN`,
  served as `/plugins.js`); the frontend reads `plugins` of `GET /api/config` (`inventory()`).
- **Tests.** Source-Connector: `npm test` also runs `plugins/*/test`; the connector and database tests need the test
  databases (`npm run test:db`) and skip or fail without them; each test file gets databases named after its path
  (`test/helpers/db.js`, `nameOf`), so files with the same name in different plugins do not clash. Query-Engine: the MongoDB tests read
  `MONGO_TEST_URL`. Setup: the wizard model is built in a `vm` context (`setup/test/plugins.test.js`; compare its
  objects through JSON). Frontend: vitest without TestBed (components are created with fake services), templates are
  checked only by `npm run build`; every text in `assets/i18n/en.json` and `it.json`.
- **LLM client.** `Query-Engine/utils/llm.js` (OpenAI compatible, Anthropic, Gemini) serves both the AI search of the
  Query-Engine and the assistant of the guided setup (`setup/lib/assistant.js` requires it from there). It is not a
  shared file. In the AI search the LLM sees only field names, never data, and runs nothing: whatever it proposes is
  validated by `api/services/aiSearch.js` and run only by the user from the form.
- **Tests named by path in the CI.** `.github/workflows/tests-heavy.yml` (the nightly run against real
  Elasticsearch, Kafka, Cassandra) lists its test files: moving or renaming one of them means updating it there too.
- **Optional drivers** (`optionalDriver: true`) are not in `package.json`: a test that needs one skips itself or uses
  `setDriver` of `utils/sqlCommon.js` with a fake.
- **Changelog marks.** A line added before its commit ends with *(da committare)* / *(not committed)*; after the commit
  the marks go and the commit hash is added to the list at the top of the week.

## Commits

One topic per commit when possible; a message that says what changed and why (first line short, then the details).
