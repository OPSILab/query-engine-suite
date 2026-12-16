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

## Commits

One topic per commit when possible; a message that says what changed and why (first line short, then the details).
