# VodHunter Style Guide

VodHunter matches clip audio to Twitch VOD timestamps. These conventions keep the code easy for people and agents to extend without review catching the same mistakes twice. A rule that a tool can enforce lives in the tool; this guide names the tool and explains the intent.

## Principles

- **Checks over prose.** When a mistake happens twice, prevent it with a type, lint rule, import contract or test, not a comment or a document.
- **Code is the memory.** Names, types, constants, tests and commit messages carry intent. Write the reason for a change in its commit message.
- **Baselines only shrink.** Existing violations are listed in `pyproject.toml` and `web-public/eslint-suppressions.json`. Fix them when you touch the code; never add new entries.
- **Delete instead of keeping both.** Remove legacy paths, compatibility shims for test doubles and unused code rather than leaving them to be copied.

## Checks

Python lint tools install into their own environment from `backend/requirements-lint.txt`, because mypy needs a newer `typing-extensions` than the TensorFlow runtime allows. From the repository root:

```sh
ruff format --check .
ruff check .
mypy
lint-imports
python scripts/check_no_comments.py
python -m pytest -m "not integration"
python -m pytest -m integration
```

From `web-public` (Node 20.19 or newer):

```sh
npm run format:check
npm run lint
npm run typecheck:test
npm test
npm run build
```

CI runs all of these on every pull request. Use `ruff format .`, `ruff check --fix .` and `npm run format` to fix formatting.

## No comments

Code, configuration and tests contain no comments or docstrings. `scripts/check_no_comments.py` rejects them in Python, YAML, TOML, shell, Dockerfiles, requirements, Alloy, CSS and HTML; the `vodhunter/no-comments` ESLint rule rejects them in TypeScript. TypeScript `/// <reference>` directives, Alembic revision files and `*.example` files are exempt. If code needs a comment to be understood, rename it, extract a function, add a type or write a test whose name states the rule.

## Architecture

Packages depend only downward. `lint-imports` enforces this order:

| Layer | Owns |
| --- | --- |
| `runners` | Process entrypoints: ingest workers, retention, provisioning |
| `backend` | FastAPI app, routers, request schemas, search jobs |
| `search`, `sources` | Query alignment and ranking; Twitch VOD audio sources (independent of each other) |
| `pipeline` | NMFP model, embedders, ingest sessions |
| `services` | Twitch API client and retention |
| `storage` | PostgreSQL repositories, records and migrations contract |

- `scripts/` holds operator tools. Product code never imports it.
- Read environment variables only in entrypoints, `backend/apps` and `backend/bootstrap_*`, then pass values in (ruff `TID251`).
- Keep small stable values as named constants in code. Add configuration only for real deployment differences or secrets.
- The NMFP model version, preprocessing version and embedding dimension are pinned in `pipeline/nmfp_inference.py`. Changing any of them requires a migration and a reindex plan.

## Python

- Python 3.11. `ruff format` at 120 columns; `ruff check` with the rules in `pyproject.toml`.
- Type every function signature. Use concrete classes, dataclasses or `Protocol`s for project types, never `object`, `Any` or `dict[str, object]` as a stand-in. Do not probe our own types with `getattr` or `hasattr`. mypy checks untyped definitions too.
- Catch specific exceptions. A blind `except Exception` is allowed only at a thread or worker boundary that logs or forwards the error.
- Map domain errors to HTTP responses in routers. User-facing messages are fixed strings, never raw exception text from a dependency.
- Log with the `logging` module using `event=name key=value` messages. `print` is for CLI output in `runners` and `scripts` only.
- Repositories own SQL. Use parameterized queries, keep each query next to the method that runs it, and add schema changes as new Alembic revisions; never edit an applied revision.
- Pin dependencies exactly in `backend/requirements*.txt`, and verify the runtime still installs cleanly after any change.

## Frontend

- React 18, TypeScript `strict`, Vite and Tailwind CSS v4. Prettier at 120 columns.
- ESLint runs `typescript-eslint` strict and the React hooks rules as errors.
- Call the API only through `src/api/client.ts`; `fetch` is restricted elsewhere.
- Do not set state synchronously inside an effect; derive it during render or handle it in the event that caused it.
- No `console`, `any` or non-null assertions in product code.
- Browser storage is best effort. Search must work when `localStorage` throws.
- Search access tokens travel in URL fragments, never in query strings, logs or analytics.

## Tests

- Test behavior through public interfaces. Do not assert SQL text, mock call order, private attributes, CSS class names, constant values or the contents of configuration files.
- Name each test after the rule it proves; the test name replaces the comment.
- Unit tests are deterministic: no network, real time or sleeps. Inject clocks and sleep functions.
- Use the `integration` marker and a disposable pgvector database for anything that depends on SQL behavior. Never use production data as a fixture.
- Put shared fakes in `conftest.py` instead of copying them between files.
- Frontend tests use Testing Library roles and labels.

## Verification

A change is done when the relevant checks pass and its behavior is proven on the surface it changes: UI changes in a real browser against a locally running stack with a disposable database, ingest changes against a real VOD source. Record what was verified and state anything that was not.

## Commits

- One coherent change per branch, based on the latest `main`.
- Conventional prefixes: `feat`, `fix`, `perf`, `refactor`, `test`, `style`, `chore`, `docs`.
- Keep formatting-only changes in their own commit.
