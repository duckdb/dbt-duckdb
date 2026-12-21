# AGENTS.md

Guidance for coding agents and contributors working in `dbt-duckdb`.

## Development & Verification

- Use `uv` for all commands (`uv sync --group dev` to set up `.venv`).
- Unit tests: `uv run pytest tests/unit`
- Functional adapter tests: `uv run pytest tests/functional/adapter`
- Lint, format, import order, and type check: `uv run pre-commit run --all-files` (or `uv run ruff check`, `uv run ty check`).

## Architecture Rules

`dbt-duckdb` supports a rich DuckDB ecosystem (local files, MotherDuck, Flights, DuckLake, Iceberg, Athena, external files, plugins). Keep that complexity **encapsulated** rather than letting it accumulate in `impl.py`, `credentials.py`, or Jinja macros.

1. **Keep `impl.py` as a thin facade.**
   `DuckDBAdapter` coordinates dbt's adapter contract and delegates domain logic to dedicated modules (e.g., `external.py`, `secrets.py`, `extension_repositories.py`, `environments/flights.py`, `plugins/*`). Do not add new multi-method subsystems, caches, or lock managers directly onto `DuckDBAdapter`.
2. **Budget `@available` methods.**
   Never add a new `@available` method to `DuckDBAdapter` for a single boolean flag, config option, or small string transformation. Instead, extend an existing structured result/plan object or render the SQL fragment in Python behind an existing entry point.
3. **Keep non-trivial logic in Python, not Jinja.**
   Jinja macros should orchestrate dbt statements, hooks, and relation lifecycle. Option normalization, dict merging, format/type inference, graph traversal, and multi-branch validation belong in focused, directly unit-testable Python modules.
4. **Avoid mutating caller dicts as a side effect.**
   Functions that normalize or enrich options (write options, read options, settings) must return new values or immutable plan objects rather than mutating input dicts in place.
5. **One source of truth per concern.**
   - Shared SQL string-literal escaping, boolean option parsing, option key normalization, and quote handling live in `dbt/adapters/duckdb/utils.py`.
   - Catalog capability defaults and resolution belong in one place rather than duplicating MotherDuck / DuckLake / attached-catalog checks across `credentials.py`, `impl.py`, and SQL macros.
   - Relation swap/rebuild lifecycle should not be copy-pasted across materializations.
6. **No `print()` in library code.**
   Use `AdapterLogger("DuckDB")` for warnings and debug output.
