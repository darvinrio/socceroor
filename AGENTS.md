# AGENTS.md

## Tooling

- **uv** — project and environment management. Run all code and tools via `uv run`.
- **ruff** — linting and formatting (config in `pyproject.toml`).
- **ty** — strict type checking (config in `pyproject.toml`).
- **polars** — no pandas, only use `LazyFrame`. Use `collect()` only when output is needed.
- **msgspec** — no `pydantic` or `dataclasses`
- **loguru** — no `print` or `logging`; use `loguru` for structured logging.


## Requirements

### Strict typing

- Code must pass `uv run ty check` with zero errors.
- Every function and method has fully annotated parameters and a return type.
- Prefer `typing`-stdlib annotations over string annotations; use `pd`-style
  (PEP 604) unions — e.g. `str | None`, not `Optional[str]`.
- Do not use bare `Any` unless strictly necessary; prefer precise types.
- Do not suppress type errors with `# type: ignore` (or `# ty: ignore`).
  If a suppression is unavoidable, add a brief justification comment.

### Strict docstrings

- Every public module, class, and function/method requires a docstring
  (enforced by ruff's `D` rules).
- Docstrings follow the Google convention as configured in `pyproject.toml`.
- Keep docstrings accurate when changing behavior; update them in the same edit.


### Frames Schema
 
- Every polars `LazyFrame` and `DataFrame` declares a clear schema; define all schemas in `schema.py`
- Use idiomatic polars style - use built in polars expressions and avoid row loops
- Never use pandas style - no indexes and no intermediate collect or item

### Code quality

- Aggregations live in dbt as tables, computations/derivations as views;
  backend controllers only filter (WHERE / ORDER BY / LIMIT) and cast. Formatting (USD conversion, compaction) is done at the frontend.
- Follow ruff lint and format rules; the project is formatted with
  `ruff format`.
- After completing any task, run the full checklist below.

## Verification checklist

Run before finishing any change:

1. `uv run ruff format .`
2. `uv run ruff check . --fix`
3. `uv run ruff check .`
4. `uv run ty check`

All four must pass.
