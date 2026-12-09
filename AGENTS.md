# AGENTS.md

## Replying to Human

I am lose my concentration quickly. So instead of paragraphs, give me bullet points and make them very concise. Avoid Verbosity.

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

### Long Horizon Task

- Decide whether the task can be one off or a long horizon task, unless explicitly stated otherwise
- Store the plan within a detailed spec that goes into `spec/`
- Name spec as `xxx-<what-we-doing>.md` eg: `001-polymarket-clob-stream.md`
- Execute the spec plan section by section, why asking the human to review and commit
- The spec must have:
  - The overall task
  - The adjacent tasks
  - TODO list - commit reference post human commits (todo auto updates commit hash when asked to continue with next task)
    - Every task ends in a human verifiable state: a page, a route. no blind dependancy for later
    - Function before theme - wire data, route, behaviour first, add theme next - plain page better than broken page
    - Each new integration is a new step - debug one new dependency at a time - especially when too many new parts are involved
    - Each todo has a human reviewer criterion
  - Zero Code - only psuedo code
  - Any key constants or config values (colors, endpoints)
- Do not progress past a task without explicit permission from the human (this includes spec generation and saving too) - unless overriden with @exec_spec_push
- Only the Human can commit code - unless overriden with @exec_spec_push

## Verification checklist

Run before finishing any change:

1. `uv run ruff format .`
2. `uv run ruff check . --fix`
3. `uv run ruff check .`
4. `uv run ty check`

All four must pass.
