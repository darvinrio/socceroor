# Run the Polymarket soccer matchline fetcher (extra flags pass through).
# --refresh-fails
#  --max-events 5 --dry-run
matchlines *args:
    uv run python src/fetch_matchlines.py {{args}}

# Run the AGENTS.md verification checklist.
check:
    uv run ruff format .
    uv run ruff check . --fix
    uv run ruff check .
    uv run ty check
