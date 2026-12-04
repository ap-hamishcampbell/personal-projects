# Stack

- Python package using a `src/` layout; Python 3.12 or later is required
  (`pyproject.toml`).
- FastAPI provides the local REST ingress; Temporal hosts the durable workflow
  and worker (`src/transferin_foeniks/api.py`,
  `src/transferin_foeniks/worker.py`).
- Local development uses Temporal CLI or Docker Compose. Compose runs the
  Temporal development server, worker, and API (`README.md`, `compose.yaml`).
- No CI workflow or separate build/type-check command is defined in this
  project.

## Lint/format command

```powershell
& ".\.venv\Scripts\python.exe" -m ruff check .
```

This is the lint command documented in `README.md`. Ruff is configured in
`pyproject.toml`; a formatter command is not documented.

## Fast test command

none - the project documents one pytest suite and no separate fast-test subset

## Full test command

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q
```

This is the test command documented in `README.md`.

Prerequisites: Python 3.12 or later and the development dependencies installed
with `pip install -e ".[dev]"`. Workflow tests use the Temporal Python SDK's
time-skipping test server and may download its test executable on first use
(`README.md`, `pyproject.toml`, `tests/test_workflow.py`).
