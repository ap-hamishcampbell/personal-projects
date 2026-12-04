# Testing

- Tests are under `tests/`; pytest is configured with `testpaths = ["tests"]`
  and pytest-asyncio uses automatic asyncio mode (`pyproject.toml`).
- Workflow tests use Temporal's time-skipping test environment and worker,
  assert workflow state and activity history, and replay workflow histories
  (`tests/test_workflow.py`).
- API tests use `httpx.AsyncClient` with an ASGI transport and fake Temporal
  client behavior (`tests/test_api.py`).
- Tests that need fixture data write temporary JSON files and set
  `TRANSFERIN_FIXTURE`; keep test fixtures isolated from the checked-in
  prototype fixture (`tests/test_workflow.py`, `tests/test_api.py`).
- No CI workflow or separate fast-test subset is defined. Run the full suite
  with the command in `stack.md`.
