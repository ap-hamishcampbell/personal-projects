# Database and infrastructure

- Temporal is the workflow persistence and execution service. The API connects
  to it using `TEMPORAL_ADDRESS`; the worker hosts the workflow and activities
  (`src/transferin_foeniks/api.py`, `src/transferin_foeniks/worker.py`).
- Local development uses the Temporal development server. The Compose setup
  waits for its health check before starting the worker and API
  (`README.md`, `compose.yaml`).
- The prototype has no application database client, migrations, or cache.
  Integration test doubles read `fixtures.json`, overridable with
  `TRANSFERIN_FIXTURE` (`src/transferin_foeniks/activities.py`).
- The Temporal development server stores data in memory; stopping its container
  loses workflow history (`README.md`). Do not treat it as production
  persistence.
- The unauthenticated API must only be reachable from the local machine in
  local development. When running directly, Uvicorn binds to `127.0.0.1`.
  Compose listens on `0.0.0.0` inside the API container but publishes the host
  port on `127.0.0.1`; preserve that loopback-only host binding
  (`README.md`, `compose.yaml`).
- Each workflow run processes its event queue sequentially and acknowledges a
  notification only after it is processed successfully. A failing notification
  blocks all later notifications for that case (integration lookups retry
  indefinitely with capped backoff; a non-retryable failure pauses the case
  with the notification retained). Business cancellation is the exception: it
  bypasses the queue, clears pending notifications, and interrupts the
  in-flight activity wait. Activities run through a worker thread pool with
  ten workers (`src/transferin_foeniks/workflow.py`,
  `src/transferin_foeniks/worker.py`).
