# Transfer In Temporal prototype

This local-only Python prototype observes Føniks notifications, tracks one case
per EDI reference, requests simulated merges, and tracks simulated output
orders. **It does not call FøniksInt, Agreements, Panorama, the merge service,
or Opus.** It is not production-ready and must not receive real customer data.
The external AI merge service and production integration contracts are not yet
available.

## Setup

For the Python setup, requirements are Python 3.12 or later and the Temporal CLI.
For the Docker setup, use Docker Desktop with Docker Compose enabled.

```powershell
py -m venv .venv
& ".\.venv\Scripts\python.exe" -m pip install -e ".[dev]"
```

In separate terminals opened in this directory:

```powershell
temporal server start-dev
```

```powershell
& ".\.venv\Scripts\python.exe" -m transferin_foeniks.worker
```

```powershell
& ".\.venv\Scripts\python.exe" -m uvicorn transferin_foeniks.api:app --host 127.0.0.1 --port 8000
```

The API is unauthenticated and must remain bound to loopback. `TEMPORAL_ADDRESS`
defaults to `localhost:7233`. The Temporal UI is at `http://localhost:8233`.

### Run with Docker Desktop

From this directory, start Docker Desktop and run:

```powershell
docker compose up --build -d
docker compose ps
```

Compose starts the Temporal development server, waits until it is healthy, and
then starts the worker and API containers. Open the Temporal UI at
<http://localhost:8233>. The API remains accessible only from this computer at
<http://127.0.0.1:8000>; use the same notification and status endpoints
described below. Inside the Compose network, the app containers connect to
Temporal at `temporal:7233`.

To inspect logs or stop the services:

```powershell
docker compose logs -f temporal worker api
docker compose down
```

The Temporal dev server stores its data in memory; stopping/removing the
container loses workflow history. The `temporalio/temporal` image and this
prototype are for local development only, not production. Set
`$env:TRANSFERIN_POLL_DELAYS_SECONDS = "300,900,3600,86400"` before
`docker compose up` to override the four output-status polling intervals for
new workflows.

The worker and API read [fixtures.json](fixtures.json); optionally set
`TRANSFERIN_FIXTURE` to an absolute path for both processes. Fixture keys
define SET counts, merge command-to-EDI mappings, and destination policy
numbers. Unknown lookups fail explicitly. The same `order_status` applies to
all simulated orders. The simulated order ID is deterministic; this behavior
does **not** establish that the real output service deduplicates requests.

## Notification API

POST `/notifications` with an extracted `key` and a JSON `payload`. A
`moneyin.p41.requestSent` event starts a case; the other supported events are
signalled to the existing case. An unexpected early or uncorrelated event
returns a retryable `503`; a malformed or unsupported event returns `422`.
Acceptance (`202`) means Temporal accepted the event, not that processing or
an external business operation completed. Duplicate request-sent events do
not restart a case.

Example request with synthetic IDs:

```powershell
$event = @{
  key = "moneyin.p41.requestSent"
  payload = @{
    personId = "00000000-0000-0000-0000-000000000001"
    secondaryId = "EXAMPLE-EDI"
  }
}
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/notifications" `
  -ContentType "application/json" -Body ($event | ConvertTo-Json -Depth 10)
```

GET `/cases/EXAMPLE-EDI` displays the case, recorded policy keys, merge
observations, simulated order requests, escalations, and issues. Temporal must
be available for the API and worker. The API does not expose a reset operation.

### Run the Postman happy path

Import [the Postman collection](postman/Foenix-Transfer-In-Happy-Path.postman_collection.json)
and run it with the Collection Runner, using a 1000 ms request delay. It sends a
synthetic request-sent event, acceptance and ready-for-Life events, two policy
creation events, and two merge events. Its final request polls the case until
the single simulated output order completes.

For a quick run, set
`$env:TRANSFERIN_POLL_DELAYS_SECONDS = "1,1,1,1"` before starting the API, or
before `docker compose up` when using Compose. Otherwise, the first output
status check uses the default five-minute delay. The collection uses the fixed
`EXAMPLE-EDI` fixture and can be run once per fresh Temporal dev-server history;
restart the development server before running it again.

Supported keys are `moneyin.p41.requestSent`, `requestAccepted`,
`requestCancelled`, `requestRejected`, `requestError`, `validationError`, `reminderSent`,
`missingPayment`, `transferReadyForLife` (all prefixed `moneyin.p41.`), the three
`life.commitment.p41.transferInP1/P2/P3` keys, and
`life.commitment.mergePolicies`. P41 notifications use `secondaryId` as EDI
reference and `personId` as person identifier. Creation events use
`additionalProperties.ediReference`, `secondaryId`, `policyKey`, and `eventId`.
Merge events use `secondaryId`, `commandId`, `eventId`, and
`additionalProperties.fromPolicyKey` / `toPolicyKey`. The API resolves the EDI
reference using the local merge fixture before sending a signal. A production
implementation needs the real FøniksInt lookup and its delivery guarantees.

## Workflow components

| Component | Responsibility |
|---|---|
| `TransferInWorkflow` | Durable per-EDI-reference case; accumulates events and coordinates progress. |
| `notify` signal | Accepts incoming notifications for an existing case. |
| `status` query | Exposes current milestones, policies, merges, orders, deadlines and issues. |
| REST `POST /notifications` | Validates and correlates events, then starts or signals the case. |
| REST `GET /cases/{reference}` | Reads a case through the Temporal query. |
| Temporal worker | Hosts the workflow and runs integration activities. |

### Activities

The current activities are local test doubles; they do not call production
systems.

| Activity | Responsibility |
|---|---|
| `get_set_count` | Reads and validates the expected SET count. |
| `get_deadlines` | Calculates six- and nine-business-day deadlines. |
| `initiate_merge` | Simulates submitting the EDI reference and AP ID to the future merge service. |
| `get_policy_number` | Looks up the destination policy number by AP ID and policy key. |
| `order_package` | Simulates an Opus order and returns a deterministic test ID. |
| `get_order_status` | Reads the configured simulated order status. |
| `create_task` | Simulates a Panorama escalation task in worker logs. |
| `handle_validation_error` | Logs the response validation error; placeholder for casehandler notification or error-specific automation. |
| `resolve_merge_reference` | Resolves a merge notification to an EDI reference for REST routing. This is a local helper, not a Temporal activity. |

## Behavior

- Notifications for a case are applied strictly in the order Temporal records
  them (FIFO per EDI reference; cases are independent). The workflow keeps the
  current notification at the queue head until processing succeeds and only
  then acknowledges it, marking its `eventId` as seen. Integration lookups
  during notification processing (`get_set_count`, `get_deadlines`,
  `get_policy_number`, `handle_validation_error`) retry indefinitely with
  exponential backoff from one second capped at one minute, so all later
  notifications wait behind a transiently failing one. Merge initiation,
  output ordering/status, and task activities keep bounded three-attempt
  retries. An explicitly non-retryable activity failure during notification
  processing pauses the case in `system_error`, retains the failed
  notification, and stops notification consumption until an operator
  investigates; it is not skipped or retried in a loop. The case status
  exposes `currentNotification` (key and receive sequence),
  `pendingNotifications` (queued behind the current one), and
  `processingFailure`.
- `moneyin.p41.validationError` reports a validation failure during initial
  P41 response processing in Føniks Money In, after request-sent and before
  ready-for-Life. It sets the case state to `processing_error`, records the
  description in `issues`, and calls the dummy `handle_validation_error`
  activity with the EDI reference, person ID, and original notification.
  The activity only logs; it does not notify a casehandler or repair the error.
  It does not fetch the SET count or initiate merges/output. A subsequent
  ready-for-Life event transitions to `processing`; the recorded issue remains
  visible for review.
- `moneyin.p41.transferReadyForLife` means a response has been received and
  passed initial processing in Føniks Money In, so Føniks Life can now process
  the mail. It is expected just before the P1/P2/P3 creation notifications.
  The first ready-for-Life event sets the case state to `processing` and causes
  one logical SET-count lookup, with retries; duplicate deliveries retain the
  initial count. The external system can return a null SET count when it has
  data issues; this is treated as a retryable failure and the lookup repeats
  (with the capped backoff above) until a valid count is returned. Policy
  creation and
  other events do not trigger this lookup. If creation events arrive first,
  they are recorded but do not trigger a merge until ready-for-Life arrives.
  The merge is requested after that lookup succeeds and the number of distinct
  created policy keys equals the SET count. The prototype assumes exactly one
  relevant policy per SET and a common AP ID, as agreed for this process.
  Broader Life documentation describes variants that may not satisfy that
  assumption: verify it before production use. A count overrun or differing
  AP IDs pauses the case for review. The initial SET count is retained;
  response changes are not automatically detected.
- Merge notifications are deduplicated by `eventId`, matched to created source
  keys, and resolved to a destination policy number. The workflow requests
  `pgf41overfoerselindpakke` once per distinct destination, using the latest
  received merge event ID for that destination. Rejection requests
  `pgf41afvisningspakke` using the P41 `personId` for both owner IDs. The
  existing router-to-output rejection route must be disabled before any real
  integration is enabled.
- After six Danish business days from the first creation notification, a
  simulated Panorama task is raised. After three more business days, a second
  task hands remaining work to a person and output is requested for destinations
  merged so far. The deadlines use Copenhagen local time, weekends, and Danish
  public holidays. No new output is requested for later merges after handoff.
- Cancellation bypasses the notification queue: it immediately stops new
  automatic business actions, discards pending notifications, ignores
  notifications received afterwards, interrupts the wait on an in-flight or
  retrying activity by requesting its cancellation, and closes a case that a
  terminal integration failure had paused. Prior or in-flight merge/output
  actions are flagged for review with a single bounded-retry task. It cannot
  undo a request already accepted by an external system, and an external
  system may not honor an activity cancellation request. A new EDI reference
  creates a separate case.
- Output-order status checks use the returned order ID. Success requires
  `complete: true` and explicit `papyrusXmlGenerationFailure: false` on every
  order line; null is not success. Explicit failure creates a simulated task
  without reordering. Incomplete orders are checked after 5 minutes, then 15
  minutes, then 1 hour, then 1 day. After the last check, a task is raised and
  checks continue daily. Set `TRANSFERIN_POLL_DELAYS_SECONDS` on the API process
  to four comma-separated positive second intervals to change this schedule for
  new workflows; the fourth interval also controls subsequent checks.
- Activity errors that exhaust bounded retries (merge initiation, output
  ordering/status, tasks) put the case in `system_error`; investigate via
  Temporal and workflow status. A non-retryable notification-processing error
  does the same while retaining the failed notification. Test-double tasks are
  visible in `tasks` but are not delivered to Panorama.

## Limitations

The real merge API, Føniks response lookup, document service status/error
contract, authentication, deployment, and operator recovery are unimplemented.
The prototype has no continue-as-new/versioning policy or integration with an
actual task system. Start fresh local cases after changing workflow code;
histories recorded before the acknowledge-on-success notification queue (or
with the former first-creation SET-count trigger) are not replay compatible
with the current workflow. Unbounded notification retries can grow a case
backlog; watch `pendingNotifications` in the case status and Temporal's
activity retry visibility. The durable ordering point is the order Temporal
records signals for a case: concurrent HTTP deliveries have no intrinsic
arrival order, and an event rejected with `503` before durable delivery is the
sender's to retry. P41 samples lack stable event IDs, so identical reminder
deliveries cannot reliably be distinguished. Accepted output retries can
produce duplicate documents in a real system if an earlier response was lost;
the chosen retry policy accepts this risk and is **not exactly once**.
Temporal histories and status contain event data; production use requires
appropriate access control, data minimization, retention, and encryption.

## Checks

```powershell
& ".\.venv\Scripts\python.exe" -m pytest -q
& ".\.venv\Scripts\python.exe" -m ruff check .
```

Workflow tests use the Temporal Python SDK's time-skipping test server and may
download its test executable on first use.
