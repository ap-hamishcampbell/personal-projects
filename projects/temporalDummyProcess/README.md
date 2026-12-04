# Temporal Dummy Process

A small Python project for practicing Temporal. A workflow takes an `action_key`
and a value, then runs the matching sequence of Activities. Each Activity takes
the current string and passes its result to the next one. The Activities are
local examples; they do not call external services.

The client currently starts workflows from the command line. The request model
is kept separate so a future REST handler can submit the same workflow input.

## Set up

Requirements: Python 3.9 or later and the Temporal CLI.

1. Install the [Temporal CLI for Windows](https://docs.temporal.io/cli) and make
   sure `temporal` is available on your `PATH`.
2. From this folder, create and activate a virtual environment:

   ```powershell
   py -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```

3. Install the project and development dependencies:

   ```powershell
   python -m pip install -e ".[dev]"
   ```

## Run it locally

Use three terminals, all opened in this folder:

1. Start the local Temporal development server:

   ```powershell
   temporal server start-dev
   ```

   The Web UI is available at http://localhost:8233.
2. Start the Worker:

   ```powershell
   python -m temporal_dummy_process.worker
   ```
3. Start a workflow by passing an action key and value:

   ```powershell
   python -m temporal_dummy_process.cli complement Ada
   python -m temporal_dummy_process.cli quietcomplement Ada
   python -m temporal_dummy_process.cli insult Ada
   python -m temporal_dummy_process.cli loudinsult Ada
   ```

The default server address is `localhost:7233`. Set `TEMPORAL_ADDRESS` to use a
different address. The supported workflow keys and their activity sequences are
defined in [workflow_config.py](src/temporal_dummy_process/workflow_config.py).
An unknown key fails the workflow with a non-retryable `UnsupportedActionKey`
error. Restart the Worker after changing the Activities or Workflow code.

The `retrycheck` action raises a retryable `RetryCheckError` on attempts 1 and 2,
then returns its input unchanged on attempt 3 or later. Attempt 1 is the initial
execution, so attempt 3 is the second retry. It uses Temporal's default Activity
retry policy without a custom retry loop. To try it explicitly:

```powershell
python -m temporal_dummy_process.cli retrycheck test --workflow-id retrycheck-test
```

The `retrytest` action configures the sequence `greet`, `lowercase`, `retrycheck`,
`complement`. After `retrycheck` succeeds on attempt 3, `complement` runs.

```powershell
python -m temporal_dummy_process.cli retrytest test --workflow-id retrytest-test
```

The `resettest` action configures the sequence `greet`, `uppercase`, `resetcheck`,
`insult`. The Workflow supplies its preserved original execution run ID to
`resetcheck`, which compares it with the Activity's current workflow run ID.
It raises a retryable `ResetCheckError` until those IDs differ after a Workflow
reset, then returns its input unchanged so `insult` can run. Ordinary Activity
retries do not count as a reset.

```powershell
python -m temporal_dummy_process.cli resettest test --workflow-id resettest-test
```

In the Temporal Web UI, reset `resettest-test` to a Workflow Task before
`resetcheck` completes. Reset creates a new run; open that run to see its result.
The CLI is waiting on the original run, which is terminated by the reset.
Cancel or terminate the Workflow if you do not want to reset it. Stopping the
CLI alone does not stop the Workflow or its retries.

Changing a configured sequence can break replay of workflows already in progress.
Use Temporal workflow versioning or patching before changing sequences that may
still be running; any newly referenced Activity must also be registered with the
Worker.

## Run tests

```powershell
python -m pytest
```
