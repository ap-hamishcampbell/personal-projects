import argparse
import asyncio
from uuid import uuid4

from temporalio.client import Client

from .models import ProcessRequest
from .settings import DEFAULT_TASK_QUEUE, temporal_address
from .workflows import ProcessWorkflow


async def run_workflow(action_key: str, value: str, workflow_id: str) -> str:
    client = await Client.connect(temporal_address())
    return await client.execute_workflow(
        ProcessWorkflow.run,
        ProcessRequest(action_key=action_key, value=value),
        id=workflow_id,
        task_queue=DEFAULT_TASK_QUEUE,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Start a dummy Temporal workflow.")
    parser.add_argument(
        "action_key",
        help=(
            "Workflow to run: complement, quietcomplement, insult, loudinsult, "
            "retrycheck, retrytest, or resettest."
        ),
    )
    parser.add_argument("value", help="Initial value passed through the workflow's activities.")
    parser.add_argument(
        "--workflow-id",
        default=f"dummy-process-{uuid4()}",
        help="Optional workflow ID (defaults to a unique ID).",
    )
    args = parser.parse_args()

    result = asyncio.run(run_workflow(args.action_key, args.value, args.workflow_id))
    print(result)


if __name__ == "__main__":
    main()
