"""Run the Temporal worker and local integration test doubles."""

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from transferin_foeniks.activities import ACTIVITIES
from transferin_foeniks.api import TASK_QUEUE
from transferin_foeniks.workflow import TransferInWorkflow


async def main() -> None:
    """Connect to Temporal and serve the case workflow and its activities."""
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    with ThreadPoolExecutor(max_workers=10) as executor:
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[TransferInWorkflow],
            activities=ACTIVITIES,
            activity_executor=executor,
        )
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
