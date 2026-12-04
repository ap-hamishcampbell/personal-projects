import asyncio
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import (
    complement,
    farewell,
    greet,
    insult,
    lowercase,
    resetcheck,
    retrycheck,
    uppercase,
)
from .settings import DEFAULT_TASK_QUEUE, temporal_address
from .workflows import ProcessWorkflow


async def main() -> None:
    client = await Client.connect(temporal_address())
    with ThreadPoolExecutor(max_workers=10) as activity_executor:
        worker = Worker(
            client,
            task_queue=DEFAULT_TASK_QUEUE,
            workflows=[ProcessWorkflow],
            activities=[
                greet, complement, insult, farewell, uppercase, lowercase,
                retrycheck, resetcheck,
            ],
            activity_executor=activity_executor,
        )
        print(f"Worker listening on task queue: {DEFAULT_TASK_QUEUE}")
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
