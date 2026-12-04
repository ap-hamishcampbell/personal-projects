import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from temporalio import workflow
from temporalio.api.common.v1 import WorkflowExecution
from temporalio.api.workflowservice.v1 import ResetWorkflowExecutionRequest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Replayer, UnsandboxedWorkflowRunner, Worker

from temporal_dummy_process.activities import (
    complement,
    farewell,
    greet,
    insult,
    lowercase,
    resetcheck,
    retrycheck,
    uppercase,
)
from temporal_dummy_process.models import ProcessRequest
from temporal_dummy_process.settings import DEFAULT_TASK_QUEUE
from temporal_dummy_process.workflows import ProcessWorkflow


@workflow.defn(name="ProcessWorkflow")
class LegacyProcessWorkflow:
    @workflow.run
    async def run(self, request: ProcessRequest) -> str:
        selected_activity = {"greet": greet, "insult": insult}[request.action_key]
        return await workflow.execute_activity(
            selected_activity,
            request.value,
            start_to_close_timeout=timedelta(seconds=30),
        )


@pytest.mark.asyncio
async def test_workflow_sequences_and_rejects_unknown_key() -> None:
    async with await WorkflowEnvironment.start_local() as env:
        with ThreadPoolExecutor(max_workers=2) as activity_executor:
            async with Worker(
                env.client,
                task_queue=DEFAULT_TASK_QUEUE,
                workflows=[ProcessWorkflow],
                activities=[greet, complement, insult, farewell, uppercase, lowercase],
                activity_executor=activity_executor,
            ):
                for action_key, expected, activity_names in [
                    ("complement", "Hello, Ada! You have a wonderful sense of humor!",
                     ["greet", "complement"]),
                    ("quietcomplement", "hello, ada! you have a wonderful sense of humor!",
                     ["greet", "complement", "lowercase"]),
                    ("insult", "hello, ada! Your socks don't match!",
                     ["greet", "lowercase", "insult"]),
                    ("loudinsult", "HELLO, ADA! YOUR SOCKS DON'T MATCH!",
                     ["greet", "lowercase", "insult", "uppercase"]),
                ]:
                    handle = await env.client.start_workflow(
                        ProcessWorkflow.run,
                        ProcessRequest(action_key=action_key, value="Ada"),
                        id=str(uuid4()),
                        task_queue=DEFAULT_TASK_QUEUE,
                    )
                    assert await handle.result() == expected
                    history = await handle.fetch_history()
                    assert [
                        event.activity_task_scheduled_event_attributes.activity_type.name
                        for event in history.events
                        if event.HasField("activity_task_scheduled_event_attributes")
                    ] == activity_names

                for action_key in ("unknown", "greet", "farewell", "uppercase", "lowercase"):
                    with pytest.raises(WorkflowFailureError) as failure:
                        await env.client.execute_workflow(
                            ProcessWorkflow.run,
                            ProcessRequest(action_key=action_key, value="ignored"),
                            id=str(uuid4()),
                            task_queue=DEFAULT_TASK_QUEUE,
                        )

                    assert isinstance(failure.value.cause, ApplicationError)
                    assert failure.value.cause.type == "UnsupportedActionKey"

            async with Worker(
                env.client,
                task_queue=DEFAULT_TASK_QUEUE,
                workflows=[LegacyProcessWorkflow],
                activities=[greet, insult],
                activity_executor=activity_executor,
                workflow_runner=UnsandboxedWorkflowRunner(),
            ):
                for action_key in ("greet", "insult"):
                    handle = await env.client.start_workflow(
                        LegacyProcessWorkflow.run,
                        ProcessRequest(action_key=action_key, value="Ada"),
                        id=str(uuid4()),
                        task_queue=DEFAULT_TASK_QUEUE,
                    )
                    await handle.result()
                    history = await handle.fetch_history()
                    await Replayer(workflows=[ProcessWorkflow]).replay_workflow(history)


@pytest.mark.parametrize(
    "attempt",
    [1, 2, 3, 4],
)
def test_retrycheck_succeeds_from_attempt_three(attempt: int) -> None:
    env = ActivityEnvironment()
    env.info = replace(env.info, attempt=attempt)
    if attempt < 3:
        with pytest.raises(ApplicationError) as failure:
            env.run(retrycheck, "unchanged")
        assert failure.value.type == "RetryCheckError"
        assert not failure.value.non_retryable
    else:
        assert env.run(retrycheck, "unchanged") == "unchanged"


@pytest.mark.parametrize("attempt", [1, 3])
def test_resetcheck_retries_do_not_count_as_reset(attempt: int) -> None:
    env = ActivityEnvironment()
    env.info = replace(env.info, attempt=attempt, workflow_run_id="original-run")
    with pytest.raises(ApplicationError) as failure:
        env.run(resetcheck, "unchanged", "original-run")
    assert failure.value.type == "ResetCheckError"
    assert not failure.value.non_retryable

    env.info = replace(env.info, workflow_run_id="reset-run")
    assert env.run(resetcheck, "unchanged", "original-run") == "unchanged"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action_key, expected, activity_names",
    [
        ("retrycheck", "test", ["retrycheck"]),
        (
            "retrytest",
            "hello, test! You have a wonderful sense of humor!",
            ["greet", "lowercase", "retrycheck", "complement"],
        ),
    ],
)
async def test_retrycheck_uses_default_activity_retries(
    action_key: str, expected: str, activity_names: list[str]
) -> None:
    async with await WorkflowEnvironment.start_local() as env:
        with ThreadPoolExecutor(max_workers=2) as activity_executor:
            async with Worker(
                env.client,
                task_queue=DEFAULT_TASK_QUEUE,
                workflows=[ProcessWorkflow],
                activities=[greet, lowercase, retrycheck, complement],
                activity_executor=activity_executor,
            ):
                handle = await env.client.start_workflow(
                    ProcessWorkflow.run,
                    ProcessRequest(action_key=action_key, value="test"),
                    id=str(uuid4()),
                    task_queue=DEFAULT_TASK_QUEUE,
                )
                assert await asyncio.wait_for(handle.result(), timeout=30) == expected
                history = await handle.fetch_history()
                scheduled = [
                    event for event in history.events
                    if event.HasField("activity_task_scheduled_event_attributes")
                ]
                assert [
                    event.activity_task_scheduled_event_attributes.activity_type.name
                    for event in scheduled
                ] == activity_names
                retrycheck_event_id = next(
                    event.event_id for event in scheduled
                    if event.activity_task_scheduled_event_attributes.activity_type.name
                    == "retrycheck"
                )
                assert [
                    event.activity_task_started_event_attributes.attempt
                    for event in history.events
                    if event.HasField("activity_task_started_event_attributes")
                    and event.activity_task_started_event_attributes.scheduled_event_id
                    == retrycheck_event_id
                ] == [3]


@pytest.mark.asyncio
async def test_resettest_succeeds_only_after_workflow_reset() -> None:
    async with await WorkflowEnvironment.start_local() as env:
        with ThreadPoolExecutor(max_workers=2) as activity_executor:
            async with Worker(
                env.client,
                task_queue=DEFAULT_TASK_QUEUE,
                workflows=[ProcessWorkflow],
                activities=[greet, uppercase, resetcheck, insult],
                activity_executor=activity_executor,
            ):
                handle = await env.client.start_workflow(
                    ProcessWorkflow.run,
                    ProcessRequest(action_key="resettest", value="test"),
                    id=str(uuid4()),
                    task_queue=DEFAULT_TASK_QUEUE,
                )

                async def wait_for_resetcheck_failure() -> None:
                    while True:
                        description = await handle.describe()
                        for pending in description.raw_description.pending_activities:
                            if pending.last_failure.application_failure_info.type == "ResetCheckError":
                                assert pending.activity_type.name == "resetcheck"
                                return
                        await asyncio.sleep(0.1)

                await asyncio.wait_for(wait_for_resetcheck_failure(), timeout=30)
                history = await handle.fetch_history()
                scheduled = [
                    event.activity_task_scheduled_event_attributes
                    for event in history.events
                    if event.HasField("activity_task_scheduled_event_attributes")
                ]
                assert [event.activity_type.name for event in scheduled] == [
                    "greet", "uppercase", "resetcheck",
                ]
                response = await env.client.workflow_service.reset_workflow_execution(
                    ResetWorkflowExecutionRequest(
                        namespace=env.client.namespace,
                        workflow_execution=WorkflowExecution(
                            workflow_id=handle.id, run_id=handle.first_execution_run_id,
                        ),
                        reason="Verify resetcheck detects an actual workflow reset",
                        workflow_task_finish_event_id=scheduled[-1].workflow_task_completed_event_id,
                        request_id=str(uuid4()),
                    ),
                )
                reset_handle = env.client.get_workflow_handle(
                    handle.id, run_id=response.run_id,
                )
                assert await asyncio.wait_for(reset_handle.result(), timeout=30) == (
                    "HELLO, TEST! Your socks don't match!"
                )
                reset_history = await reset_handle.fetch_history()
                assert [
                    event.activity_task_scheduled_event_attributes.activity_type.name
                    for event in reset_history.events
                    if event.HasField("activity_task_scheduled_event_attributes")
                ] == ["greet", "uppercase", "resetcheck", "insult"]
                await Replayer(workflows=[ProcessWorkflow]).replay_workflow(reset_history)
