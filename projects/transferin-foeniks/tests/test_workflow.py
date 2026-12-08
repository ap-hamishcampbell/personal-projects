import asyncio
import json
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx
import pytest
from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from transferin_foeniks import contracts
from transferin_foeniks.activities import ACTIVITIES, business_deadline, get_set_count
from transferin_foeniks.api import app
from transferin_foeniks.workflow import TransferInWorkflow

AP = "00000000-0000-0000-0000-000000000001"


def event(key, **payload):
    return {"key": key, "payload": payload}


def creation(policy, event_id):
    return event(
        "life.commitment.p41.transferInP1",
        secondaryId=AP,
        policyKey=policy,
        eventId=event_id,
        additionalProperties={"ediReference": "EDI"},
    )


def ready_for_life():
    return event(contracts.READY_FOR_LIFE, secondaryId="EDI", personId=AP)


def merge(source, event_id, target="target"):
    return event(
        contracts.MERGE,
        secondaryId=AP,
        eventId=event_id,
        commandId=event_id,
        additionalProperties={"fromPolicyKey": source, "toPolicyKey": target},
    )


@pytest.fixture
def fixture_file(tmp_path, monkeypatch):
    path = tmp_path / "fixtures.json"
    path.write_text(
        json.dumps(
            {
                "set_counts": {"EDI": 2},
                "policy_numbers": {f"{AP}|target": "123"},
                "order_status": {
                    "complete": True,
                    "orderLines": [{"papyrusXmlGenerationFailure": False}],
                },
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("TRANSFERIN_FIXTURE", str(path))
    return path


@asynccontextmanager
async def running_workflow():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        queue = str(uuid.uuid4())
        with ThreadPoolExecutor(max_workers=4) as executor:
            async with Worker(
                env.client,
                task_queue=queue,
                workflows=[TransferInWorkflow],
                activities=ACTIVITIES,
                activity_executor=executor,
            ):
                initial = event(contracts.REQUEST_SENT, secondaryId="EDI", personId=AP)
                handle = await env.client.start_workflow(
                    TransferInWorkflow.run,
                    initial,
                    id=str(uuid.uuid4()),
                    task_queue=queue,
                )
                yield env, handle


async def wait_for(handle, predicate):
    for _ in range(200):
        state = await handle.query(TransferInWorkflow.status)
        if predicate(state):
            return state
        await asyncio.sleep(0.05)
    raise AssertionError(f"Workflow did not reach expected state: {state}")


def activity_doubles(overrides=None):
    """Build controllable async activity doubles with per-activity call counts."""

    def far_deadlines(_start):
        base = datetime.now(UTC)
        return [(base + timedelta(days=300 + gap)).isoformat() for gap in (0, 3)]

    behaviors = {
        "get_set_count": lambda reference: 2,
        "get_deadlines": far_deadlines,
        "initiate_merge": lambda request: "accepted",
        "get_policy_number": lambda request: "123",
        "order_package": lambda request: "order-1",
        "get_order_status": lambda order_id: {
            "complete": True,
            "orderLines": [{"papyrusXmlGenerationFailure": False}],
        },
        "create_task": lambda request: None,
        "handle_validation_error": lambda request: None,
    }
    behaviors.update(overrides or {})
    calls = Counter()
    doubles = []
    for name, behavior in behaviors.items():

        def make(name=name, behavior=behavior):
            @activity.defn(name=name)
            async def double(argument=None):
                calls[name] += 1
                result = behavior(argument)
                if asyncio.iscoroutine(result):
                    result = await result
                return result

            return double

        doubles.append(make())
    return doubles, calls


@asynccontextmanager
async def doubles_environment(overrides=None):
    doubles, calls = activity_doubles(overrides)
    async with await WorkflowEnvironment.start_time_skipping() as env:
        queue = str(uuid.uuid4())
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[TransferInWorkflow],
            activities=doubles,
        ):
            yield env, queue, calls


async def start_case(env, queue, reference="EDI"):
    return await env.client.start_workflow(
        TransferInWorkflow.run,
        event(contracts.REQUEST_SENT, secondaryId=reference, personId=AP),
        id=str(uuid.uuid4()),
        task_queue=queue,
    )


async def scheduled_activities(handle):
    history = await handle.fetch_history()
    by_name = defaultdict(list)
    for item in history.events:
        if item.HasField("activity_task_scheduled_event_attributes"):
            attrs = item.activity_task_scheduled_event_attributes
            by_name[attrs.activity_type.name].append(attrs)
    return history, by_name


@pytest.mark.asyncio
async def test_two_policies_same_target_orders_once(fixture_file):
    fixture = json.loads(fixture_file.read_text())
    fixture["policy_numbers"][f"{AP}|other-target-key"] = "123"
    fixture_file.write_text(json.dumps(fixture))
    async with running_workflow() as (env, handle):
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        state = await wait_for(handle, lambda s: s["expectedSets"] == 2)
        assert state["state"] == "processing"
        assert "readyForLife" in state["milestones"]
        assert not state["deadlines"]
        assert not state["mergeRequested"]
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(TransferInWorkflow.notify, creation("source2", "c2"))
        await wait_for(handle, lambda s: s["mergeRequested"])
        await handle.signal(TransferInWorkflow.notify, merge("source1", "m1"))
        await handle.signal(
            TransferInWorkflow.notify, merge("source2", "m2", "other-target-key")
        )
        state = await wait_for(handle, lambda s: len(s["orders"]) == 1)
        order = next(iter(state["orders"].values()))
        assert order["request"]["package"]["eventId"] == "m2"
        assert order["request"]["package"]["policyNumber"] == "123"
        await env.sleep(301)
        result = await handle.result()
        assert result["state"] == "completed"
        assert len(result["createdPolicies"]) == 2
        assert len(result["orders"]) == 1
        history = await handle.fetch_history()
        lookups = [
            item
            for item in history.events
            if item.HasField("activity_task_scheduled_event_attributes")
            and item.activity_task_scheduled_event_attributes.activity_type.name
            == "get_set_count"
        ]
        assert len(lookups) == 1
        await Replayer(workflows=[TransferInWorkflow]).replay_workflow(history)


@pytest.mark.asyncio
@pytest.mark.parametrize("policy_key", sorted(contracts.POLICY_KEYS))
async def test_creation_waits_for_ready_for_life_set_count(fixture_file, policy_key):
    async with running_workflow() as (_, handle):
        await handle.signal(
            TransferInWorkflow.notify,
            event(contracts.ACCEPTED, secondaryId="EDI", personId=AP),
        )
        for index in (1, 2):
            notification = creation(f"source{index}", f"c{index}")
            notification["key"] = policy_key
            await handle.signal(TransferInWorkflow.notify, notification)
        state = await wait_for(
            handle,
            lambda s: len(s["createdPolicies"]) == 2 and bool(s["deadlines"]),
        )
        assert state["expectedSets"] is None
        assert not state["mergeRequested"]
        history = await handle.fetch_history()
        assert not any(
            item.HasField("activity_task_scheduled_event_attributes")
            and item.activity_task_scheduled_event_attributes.activity_type.name
            == "get_set_count"
            for item in history.events
        )
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        state = await wait_for(handle, lambda s: s["mergeRequested"])
        assert state["expectedSets"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("ready_first", [True, False])
async def test_set_count_overrun_pauses_regardless_of_ready_order(
    fixture_file, ready_first
):
    fixture = json.loads(fixture_file.read_text())
    fixture["set_counts"]["EDI"] = 1
    fixture_file.write_text(json.dumps(fixture))
    async with running_workflow() as (_, handle):
        if ready_first:
            await handle.signal(TransferInWorkflow.notify, ready_for_life())
        for index in (1, 2):
            await handle.signal(
                TransferInWorkflow.notify, creation(f"source{index}", f"c{index}")
            )
        if not ready_first:
            await handle.signal(TransferInWorkflow.notify, ready_for_life())
        state = await wait_for(handle, lambda s: s["state"] == "needs_review")
        assert "More policies created than the initial SET count" in state["issues"]
        assert not state["orders"]


@pytest.mark.asyncio
async def test_validation_error_calls_handler_and_waits_for_ready_for_life(
    fixture_file,
):
    description = (
        "P41 transfer failed with validation issue: Company SuccessCompany "
        "is not registered (business.validatep41transfer.companyUnknown)"
    )
    notification = event(
        contracts.VALIDATION_ERROR,
        _type="P41Notification",
        description=description,
        secondaryId="EDI",
        personId=AP,
    )
    notification["payload"]["key"] = contracts.VALIDATION_ERROR
    async with running_workflow() as (env, handle):
        await handle.signal(TransferInWorkflow.notify, notification)
        state = await wait_for(handle, lambda s: s["state"] == "processing_error")
        assert state["issues"] == [description]
        assert state["expectedSets"] is None
        assert not state["mergeRequested"]
        assert not state["orders"]
        assert not state["tasks"]
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        state = await wait_for(handle, lambda s: s["expectedSets"] == 2)
        assert state["state"] == "processing"
        history = await handle.fetch_history()
        activities = [
            item.activity_task_scheduled_event_attributes
            for item in history.events
            if item.HasField("activity_task_scheduled_event_attributes")
        ]
        assert [item.activity_type.name for item in activities] == [
            "handle_validation_error",
            "get_set_count",
        ]
        arguments = await env.client.data_converter.decode(activities[0].input.payloads)
        assert arguments == [
            {
                "ediReference": "EDI",
                "personId": AP,
                "notification": notification["payload"],
            }
        ]
        await Replayer(workflows=[TransferInWorkflow]).replay_workflow(history)


@pytest.mark.asyncio
async def test_rejection_orders_rejection_package(fixture_file):
    async with running_workflow() as (env, handle):
        await handle.signal(
            TransferInWorkflow.notify,
            event(
                contracts.REJECTED,
                secondaryId="EDI",
                personId=AP,
                causeOfDenial="otherReason",
                denialText="Reason",
            ),
        )
        state = await wait_for(handle, lambda s: "rejection" in s["orders"])
        assert state["rejection"]["denialText"] == "Reason"
        package = state["orders"]["rejection"]["request"]["package"]
        assert package == {
            "packagetype": "pgf41afvisningspakke",
            "ediReference": "EDI",
            "policyOwnerApId": AP,
        }
        await env.sleep(301)
        assert (await handle.result())["state"] == "completed"


@pytest.mark.asyncio
async def test_mismatched_policy_apids_pause(fixture_file):
    async with running_workflow() as (_, handle):
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        other = creation("source2", "c2")
        other["payload"]["secondaryId"] = "different"
        await handle.signal(TransferInWorkflow.notify, other)
        state = await wait_for(handle, lambda s: s["state"] == "needs_review")
        assert not state["mergeRequested"]
        assert "Creation notifications have different AP IDs" in state["issues"]


@pytest.mark.asyncio
async def test_cancel_stops_further_actions(fixture_file):
    async with running_workflow() as (_, handle):
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(
            TransferInWorkflow.notify,
            event(contracts.CANCELLED, secondaryId="EDI", personId=AP),
        )
        result = await handle.result()
        assert result["state"] == "cancelled"
        assert not result["mergeRequested"]
        assert not result["orders"]


def test_business_day_deadline_skips_weekend_and_danish_holiday():
    start = datetime(2026, 12, 23, 10, 30, tzinfo=ZoneInfo("Europe/Copenhagen"))
    result = business_deadline(start, 2).astimezone(ZoneInfo("Europe/Copenhagen"))
    assert result == datetime(
        2026, 12, 28, 10, 30, tzinfo=ZoneInfo("Europe/Copenhagen")
    )


def test_null_set_count_is_a_retryable_failure(fixture_file):
    fixture = json.loads(fixture_file.read_text())
    fixture["set_counts"]["EDI"] = None
    fixture_file.write_text(json.dumps(fixture))
    with pytest.raises(ApplicationError) as excinfo:
        get_set_count("EDI")
    assert not excinfo.value.non_retryable
    assert "null" in str(excinfo.value)


def test_business_day_deadline_preserves_local_time_across_summer_time():
    start = datetime(2026, 3, 27, 10, 30, tzinfo=ZoneInfo("Europe/Copenhagen"))
    result = business_deadline(start, 1).astimezone(ZoneInfo("Europe/Copenhagen"))
    assert result == datetime(2026, 3, 30, 10, 30, tzinfo=ZoneInfo("Europe/Copenhagen"))


@pytest.mark.asyncio
async def test_partial_handoff_orders_only_merged_targets(fixture_file):
    async with running_workflow() as (env, handle):
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(TransferInWorkflow.notify, creation("source2", "c2"))
        await wait_for(handle, lambda s: s["mergeRequested"])
        await handle.signal(TransferInWorkflow.notify, merge("source1", "m1"))
        await wait_for(handle, lambda s: len(s["merges"]) == 1)
        await env.sleep(20 * 86400)
        result = await handle.result()
        assert result["handoff"]
        assert len(result["orders"]) == 1
        assert result["orders"][f"{AP}|123"]["state"] == "complete"


@pytest.mark.asyncio
async def test_null_failure_status_does_not_count_as_success(fixture_file):
    fixture = json.loads(fixture_file.read_text())
    fixture["order_status"]["orderLines"][0]["papyrusXmlGenerationFailure"] = None
    fixture_file.write_text(json.dumps(fixture))
    async with running_workflow() as (env, handle):
        await handle.signal(
            TransferInWorkflow.notify,
            event(contracts.REJECTED, secondaryId="EDI", personId=AP),
        )
        await wait_for(handle, lambda s: bool(s["orders"]))
        await env.sleep(301)
        state = await wait_for(
            handle, lambda s: s["orders"]["rejection"]["checks"] >= 1
        )
        assert state["orders"]["rejection"]["state"] == "pending"


@pytest.mark.asyncio
async def test_failed_output_is_escalated_without_reordering(fixture_file):
    fixture = json.loads(fixture_file.read_text())
    fixture["order_status"]["orderLines"][0]["papyrusXmlGenerationFailure"] = True
    fixture_file.write_text(json.dumps(fixture))
    async with running_workflow() as (env, handle):
        await handle.signal(
            TransferInWorkflow.notify,
            event(contracts.REJECTED, secondaryId="EDI", personId=AP),
        )
        await wait_for(handle, lambda s: bool(s["orders"]))
        await env.sleep(301)
        result = await handle.result()
        assert result["state"] == "needs_review"
        assert result["orders"]["rejection"]["state"] == "failed"
        assert len(result["orders"]) == 1


@pytest.mark.asyncio
async def test_incomplete_output_escalates_and_keeps_checking(fixture_file):
    fixture = json.loads(fixture_file.read_text())
    fixture["order_status"]["complete"] = False
    fixture_file.write_text(json.dumps(fixture))
    async with running_workflow() as (env, handle):
        await handle.signal(
            TransferInWorkflow.notify,
            event(contracts.REJECTED, secondaryId="EDI", personId=AP),
        )
        await wait_for(handle, lambda s: bool(s["orders"]))
        await env.sleep(3 * 86400)
        state = await wait_for(
            handle, lambda s: s["orders"]["rejection"]["checks"] >= 5
        )
        assert state["orders"]["rejection"]["state"] == "pending"
        assert any("Output still incomplete" in task for task in state["tasks"])


@pytest.mark.asyncio
async def test_late_merge_does_not_order_another_package(fixture_file):
    fixture = json.loads(fixture_file.read_text())
    fixture["policy_numbers"][f"{AP}|other"] = "456"
    fixture["order_status"]["complete"] = False
    fixture_file.write_text(json.dumps(fixture))
    async with running_workflow() as (env, handle):
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(TransferInWorkflow.notify, creation("source2", "c2"))
        await wait_for(handle, lambda s: s["mergeRequested"])
        await handle.signal(TransferInWorkflow.notify, merge("source1", "m1"))
        await wait_for(handle, lambda s: len(s["merges"]) == 1)
        await env.sleep(20 * 86400)
        state = await wait_for(handle, lambda s: s["handoff"])
        assert len(state["orders"]) == 1
        await handle.signal(TransferInWorkflow.notify, merge("source2", "m2", "other"))
        state = await wait_for(handle, lambda s: len(s["merges"]) == 2)
        assert len(state["orders"]) == 1


@pytest.mark.asyncio
async def test_rest_to_temporal_rejection_flow(fixture_file):
    async with await WorkflowEnvironment.start_time_skipping() as env:
        with ThreadPoolExecutor(max_workers=4) as executor:
            async with Worker(
                env.client,
                task_queue="transferin-foeniks",
                workflows=[TransferInWorkflow],
                activities=ACTIVITIES,
                activity_executor=executor,
            ):
                app.state.temporal = env.client
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    initial = event(
                        contracts.REQUEST_SENT, secondaryId="EDI", personId=AP
                    )
                    assert (
                        await client.post("/notifications", json=initial)
                    ).status_code == 202
                    assert (
                        await client.post("/notifications", json=initial)
                    ).status_code == 202
                    rejected = event(contracts.REJECTED, secondaryId="EDI", personId=AP)
                    assert (
                        await client.post("/notifications", json=rejected)
                    ).status_code == 202
                    handle = env.client.get_workflow_handle("transfer-in:EDI")
                    await wait_for(handle, lambda s: bool(s["orders"]))
                    await env.sleep(301)
                    result = await handle.result()
                    assert result["state"] == "completed"
                    assert (
                        await client.post("/notifications", json=initial)
                    ).status_code == 202
                    response = await client.get("/cases/EDI")
                    assert response.status_code == 200
                    assert response.json()["orders"]["rejection"]["state"] == "complete"


@pytest.mark.asyncio
async def test_failing_notification_blocks_later_events_until_success():
    attempts = {"count": 0}

    def flaky_set_count(_reference):
        attempts["count"] += 1
        if attempts["count"] <= 4:
            raise ApplicationError(f"transient failure {attempts['count']}")
        return 2

    async with doubles_environment({"get_set_count": flaky_set_count}) as (
        env,
        queue,
        calls,
    ):
        handle = await start_case(env, queue)
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        await handle.signal(
            TransferInWorkflow.notify,
            event(contracts.ACCEPTED, secondaryId="EDI", personId=AP),
        )
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await handle.signal(TransferInWorkflow.notify, creation("source2", "c2"))
        state = await wait_for(
            handle,
            lambda s: s["currentNotification"] is not None
            and s["pendingNotifications"] == 4,
        )
        for _ in range(100):
            if attempts["count"] >= 1:
                break
            await asyncio.sleep(0.05)
        assert attempts["count"] >= 1
        assert state["currentNotification"]["key"] == contracts.READY_FOR_LIFE
        assert "accepted" not in state["milestones"]
        assert state["createdPolicies"] == {}
        assert state["expectedSets"] is None
        for _ in range(30):
            if attempts["count"] >= 5:
                break
            await env.sleep(61)
            await asyncio.sleep(0.2)
        assert attempts["count"] >= 5
        state = await wait_for(handle, lambda s: s["mergeRequested"])
        assert state["expectedSets"] == 2
        assert state["milestones"] == ["requestSent", "readyForLife", "accepted"]
        assert len(state["createdPolicies"]) == 2
        assert state["pendingNotifications"] == 0
        assert state["currentNotification"] is None
        assert state["processingFailure"] is None
        assert calls["get_deadlines"] == 1
        await handle.signal(TransferInWorkflow.notify, merge("source1", "m1"))
        await handle.signal(TransferInWorkflow.notify, merge("source2", "m2"))
        await wait_for(handle, lambda s: len(s["orders"]) == 1)
        await env.sleep(301)
        result = await handle.result()
        assert result["state"] == "completed"
        history, by_name = await scheduled_activities(handle)
        assert len(by_name["get_set_count"]) == 1
        retry = by_name["get_set_count"][0].retry_policy
        assert retry.maximum_attempts == 0
        assert retry.maximum_interval.ToTimedelta() == timedelta(minutes=1)
        assert by_name["order_package"][0].retry_policy.maximum_attempts == 3
        await Replayer(workflows=[TransferInWorkflow]).replay_workflow(history)


@pytest.mark.asyncio
async def test_non_retryable_failure_retains_event_and_stops_consumption():
    def broken(_reference):
        raise ApplicationError("fixture broken", non_retryable=True)

    async with doubles_environment({"get_set_count": broken}) as (env, queue, calls):
        handle = await start_case(env, queue)
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        state = await wait_for(
            handle,
            lambda s: s["processingFailure"] and s["pendingNotifications"] == 1,
        )
        assert state["state"] == "system_error"
        assert state["currentNotification"]["key"] == contracts.READY_FOR_LIFE
        assert state["createdPolicies"] == {}
        assert "fixture broken" in state["processingFailure"]
        assert any("Integration failed" in issue for issue in state["issues"])
        assert calls["get_set_count"] == 1
        await env.sleep(3600)
        state = await handle.query(TransferInWorkflow.status)
        assert calls["get_set_count"] == 1
        assert state["createdPolicies"] == {}
        assert state["state"] == "system_error"
        history = await handle.fetch_history()
        assert len(list(history.events)) < 100


@pytest.mark.asyncio
async def test_cancel_during_retry_backoff_clears_queue_and_completes():
    def always_failing(_reference):
        raise ApplicationError("temporarily down")

    async with doubles_environment({"get_set_count": always_failing}) as (
        env,
        queue,
        calls,
    ):
        handle = await start_case(env, queue)
        await handle.signal(TransferInWorkflow.notify, ready_for_life())
        await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
        await wait_for(handle, lambda s: s["currentNotification"] is not None)
        await handle.signal(
            TransferInWorkflow.notify,
            event(
                contracts.CANCELLED,
                secondaryId="EDI",
                personId=AP,
                reason="customer withdrew",
            ),
        )
        result = await asyncio.wait_for(handle.result(), 15)
        assert result["state"] == "cancelled"
        assert result["cancellation"] == {"reason": "customer withdrew"}
        assert result["pendingNotifications"] == 0
        assert result["currentNotification"] is None
        assert not result["mergeRequested"]
        assert result["orders"] == {}
        assert calls["initiate_merge"] == 0
        assert calls["order_package"] == 0
        assert calls["create_task"] == 0
        history = await handle.fetch_history()
        await Replayer(workflows=[TransferInWorkflow]).replay_workflow(history)


@pytest.mark.asyncio
async def test_cancel_during_in_flight_activity_completes_promptly():
    started = asyncio.Event()
    release = asyncio.Event()

    async def hanging(_reference):
        started.set()
        await release.wait()
        return 2

    try:
        async with doubles_environment({"get_set_count": hanging}) as (
            env,
            queue,
            calls,
        ):
            handle = await start_case(env, queue)
            await handle.signal(TransferInWorkflow.notify, ready_for_life())
            await handle.signal(TransferInWorkflow.notify, creation("source1", "c1"))
            await asyncio.wait_for(started.wait(), 10)
            await handle.signal(
                TransferInWorkflow.notify,
                event(contracts.CANCELLED, secondaryId="EDI", personId=AP),
            )
            result = await asyncio.wait_for(handle.result(), 15)
            assert result["state"] == "cancelled"
            assert result["pendingNotifications"] == 0
            assert calls["initiate_merge"] == 0
            assert calls["order_package"] == 0
    finally:
        release.set()


@pytest.mark.asyncio
async def test_other_case_progresses_while_one_is_retrying():
    def per_reference(reference):
        if reference == "EDI":
            raise ApplicationError("temporarily down")
        return 1

    async with doubles_environment({"get_set_count": per_reference}) as (
        env,
        queue,
        _calls,
    ):
        stuck = await start_case(env, queue)
        await stuck.signal(TransferInWorkflow.notify, ready_for_life())
        other = await start_case(env, queue, "EDI2")
        await other.signal(
            TransferInWorkflow.notify,
            event(contracts.REJECTED, secondaryId="EDI2", personId=AP),
        )
        await wait_for(other, lambda s: bool(s["orders"]))
        await env.sleep(301)
        result = await other.result()
        assert result["state"] == "completed"
        state = await stuck.query(TransferInWorkflow.status)
        assert state["currentNotification"]["key"] == contracts.READY_FOR_LIFE
        assert state["expectedSets"] is None
