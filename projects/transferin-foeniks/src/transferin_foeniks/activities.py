"""Local test doubles for external integrations."""

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5
from zoneinfo import ZoneInfo

import holidays
from temporalio import activity
from temporalio.exceptions import ApplicationError


def fixture() -> dict[str, Any]:
    """Load the local JSON fixture used by integration test doubles."""
    path = Path(os.environ.get("TRANSFERIN_FIXTURE", "fixtures.json"))
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ApplicationError(f"Cannot read test-double fixture: {exc}") from exc
    if not isinstance(data, dict):
        raise ApplicationError("Test-double fixture must be a JSON object")
    return data


def fixture_value(section: str, key: str) -> Any:
    """Return one required fixture value or fail with an explicit error."""
    values = fixture().get(section)
    if not isinstance(values, dict) or key not in values:
        raise ApplicationError(f"Missing test-double fixture: {section}[{key}]")
    return values[key]


def resolve_merge_reference(ap_id: str, command_id: str) -> str:
    """Resolve a merge event to its EDI reference from the local fixture."""
    value = fixture_value("merge_references", f"{ap_id}|{command_id}")
    if not isinstance(value, str) or not value:
        raise ApplicationError("Merge fixture must contain an EDI reference")
    return value


def business_deadline(start: datetime, days: int) -> datetime:
    """Add Danish business days while preserving Copenhagen wall-clock time."""
    zone = ZoneInfo("Europe/Copenhagen")
    local = start.astimezone(zone)
    day = local.date()
    calendar = holidays.country_holidays("DK")
    remaining = days
    while remaining:
        day += timedelta(days=1)
        if day.weekday() < 5 and day not in calendar:
            remaining -= 1
    result = datetime.combine(day, local.timetz().replace(tzinfo=None), zone)
    if result.astimezone(UTC).astimezone(zone).replace(tzinfo=None) != result.replace(
        tzinfo=None
    ):
        raise ValueError("Deadline falls in a nonexistent local time")
    return result.astimezone(UTC)


@activity.defn
def get_set_count(reference: str) -> int:
    """Look up and validate the expected transfer SET count."""
    count = fixture_value("set_counts", reference)
    if count is None:
        # The external system returns null for the saved response when it has
        # data issues. Treat it as a transient failure so the lookup repeats
        # until a valid count is returned.
        raise ApplicationError(
            "SET count is null (external data issue); retrying until a value exists"
        )
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= 10:
        raise ApplicationError("Expected SET count must be between 1 and 10")
    return count


@activity.defn
def get_deadlines(first_received: str) -> list[str]:
    """Calculate the six- and nine-business-day case deadlines."""
    start = datetime.fromisoformat(first_received)
    if start.tzinfo is None:
        raise ApplicationError("First notification timestamp must be timezone-aware")
    return [business_deadline(start, days).isoformat() for days in (6, 9)]


@activity.defn
def initiate_merge(request: dict[str, str]) -> str:
    """Simulate sending the transfer and AP ID to the future merge service."""
    activity.logger.info("Simulated merge initiation for %s", request["ediReference"])
    return "accepted"


@activity.defn
def get_policy_number(request: dict[str, str]) -> str:
    """Look up a destination policy number using the AP ID and policy key."""
    number = fixture_value(
        "policy_numbers", f"{request['apId']}|{request['policyKey']}"
    )
    if not isinstance(number, str) or not number:
        raise ApplicationError("Policy-number fixture must be a non-empty string")
    return number


@activity.defn
def order_package(request: dict[str, Any]) -> str:
    """Simulate an Opus package order and return its deterministic test ID."""
    activity.logger.info("Simulated output order for %s", request["operationId"])
    return str(uuid5(NAMESPACE_URL, request["operationId"]))


@activity.defn
def get_order_status(order_id: str) -> dict[str, Any]:
    """Return the configured simulated output-order status."""
    value = fixture().get("order_status")
    if not isinstance(value, dict) or not isinstance(value.get("complete"), bool):
        raise ApplicationError("Missing or invalid order_status fixture")
    if not isinstance(value.get("orderLines"), list):
        raise ApplicationError("order_status.orderLines must be an array")
    return value


@activity.defn
def create_task(request: dict[str, str]) -> None:
    """Simulate a Panorama task by recording its reason in worker logs."""
    activity.logger.warning("Simulated Panorama task: %s", request["reason"])


@activity.defn
def handle_validation_error(request: dict[str, Any]) -> None:
    """Record a P41 response validation error without external side effects."""
    # Could notify a casehandler or automate handling of certain validation errors.
    activity.logger.warning(
        "Simulated P41 validation error handling for %s: %s",
        request["ediReference"],
        request["notification"],
    )


ACTIVITIES = [
    get_set_count,
    get_deadlines,
    initiate_merge,
    get_policy_number,
    order_package,
    get_order_status,
    create_task,
    handle_validation_error,
]
