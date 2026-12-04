"""Notification validation and case correlation."""

from typing import Any

REQUEST_SENT = "moneyin.p41.requestSent"
ACCEPTED = "moneyin.p41.requestAccepted"
READY_FOR_LIFE = "moneyin.p41.transferReadyForLife"
CANCELLED = "moneyin.p41.requestCancelled"
REJECTED = "moneyin.p41.requestRejected"
ERROR = "moneyin.p41.requestError"
VALIDATION_ERROR = "moneyin.p41.validationError"
REMINDER = "moneyin.p41.reminderSent"
MISSING_PAYMENT = "moneyin.p41.missingPayment"
POLICY_KEYS = {
    "life.commitment.p41.transferInP1",
    "life.commitment.p41.transferInP2",
    "life.commitment.p41.transferInP3",
}
MERGE = "life.commitment.mergePolicies"
P41_KEYS = {
    REQUEST_SENT,
    ACCEPTED,
    READY_FOR_LIFE,
    CANCELLED,
    REJECTED,
    ERROR,
    VALIDATION_ERROR,
    REMINDER,
    MISSING_PAYMENT,
}
SUPPORTED_KEYS = P41_KEYS | POLICY_KEYS | {MERGE}


def required_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def properties(payload: dict[str, Any]) -> dict[str, Any]:
    value = payload.get("additionalProperties")
    if not isinstance(value, dict):
        raise ValueError("additionalProperties must be an object")
    return value


def validate_notification(key: str, payload: dict[str, Any]) -> None:
    if key not in SUPPORTED_KEYS:
        raise ValueError(f"Unsupported notification key: {key}")
    if "key" in payload and payload["key"] != key:
        raise ValueError("Payload key does not match the extracted key")
    required_text(payload.get("secondaryId"), "secondaryId")
    if key in P41_KEYS:
        required_text(payload.get("personId"), "personId")
    if key in POLICY_KEYS:
        required_text(properties(payload).get("ediReference"), "ediReference")
        required_text(payload.get("policyKey"), "policyKey")
        required_text(payload.get("eventId"), "eventId")
    if key == MERGE:
        required_text(payload.get("commandId"), "commandId")
        required_text(payload.get("eventId"), "eventId")
        for field in ("fromPolicyKey", "toPolicyKey"):
            required_text(properties(payload).get(field), field)


def direct_reference(key: str, payload: dict[str, Any]) -> str | None:
    if key in P41_KEYS:
        return required_text(payload.get("secondaryId"), "secondaryId")
    if key in POLICY_KEYS:
        return required_text(properties(payload).get("ediReference"), "ediReference")
    return None


def workflow_id(reference: str) -> str:
    return f"transfer-in:{reference}"
