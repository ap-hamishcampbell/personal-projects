"""Durable transfer-in case workflow."""

from datetime import datetime, timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from transferin_foeniks import contracts

ACTIVITY_TIMEOUT = timedelta(seconds=30)
RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=3)
# Notification processing retries indefinitely with capped backoff so later
# notifications wait behind a transiently failing one instead of being skipped.
NOTIFICATION_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    maximum_attempts=0,
)
DEFAULT_POLL_DELAYS = (300, 900, 3600, 86400)


@workflow.defn
class TransferInWorkflow:
    """Track notifications and coordinate merge, escalation, and output work."""

    @workflow.init
    def __init__(self, initial: dict[str, Any]) -> None:
        """Initialize durable case state from the request-sent event."""
        self.reference = initial["payload"]["secondaryId"]
        self.person_id = initial["payload"]["personId"]
        self.poll_delays = initial.get("pollDelays", DEFAULT_POLL_DELAYS)
        self.events: list[dict[str, Any]] = [initial]
        self.receive_sequence = 0
        self.seen: set[str] = set()
        self.cancelled = False
        self.cancellation: dict[str, Any] | None = None
        self.state = "initialising"
        self.milestones: list[str] = []
        self.rejection: dict[str, Any] | None = None
        self.expected: int | None = None
        self.policies: dict[str, str] = {}
        self.merges: dict[str, dict[str, Any]] = {}
        self.first_received: str | None = None
        self.deadlines: list[str] = []
        self.merge_requested = False
        self.reminded = False
        self.handoff = False
        self.output_started = False
        self.orders: dict[str, dict[str, Any]] = {}
        self.issues: list[str] = []
        self.blocked = False
        self.alerted: set[str] = set()
        self.active: dict[str, Any] | None = None
        self.processing_failed: str | None = None

    @workflow.signal
    def notify(self, event: dict[str, Any]) -> None:
        """Record a notification for deterministic processing by the workflow."""
        if self.cancelled:
            return
        if event["key"] == contracts.CANCELLED:
            payload = event["payload"]
            self.cancellation = {
                name: payload[name]
                for name in ("reason", "cancellationReason", "description")
                if name in payload
            }
            # Business cancellation bypasses the queue: stop automatic
            # processing and discard pending notifications.
            self.cancelled = True
            self.events.clear()
            return
        event["receivedAt"] = workflow.now().isoformat()
        self.receive_sequence += 1
        event["receiveSequence"] = self.receive_sequence
        self.events.append(event)

    @workflow.query
    def status(self) -> dict[str, Any]:
        """Return the current case observations and integration status."""
        pending = len(self.events)
        if self.active is not None and pending:
            pending -= 1
        return {
            "ediReference": self.reference,
            "state": self.state,
            "milestones": self.milestones,
            "rejection": self.rejection,
            "cancellation": self.cancellation,
            "expectedSets": self.expected,
            "createdPolicies": self.policies,
            "merges": self.merges,
            "mergeRequested": self.merge_requested,
            "handoff": self.handoff,
            "orders": self.orders,
            "issues": self.issues,
            "tasks": sorted(self.alerted),
            "deadlines": self.deadlines,
            "currentNotification": self.active,
            "pendingNotifications": pending,
            "processingFailure": self.processing_failed,
        }

    async def call(
        self,
        name: str,
        argument: Any,
        retry: RetryPolicy = RETRY,
        interruptible: bool = True,
    ) -> Any:
        """Run an activity, abandoning the wait when the case is cancelled.

        Returns ``None`` without a result when business cancellation interrupts
        an interruptible call. Cancellation cannot undo a side effect the
        external system already accepted.
        """
        if interruptible and self.cancelled:
            return None
        handle = workflow.start_activity(
            name, argument, start_to_close_timeout=ACTIVITY_TIMEOUT, retry_policy=retry
        )
        if interruptible:
            await workflow.wait_condition(lambda: handle.done() or self.cancelled)
            if not handle.done():
                handle.cancel()
                return None
        return await handle

    async def alert(self, reason: str, interruptible: bool = True) -> None:
        """Create at most one simulated escalation task for a given reason."""
        if reason in self.alerted:
            return
        await self.call(
            "create_task",
            {"ediReference": self.reference, "reason": reason},
            interruptible=interruptible,
        )
        if interruptible and self.cancelled:
            return
        self.alerted.add(reason)

    async def fail(self, reason: str) -> None:
        """Block automated progression and raise a review task for an issue."""
        if reason not in self.issues:
            self.issues.append(reason)
        self.state = "needs_review"
        self.blocked = True
        await self.alert(reason)

    def complete_merges(self) -> bool:
        """Check that every created policy has a recorded merge."""
        return (
            self.expected is not None
            and len(self.policies) == self.expected
            and set(self.policies) == set(self.merges)
        )

    async def process_event(self, event: dict[str, Any]) -> None:
        """Apply one notification to the accumulated transfer case state.

        The caller acknowledges the event (removes it from the queue and marks
        its event ID as seen) only after this returns without an error.
        """
        key, payload = event["key"], event["payload"]
        event_id = payload.get("eventId")
        if event_id and event_id in self.seen:
            return
        if key == contracts.REQUEST_SENT:
            if "requestSent" not in self.milestones:
                self.milestones.append("requestSent")
            self.state = "requested"
        elif key == contracts.ACCEPTED:
            if "accepted" not in self.milestones:
                self.milestones.append("accepted")
            self.state = "accepted"
        elif key == contracts.READY_FOR_LIFE:
            if "readyForLife" not in self.milestones:
                self.milestones.append("readyForLife")
                self.state = "processing"
                self.expected = await self.call(
                    "get_set_count", self.reference, retry=NOTIFICATION_RETRY
                )
                if self.cancelled:
                    return
                if len(self.policies) > self.expected:
                    await self.fail("More policies created than the initial SET count")
        elif key == contracts.REJECTED:
            if self.rejection is None:
                self.rejection = {
                    "causeOfDenial": payload.get("causeOfDenial"),
                    "denialText": payload.get("denialText"),
                }
            self.state = "rejected"
        elif key == contracts.ERROR:
            await self.fail("Føniks reported a request error")
        elif key == contracts.VALIDATION_ERROR:
            self.state = "processing_error"
            reason = payload.get("description") or (
                "Føniks Money In reported a P41 response validation error"
            )
            if reason not in self.issues:
                self.issues.append(reason)
            await self.call(
                "handle_validation_error",
                {
                    "ediReference": self.reference,
                    "personId": self.person_id,
                    "notification": payload,
                },
                retry=NOTIFICATION_RETRY,
            )
        elif key in {contracts.REMINDER, contracts.MISSING_PAYMENT}:
            self.milestones.append(key)
        elif key in contracts.POLICY_KEYS:
            ap_id, policy = payload["secondaryId"], payload["policyKey"]
            if self.policies and ap_id not in self.policies.values():
                await self.fail("Creation notifications have different AP IDs")
                return
            self.policies[policy] = ap_id
            if self.first_received is None:
                self.first_received = event["receivedAt"]
                self.deadlines = await self.call(
                    "get_deadlines", self.first_received, retry=NOTIFICATION_RETRY
                )
                if self.cancelled:
                    return
            if self.expected is not None and len(self.policies) > self.expected:
                await self.fail("More policies created than the initial SET count")
            else:
                self.state = "collecting_policies"
        elif key == contracts.MERGE:
            props = payload["additionalProperties"]
            source, target = props["fromPolicyKey"], props["toPolicyKey"]
            ap_id = payload["secondaryId"]
            if source not in self.policies or self.policies[source] != ap_id:
                await self.fail("Merge source does not match a created policy")
                return
            number = await self.call(
                "get_policy_number",
                {"apId": ap_id, "policyKey": target},
                retry=NOTIFICATION_RETRY,
            )
            if self.cancelled:
                return
            previous = self.merges.get(source)
            if previous and (previous["target"] != target or previous["apId"] != ap_id):
                await self.fail("Conflicting merge destinations for a source policy")
                return
            self.merges[source] = {
                "target": target,
                "apId": ap_id,
                "policyNumber": number,
                "eventId": event_id,
                "receivedAt": event["receivedAt"],
                "receiveSequence": event["receiveSequence"],
            }

    async def start_order(self, key: str, package: dict[str, Any], owner: str) -> None:
        """Create one output order and schedule its first status check."""
        if key in self.orders or self.cancelled:
            return
        request = {
            "operationId": f"{self.reference}:{key}",
            "documentOwnerApId": owner,
            "package": package,
        }
        order_id = await self.call("order_package", request)
        if self.cancelled:
            return
        self.orders[key] = {
            "orderId": order_id,
            "request": request,
            "state": "pending",
            "checks": 0,
            "nextCheck": (
                workflow.now() + timedelta(seconds=self.poll_delays[0])
            ).isoformat(),
        }

    async def start_outputs(self) -> None:
        """Request rejection output or one welcome package per target policy."""
        if self.output_started:
            return
        self.output_started = True
        self.state = "awaiting_output"
        if self.rejection is not None:
            await self.start_order(
                "rejection",
                {
                    "packagetype": "pgf41afvisningspakke",
                    "ediReference": self.reference,
                    "policyOwnerApId": self.person_id,
                },
                self.person_id,
            )
            return
        targets: dict[str, dict[str, Any]] = {}
        for merge in self.merges.values():
            target = f"{merge['apId']}|{merge['policyNumber']}"
            previous = targets.get(target)
            if (
                previous is None
                or merge["receiveSequence"] > previous["receiveSequence"]
            ):
                targets[target] = merge
        for target, merge in targets.items():
            if self.cancelled:
                break
            await self.start_order(
                target,
                {
                    "packagetype": "pgf41overfoerselindpakke",
                    "ediReference": self.reference,
                    "policyNumber": merge["policyNumber"],
                    "policyOwnerApId": merge["apId"],
                    "eventId": merge["eventId"],
                },
                merge["apId"],
            )

    async def check_orders(self) -> None:
        """Poll due orders and classify success, failure, or continued waiting."""
        for order in self.orders.values():
            if self.cancelled:
                return
            if order["state"] != "pending":
                continue
            if workflow.now() < datetime.fromisoformat(order["nextCheck"]):
                continue
            result = await self.call("get_order_status", order["orderId"])
            if self.cancelled:
                return
            lines = result.get("orderLines")
            if (
                not isinstance(result.get("complete"), bool)
                or not isinstance(lines, list)
                or not lines
                or any(not isinstance(line, dict) for line in lines)
            ):
                await self.fail("Output status is missing valid order lines or status")
                return
            failures = [line.get("papyrusXmlGenerationFailure") for line in lines]
            if any(
                value is not True and value is not False and value is not None
                for value in failures
            ):
                await self.fail("Output status has an invalid generation failure value")
                return
            if any(value is True for value in failures):
                order["state"] = "failed"
                await self.alert(f"Output generation failed: {order['orderId']}")
                self.issues.append(f"Output generation failed: {order['orderId']}")
            elif result.get("complete") is True and all(
                value is False for value in failures
            ):
                order["state"] = "complete"
            else:
                order["checks"] += 1
                if order["checks"] >= len(self.poll_delays):
                    await self.alert(f"Output still incomplete: {order['orderId']}")
                index = min(order["checks"], len(self.poll_delays) - 1)
                order["nextCheck"] = (
                    workflow.now() + timedelta(seconds=self.poll_delays[index])
                ).isoformat()

    def next_wait(self) -> float | None:
        """Return time until the next merge escalation or output status check."""
        times = [
            datetime.fromisoformat(order["nextCheck"])
            for order in self.orders.values()
            if order["state"] == "pending"
        ]
        if self.deadlines and not self.handoff and not self.output_started:
            times.append(
                datetime.fromisoformat(self.deadlines[1 if self.reminded else 0])
            )
        if not times:
            return None
        return max(0.001, (min(times) - workflow.now()).total_seconds())

    @workflow.run
    async def run(self, initial: dict[str, Any]) -> dict[str, Any]:
        """Consume events, orchestrate activities, and finish or await more work."""
        while True:
            if self.cancelled:
                self.state = "cancelled"
                self.active = None
                if self.merge_requested or self.output_started:
                    try:
                        await self.alert(
                            "Cancellation: review prior or in-flight actions",
                            interruptible=False,
                        )
                    except ActivityError as exc:
                        reason = f"Cancellation review task failed: {exc.cause or exc}"
                        if reason not in self.issues:
                            self.issues.append(reason)
                return self.status()

            if self.events and self.processing_failed is None:
                # Keep the queue head until processing succeeds so a failure
                # retains the event and blocks later notifications (FIFO).
                event = self.events[0]
                if "receivedAt" not in event:
                    event["receivedAt"] = workflow.now().isoformat()
                self.active = {
                    "key": event["key"],
                    "receiveSequence": event.get("receiveSequence", 0),
                }
                try:
                    await self.process_event(event)
                except ActivityError as exc:
                    reason = f"Integration failed: {exc.cause or exc}"
                    if reason not in self.issues:
                        self.issues.append(reason)
                    self.processing_failed = reason
                    self.state = "system_error"
                else:
                    if not self.cancelled:
                        if self.events and self.events[0] is event:
                            self.events.pop(0)
                        event_id = event["payload"].get("eventId")
                        if event_id:
                            self.seen.add(event_id)
                        self.active = None
                continue

            if not self.blocked and self.processing_failed is None:
                try:
                    if self.rejection is not None and not self.output_started:
                        await self.start_outputs()
                    elif self.expected is not None and not self.rejection:
                        if (
                            len(self.policies) == self.expected
                            and not self.merge_requested
                            and not self.output_started
                        ):
                            self.merge_requested = True
                            self.state = "merging"
                            await self.call(
                                "initiate_merge",
                                {
                                    "ediReference": self.reference,
                                    "apId": next(iter(self.policies.values())),
                                },
                            )
                            if self.cancelled or self.events:
                                continue
                        if self.complete_merges() and not self.output_started:
                            await self.start_outputs()
                    if self.deadlines and not self.output_started:
                        now = workflow.now()
                        if not self.reminded and now >= datetime.fromisoformat(
                            self.deadlines[0]
                        ):
                            await self.alert("Transfer policies require merging")
                            self.reminded = True
                            if self.cancelled or self.events:
                                continue
                        if now >= datetime.fromisoformat(self.deadlines[1]):
                            await self.alert(
                                "Handle remaining transfer output manually"
                            )
                            if self.cancelled or self.events:
                                continue
                            self.handoff = True
                            await self.start_outputs()
                    await self.check_orders()
                    if self.cancelled or self.events:
                        continue
                    if self.output_started and all(
                        order["state"] != "pending" for order in self.orders.values()
                    ):
                        self.state = "needs_review" if self.issues else "completed"
                        return self.status()
                except ActivityError as exc:
                    reason = f"Integration failed: {exc.cause or exc}"
                    if reason not in self.issues:
                        self.issues.append(reason)
                    self.state = "system_error"
                    self.blocked = True

            paused = self.blocked or self.processing_failed is not None
            timeout = None if paused else self.next_wait()
            try:
                await workflow.wait_condition(
                    lambda: self.cancelled
                    or (bool(self.events) and self.processing_failed is None),
                    timeout=timeout,
                )
            except TimeoutError:
                pass
