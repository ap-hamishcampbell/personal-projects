"""Local REST ingress for the event router."""

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel
from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from transferin_foeniks import contracts
from transferin_foeniks.activities import resolve_merge_reference
from transferin_foeniks.workflow import TransferInWorkflow

TASK_QUEUE = "transferin-foeniks"


def poll_delays() -> list[int]:
    """Read and validate the four configurable output polling delays."""
    raw = os.environ.get("TRANSFERIN_POLL_DELAYS_SECONDS", "300,900,3600,86400")
    try:
        delays = [int(value) for value in raw.split(",")]
    except ValueError as exc:
        raise ValueError(
            "TRANSFERIN_POLL_DELAYS_SECONDS must contain integers"
        ) from exc
    if len(delays) != 4 or any(value <= 0 for value in delays):
        raise ValueError(
            "TRANSFERIN_POLL_DELAYS_SECONDS must have four positive values"
        )
    return delays


class EventEnvelope(BaseModel):
    key: str
    payload: dict[str, Any]


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.temporal = await Client.connect(
        os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    )
    yield


app = FastAPI(title="Transfer In prototype", lifespan=lifespan)


@app.post("/notifications", status_code=202)
async def notification(event: EventEnvelope, request: Request) -> dict[str, str]:
    """Validate, correlate, and durably route a Føniks event to its case."""
    try:
        contracts.validate_notification(event.key, event.payload)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    reference = contracts.direct_reference(event.key, event.payload)
    if reference is None:
        try:
            reference = await asyncio.to_thread(
                resolve_merge_reference,
                event.payload["secondaryId"],
                event.payload["commandId"],
            )
        except ApplicationError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    client: Client = request.app.state.temporal
    envelope = {"key": event.key, "payload": event.payload}
    try:
        if event.key == contracts.REQUEST_SENT:
            try:
                envelope["pollDelays"] = poll_delays()
            except ValueError as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            try:
                await client.start_workflow(
                    TransferInWorkflow.run,
                    envelope,
                    id=contracts.workflow_id(reference),
                    task_queue=TASK_QUEUE,
                    id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                )
            except WorkflowAlreadyStartedError:
                pass
        else:
            await client.get_workflow_handle(contracts.workflow_id(reference)).signal(
                TransferInWorkflow.notify, envelope
            )
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            raise HTTPException(
                status_code=503,
                detail="Case not found or already closed; retry or reconcile",
            ) from exc
        raise HTTPException(status_code=503, detail="Temporal delivery failed") from exc
    return {"ediReference": reference, "status": "accepted"}


@app.get("/cases/{reference}")
async def case_status(reference: str, request: Request) -> dict[str, Any]:
    """Query the Temporal workflow's current transfer case status."""
    client: Client = request.app.state.temporal
    try:
        return await client.get_workflow_handle(contracts.workflow_id(reference)).query(
            TransferInWorkflow.status
        )
    except RPCError as exc:
        if exc.status == RPCStatusCode.NOT_FOUND:
            raise HTTPException(status_code=404, detail="Case not found") from exc
        raise HTTPException(status_code=503, detail="Temporal query failed") from exc
