import json

import httpx
import pytest
from temporalio.service import RPCError, RPCStatusCode

from transferin_foeniks import contracts
from transferin_foeniks.api import app


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("key", "notification_type", "description"),
    [
        (
            "moneyin.p41.transferReadyForLife",
            "P41TransferDispatchedToLifeNotification",
            "P41 transfer dispatched to Life.",
        ),
        (
            "moneyin.p41.validationError",
            "P41Notification",
            "P41 transfer failed with validation issue: companyUnknown",
        ),
    ],
)
async def test_response_processing_event_routes_to_existing_case(
    key, notification_type, description
):
    fake = FakeClient()
    app.state.temporal = fake
    ready = {
        "key": key,
        "payload": {
            "_type": notification_type,
            "description": description,
            "key": key,
            "personId": "TESTPersonSuccess1",
            "secondaryId": "Success1",
        },
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.post("/notifications", json=ready)).status_code == 503
        fake.cases.add("transfer-in:Success1")
        response = await client.post("/notifications", json=ready)
        assert response.status_code == 202
        assert response.json()["ediReference"] == "Success1"
        assert fake.signals == [("transfer-in:Success1", ready)]
        del ready["payload"]["personId"]
        assert (await client.post("/notifications", json=ready)).status_code == 422


class Handle:
    def __init__(self, client, workflow_id):
        self.client = client
        self.workflow_id = workflow_id

    async def signal(self, _method, event):
        if self.workflow_id not in self.client.cases:
            raise RPCError("Missing case", RPCStatusCode.NOT_FOUND, b"")
        self.client.signals.append((self.workflow_id, event))


class FakeClient:
    def __init__(self):
        self.cases = set()
        self.signals = []

    async def start_workflow(self, _run, _event, *, id, **_kwargs):
        self.cases.add(id)

    def get_workflow_handle(self, workflow_id):
        return Handle(self, workflow_id)


@pytest.mark.asyncio
async def test_ingress_routes_and_retries_unknown_case(tmp_path, monkeypatch):
    fixture = tmp_path / "fixture.json"
    fixture.write_text(
        json.dumps({"merge_references": {"ap|command": "EDI"}}), encoding="utf-8"
    )
    monkeypatch.setenv("TRANSFERIN_FIXTURE", str(fixture))
    fake = FakeClient()
    app.state.temporal = fake
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        rejected = {
            "key": contracts.REJECTED,
            "payload": {"personId": "person", "secondaryId": "EDI"},
        }
        assert (await client.post("/notifications", json=rejected)).status_code == 503
        sent = {
            "key": contracts.REQUEST_SENT,
            "payload": {"personId": "person", "secondaryId": "EDI"},
        }
        assert (await client.post("/notifications", json=sent)).status_code == 202
        merge = {
            "key": contracts.MERGE,
            "payload": {
                "secondaryId": "ap",
                "eventId": "event",
                "commandId": "command",
                "additionalProperties": {"fromPolicyKey": "a", "toPolicyKey": "b"},
            },
        }
        response = await client.post("/notifications", json=merge)
        assert response.status_code == 202
        assert fake.signals[0][0] == "transfer-in:EDI"
        merge["payload"]["commandId"] = "missing"
        assert (await client.post("/notifications", json=merge)).status_code == 503
        sent["payload"]["key"] = contracts.REJECTED
        assert (await client.post("/notifications", json=sent)).status_code == 422
