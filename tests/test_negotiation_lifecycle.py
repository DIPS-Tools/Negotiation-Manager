"""Offline regression tests; no real databases, Kafka or contract writes."""
import asyncio
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from bson import ObjectId
from fastapi import HTTPException

from negotiation_lifecycle.adapters import ContractServiceAdapter, LifecycleEffectsAdapter
from negotiation_lifecycle.domain import TRANSITIONS, Conflict, Forbidden, DependencyUnavailable
from negotiation_lifecycle.http import execute_lifecycle
from negotiation_lifecycle.repository import MongoNegotiationRepository
from negotiation_lifecycle.service import LifecycleService


NID, CONSUMER, PROVIDER, CONTRACT = [ObjectId() for _ in range(4)]


class Collection:
    """Model atomic Mongo query matching for deterministic race/failure tests."""
    def __init__(self, state="offered", string_ids=False):
        self.doc = {"_id": NID, "consumer_id": str(CONSUMER) if string_ids else CONSUMER,
                    "provider_id": str(PROVIDER) if string_ids else PROVIDER,
                    "negotiation_status": state, "negotiations": [ObjectId()],
                    "negotiation_contracts": [CONTRACT]}
        self.before_update = None

    async def find_one(self, query):
        return deepcopy(self.doc) if self.doc and self.doc["_id"] == query["_id"] else None

    async def update_one(self, query, update):
        if self.before_update:
            self.before_update(self.doc)
            self.before_update = None
        for key, expected in query.items():
            if isinstance(expected, dict) and "$exists" in expected:
                matches = (key in self.doc) == expected["$exists"]
            else:
                matches = self.doc.get(key) == expected
            if not matches:
                return SimpleNamespace(matched_count=0)
        for key, value in update.get("$set", {}).items():
            if "." in key:
                parent, child = key.split(".")
                self.doc[parent][child] = deepcopy(value)
            else:
                self.doc[key] = deepcopy(value)
        for key, value in update.get("$inc", {}).items():
            self.doc[key] = self.doc.get(key, 0) + value
        for key, value in update.get("$push", {}).items():
            self.doc.setdefault(key, []).append(deepcopy(value))
        return SimpleNamespace(matched_count=1)


def fixture(state="offered", string_ids=False):
    collection = Collection(state, string_ids)
    contracts, effects = AsyncMock(), AsyncMock()
    service = LifecycleService(MongoNegotiationRepository(collection), contracts, effects)
    return collection, contracts, effects, service


def run(coro):
    return asyncio.run(coro)


@pytest.mark.parametrize("action,state", [(a, s) for a, rule in TRANSITIONS.items() for s in rule.sources])
@pytest.mark.parametrize("string_ids", [False, True])
def test_allowed_transitions_and_response_compatibility(action, state, string_ids):
    collection, contracts, effects, service = fixture(state, string_ids)
    rule = TRANSITIONS[action]
    actor = PROVIDER if rule.role == "provider" else CONSUMER
    result = run(service.execute(action, str(NID), str(actor), "token"))
    assert result == {"message": rule.message, "negotiation_id": str(NID),
                      "negotiation_status": rule.target,
                      **({"finalized_contract": str(CONTRACT)} if action == "finalize" else {})}
    assert collection.doc["negotiation_status"] == rule.target
    assert collection.doc["lifecycle_history"][0]["actor_id"] == str(actor)
    assert collection.doc["lifecycle_effects"]["pending"] is False
    effects.apply.assert_awaited_once()
    if action in {"verify", "finalize"}:
        contracts.require_signed_contract.assert_awaited_once_with(str(CONTRACT), action, "token")
    else:
        contracts.require_signed_contract.assert_not_called()


@pytest.mark.parametrize("action", list(TRANSITIONS))
def test_outsider_cannot_change_state(action):
    collection, contracts, effects, service = fixture(next(iter(TRANSITIONS[action].sources)))
    before = deepcopy(collection.doc)
    with pytest.raises(Forbidden):
        run(service.execute(action, str(NID), str(ObjectId()), "token"))
    assert collection.doc == before
    effects.apply.assert_not_called()
    contracts.require_signed_contract.assert_not_called()


@pytest.mark.parametrize("action", ["accept", "agree", "verify", "finalize"])
def test_wrong_participant_role(action):
    collection, _, _, service = fixture(next(iter(TRANSITIONS[action].sources)))
    actor = PROVIDER if TRANSITIONS[action].role == "consumer" else CONSUMER
    with pytest.raises(Forbidden):
        run(service.execute(action, str(NID), str(actor)))
    assert "lifecycle_history" not in collection.doc


@pytest.mark.parametrize("action,state", [
    (action, state) for action, rule in TRANSITIONS.items()
    for state in ["draft", "requested", "offered", "accepted", "agreed", "verified", "finalized", "terminated", "unknown"]
    if state not in rule.sources
])
def test_invalid_transitions(action, state):
    collection, _, effects, service = fixture(state)
    actor = PROVIDER if TRANSITIONS[action].role == "provider" else CONSUMER
    with pytest.raises(Conflict):
        run(service.execute(action, str(NID), str(actor)))
    assert collection.doc["negotiation_status"] == state
    effects.apply.assert_not_called()


@pytest.mark.parametrize("action,state,actor", [("verify", "agreed", CONSUMER), ("finalize", "verified", PROVIDER)])
def test_missing_contract_cannot_change_state(action, state, actor):
    collection, contracts, effects, service = fixture(state)
    collection.doc["negotiation_contracts"] = []
    with pytest.raises(Conflict):
        run(service.execute(action, str(NID), str(actor), "token"))
    assert collection.doc["negotiation_status"] == state
    contracts.require_signed_contract.assert_not_called()
    effects.apply.assert_not_called()


@pytest.mark.parametrize("error", [Conflict("unsigned"), DependencyUnavailable("offline"), Forbidden("denied")])
def test_contract_failure_precedes_finalization_write(error):
    collection, contracts, effects, service = fixture("verified")
    contracts.require_signed_contract.side_effect = error
    with pytest.raises(type(error)):
        run(service.execute("finalize", str(NID), str(PROVIDER), "token"))
    assert collection.doc["negotiation_status"] == "verified"
    assert "lifecycle_history" not in collection.doc
    effects.apply.assert_not_called()


@pytest.mark.parametrize("field,value", [
    ("negotiation_status", "terminated"), ("provider_id", ObjectId()),
    ("consumer_id", ObjectId()), ("negotiations", [ObjectId()]),
    ("negotiation_contracts", [ObjectId()]), ("lifecycle_revision", 9),
])
def test_concurrent_changes_reject_stale_decision(field, value):
    collection, _, effects, service = fixture()
    collection.before_update = lambda doc: doc.update({field: value})
    with pytest.raises(Conflict):
        run(service.execute("accept", str(NID), str(CONSUMER)))
    assert "lifecycle_history" not in collection.doc
    effects.apply.assert_not_called()


def test_duplicate_request_has_one_write_and_one_effect():
    collection, _, effects, service = fixture()
    first = run(service.execute("accept", str(NID), str(CONSUMER)))
    assert run(service.execute("accept", str(NID), str(CONSUMER))) == first
    assert len(collection.doc["lifecycle_history"]) == 1
    assert collection.doc["lifecycle_revision"] == 1
    effects.apply.assert_awaited_once()


def test_failed_followup_is_retryable_and_blocks_next_transition():
    collection, _, effects, service = fixture()
    effects.apply.side_effect = RuntimeError("failed")
    with pytest.raises(DependencyUnavailable, match="State saved"):
        run(service.execute("accept", str(NID), str(CONSUMER)))
    assert collection.doc["negotiation_status"] == "accepted"
    assert collection.doc["lifecycle_effects"]["pending"]
    with pytest.raises(Conflict, match="previous"):
        run(service.execute("agree", str(NID), str(PROVIDER)))
    effects.apply.side_effect = None
    run(service.execute("accept", str(NID), str(CONSUMER)))
    assert not collection.doc["lifecycle_effects"]["pending"]
    assert len(collection.doc["lifecycle_history"]) == 1


def test_full_negotiation_lifecycle():
    collection, _, _, service = fixture()
    for action, actor in [("accept", CONSUMER), ("agree", PROVIDER), ("verify", CONSUMER), ("finalize", PROVIDER)]:
        run(service.execute(action, str(NID), str(actor), "token"))
    assert collection.doc["negotiation_status"] == "finalized"
    assert [e["action"] for e in collection.doc["lifecycle_history"]] == ["accept", "agree", "verify", "finalize"]


@pytest.mark.parametrize("identifier,status", [("bad-id", 400), (str(ObjectId()), 404)])
def test_identifier_errors_are_http_client_errors(identifier, status):
    _, _, _, service = fixture()
    with pytest.raises(HTTPException) as error:
        run(execute_lifecycle(service, "accept", identifier, str(CONSUMER)))
    assert error.value.status_code == status


def test_unexpected_errors_are_sanitized():
    service = AsyncMock()
    service.execute.side_effect = RuntimeError("private connection credentials")
    with pytest.raises(HTTPException) as error:
        run(execute_lifecycle(service, "accept", str(NID), str(CONSUMER)))
    assert error.value.status_code == 500
    assert "private" not in error.value.detail


@pytest.mark.parametrize("status,payload,action,error", [
    (200, {"consumer_signature": "signed"}, "verify", None),
    (200, {"consumer_signature": "signed", "provider_signature": "signed"}, "finalize", None),
    (200, {"consumer_signature": "signed"}, "finalize", Conflict),
    (200, {"consumer_signature": " "}, "verify", Conflict),
    (404, {}, "finalize", Conflict), (403, {}, "finalize", Forbidden),
    (500, {}, "finalize", DependencyUnavailable), (200, [], "finalize", DependencyUnavailable),
])
def test_contract_adapter_forwards_identity_and_validates(status, payload, action, error):
    def handler(request):
        assert request.headers["authorization"] == "Bearer test-token"
        assert request.url.path == f"/contract/get_contract/{CONTRACT}"
        return httpx.Response(status, json=payload)
    adapter = ContractServiceAdapter("https://contracts.example", httpx.MockTransport(handler))
    call = adapter.require_signed_contract(str(CONTRACT), action, "test-token")
    if error:
        with pytest.raises(error):
            run(call)
    else:
        run(call)


def test_effect_adapter_preserves_contract_notification_flag():
    update, publish = AsyncMock(), AsyncMock()
    adapter = LifecycleEffectsAdapter(update, publish)
    result = {"negotiation_status": "finalized"}
    run(adapter.apply(str(NID), result))
    update.assert_awaited_once_with(str(NID))
    publish.assert_awaited_once_with("update", result, doContractsKafkaPush=True)


def test_real_api_routes_delegate_and_preserve_authentication(monkeypatch):
    # Import the production app with only infrastructure constructors replaced.
    # The actual route functions, dependency resolution and error mapping run.
    monkeypatch.setenv("MONGO_PORT", "27017")
    monkeypatch.setenv("MONGO_HOST", "localhost")
    with patch("motor.motor_asyncio.AsyncIOMotorClient"), patch("confluent_kafka.Producer"):
        import negotiation_secure_api as api

    collection, _, _, service = fixture()
    actor = {"id": CONSUMER}
    async def authenticated():
        return SimpleNamespace(id=str(actor["id"]))
    api.app.dependency_overrides[api.verify_access_token_and_resolve_user] = authenticated
    api.app.dependency_overrides[api.get_lifecycle_service] = lambda: service

    async def scenario():
        transport = httpx.ASGITransport(app=api.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            path = f"/negotiation/consumer/accept/{NID}"
            assert (await client.post(path)).status_code == 401
            headers = {"Authorization": "Bearer test-token"}
            actor["id"] = PROVIDER
            assert (await client.post(path, headers=headers)).status_code == 403
            actor["id"] = CONSUMER
            assert (await client.post(path, headers=headers)).status_code == 200
            assert (await client.post(f"/negotiation/consumer/verify/{NID}", headers=headers)).status_code == 409
            actor["id"] = PROVIDER
            assert (await client.post(f"/negotiation/provider/agree/{NID}", headers=headers)).status_code == 200
            actor["id"] = CONSUMER
            assert (await client.post(f"/negotiation/consumer/verify/{NID}", headers=headers)).status_code == 200
            actor["id"] = PROVIDER
            result = await client.post(f"/negotiation/provider/finalize/{NID}", headers=headers)
            assert result.status_code == 200
            assert result.json()["finalized_contract"] == str(CONTRACT)
            assert (await client.post(f"/negotiation/terminate/{NID}", headers=headers)).status_code == 409
    try:
        run(scenario())
    finally:
        api.app.dependency_overrides.clear()
