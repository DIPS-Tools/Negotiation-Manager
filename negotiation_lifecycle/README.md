# Negotiation lifecycle separation

The accept, agree, verify, finalize and terminate endpoints in
`negotiation_secure_api.py` now delegate to these layers:

- `http.py`: HTTP error translation only; authentication stays in the routes.
- `domain.py`: participant authorization and allowed state transitions.
- `service.py`: workflow orchestration and retry handling, without FastAPI or MongoDB imports.
- `repository.py`: MongoDB reads and conditional, atomic single-document writes.
- `adapters.py`: Contract Service checks and existing policy/notification callbacks.

Existing URLs and successful response fields are preserved. Invalid actions now
return explicit errors instead of silently changing state: 400 invalid identifier,
403 wrong participant, 404 missing negotiation, 409 invalid state or concurrent
change, and 503 unavailable dependencies.

## Rules

| Action | Participant | From | To |
| --- | --- | --- | --- |
| accept | consumer | offered | accepted |
| agree | provider | requested, accepted | agreed |
| verify | consumer | agreed | verified |
| finalize | provider | verified | finalized |
| terminate | either participant | draft, requested, offered, accepted, agreed, verified | terminated |

Verify checks that Contract Service reports a consumer signature; finalize checks
both signature fields. This checks their presence, not cryptographic validity.
The caller's bearer token is forwarded to Contract Service. No contract is written
by this module.

## Storage and retries

Existing documents acquire `lifecycle_revision`, `lifecycle_history`, and
`lifecycle_effects` on their first transition; no bulk migration is required.
The repository compares the loaded status, participant IDs, policy/contract
references, timestamp and revision before committing. A stale decision fails
with 409. History and pending effects are saved with the state in the same write.

If a callback raises after commit, the response is 503 and explicitly says the
state was saved. Retry the same action as the same participant to finish pending
effects without another history entry. A different action is blocked until then.
Callbacks may run more than once; this is not exactly-once delivery. Existing
notification helpers can swallow delivery errors, so this is not a reliable
outbox or a guarantee of Kafka/dashboard delivery. There is no background retry
worker. Policy updates and remote signatures are not part of a distributed
transaction.

## Scope and verification

This is an incremental extraction of five lifecycle endpoints, not a complete
rewrite of the API. Creation, generic update, proposal CRUD, and existing policy
and notification implementations still contain legacy mixed responsibilities.
In particular, legacy writers can change state outside these transition rules;
do not treat this module as a system-wide state-integrity guarantee until those
writers are migrated too.

Run offline regression tests with:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m pytest tests/test_negotiation_lifecycle.py -q -p no:cacheprovider
PYTHONDONTWRITEBYTECODE=1 API_CONTRACT_SERVICE_URL=http://localhost:8866 API_BASE_URL=http://localhost:8001 API_USER_MANAGEMENT_URL=http://localhost:8800 python3 manage.py test custom_accounts.tests
```

Tests exercise the actual FastAPI routes with authentication resolution and
infrastructure dependencies replaced, plus isolated rules, conditional writes,
contract responses, retry failures and the Django proxy. They do not validate
live MongoDB, Keycloak, Kafka or Contract Service. Before production deployment,
run the full signing flow in staging with both participants, verify policy locks
and notifications, and test a Contract Service outage and retry.
