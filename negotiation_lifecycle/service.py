"""Application workflow; dependencies are injected so rules can be tested in isolation."""
from .domain import (
    TRANSITIONS, Conflict, DependencyUnavailable, NotFound, authorize, validate_state,
)


class LifecycleService:
    def __init__(self, repository, contracts, effects):
        self.repository = repository
        self.contracts = contracts
        self.effects = effects

    async def execute(self, action, negotiation_id, actor_id, access_token=None):
        rule = TRANSITIONS[action]
        snapshot = await self.repository.get(negotiation_id)
        if snapshot is None:
            raise NotFound("Negotiation not found")
        authorize(snapshot, actor_id, rule)

        # Recognise only retries of a transition committed by this service.
        # Legacy records with the target state are not evidence of a valid command.
        history = snapshot.get("lifecycle_history") or []
        retry = (snapshot.get("negotiation_status") == rule.target and history
                 and history[-1].get("action") == action
                 and history[-1].get("actor_id") == str(actor_id))
        if retry:
            stored = snapshot.get("lifecycle_effects") or {}
            message = stored.get("message")
            if not message:
                raise Conflict("Stored lifecycle result is unavailable")
            if stored.get("pending"):
                await self._effects(negotiation_id, snapshot["lifecycle_revision"], message)
            return message

        validate_state(snapshot, rule)
        if (snapshot.get("lifecycle_effects") or {}).get("pending"):
            raise Conflict("Retry the previous lifecycle action to complete its pending effects")

        contract_id = None
        if action in {"verify", "finalize"}:
            references = snapshot.get("negotiation_contracts") or []
            if not references:
                raise Conflict("A contract is required before signing transitions")
            contract_id = str(references[-1])
            await self.contracts.require_signed_contract(contract_id, action, access_token)

        message = {"message": rule.message, "negotiation_id": str(snapshot["_id"]),
                   "negotiation_status": rule.target}
        if action == "finalize":
            message["finalized_contract"] = contract_id
        committed = await self.repository.transition(snapshot, actor_id, action, rule.target, message)
        if not committed:
            raise Conflict("Negotiation changed concurrently; reload and retry")
        await self._effects(negotiation_id, snapshot.get("lifecycle_revision", 0) + 1, message)
        return message

    async def _effects(self, negotiation_id, revision, message):
        try:
            await self.effects.apply(negotiation_id, message)
            await self.repository.complete_effects(negotiation_id, revision)
        except Exception as exc:
            # The committed state and result remain recorded. Repeating the same
            # command can finish the effects without a second transition/history entry.
            raise DependencyUnavailable(
                "State saved; follow-up processing is pending. Retry the same action."
            ) from exc
