"""External service and existing policy/notification adapters."""
import httpx
from bson import ObjectId

from .domain import Conflict, DependencyUnavailable, Forbidden


class ContractServiceAdapter:
    def __init__(self, base_url, transport=None):
        self.base_url = base_url
        self.transport = transport

    async def require_signed_contract(self, contract_id, action, access_token):
        if not ObjectId.is_valid(contract_id):
            raise Conflict("The associated contract identifier is invalid")
        if not self.base_url:
            raise DependencyUnavailable("Contract service is not configured")
        if not access_token:
            raise Forbidden("A bearer token is required to check the contract")
        try:
            async with httpx.AsyncClient(timeout=15.0, transport=self.transport) as client:
                response = await client.get(
                    f"{self.base_url.rstrip('/')}/contract/get_contract/{contract_id}",
                    headers={"Authorization": f"Bearer {access_token}"},
                )
            if response.status_code == 404:
                raise Conflict("The associated contract does not exist")
            if response.status_code in {401, 403}:
                raise Forbidden("Contract service denied access to this contract")
            response.raise_for_status()
            contract = response.json()
            if not isinstance(contract, dict):
                raise ValueError("Invalid contract response")
        except (httpx.HTTPError, ValueError) as exc:
            raise DependencyUnavailable("Unable to validate the contract with Contract Service") from exc
        required = ("consumer_signature", "provider_signature") if action == "finalize" else ("consumer_signature",)
        if not all(isinstance(contract.get(field), str) and contract[field].strip() for field in required):
            raise Conflict("The contract is missing required signatures")


class LifecycleEffectsAdapter:
    def __init__(self, update_policy, publish):
        self.update_policy = update_policy
        self.publish = publish

    async def apply(self, negotiation_id, message):
        await self.update_policy(negotiation_id)
        await self.publish("update", message,
                           doContractsKafkaPush=message["negotiation_status"] == "finalized")
