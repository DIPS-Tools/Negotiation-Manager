"""MongoDB storage adapter. All lifecycle writes are conditional single-document writes."""
from datetime import datetime
from bson import ObjectId
from bson.errors import InvalidId

from .domain import InvalidIdentifier


def object_id(value):
    try:
        return ObjectId(str(value))
    except (InvalidId, ValueError, TypeError):
        raise InvalidIdentifier("Invalid negotiation identifier") from None


class MongoNegotiationRepository:
    def __init__(self, collection):
        self.collection = collection

    async def get(self, negotiation_id):
        return await self.collection.find_one({"_id": object_id(negotiation_id)})

    async def transition(self, snapshot, actor_id, action, target, message):
        # Match the exact stored ID types, including legacy string participant IDs.
        # Guard related references too: a concurrent new proposal/contract must
        # invalidate a decision made using an older snapshot.
        query = {"_id": snapshot["_id"]}
        for field in ("negotiation_status", "consumer_id", "provider_id", "updated_at",
                      "negotiations", "negotiation_contracts", "lifecycle_revision"):
            query[field] = snapshot[field] if field in snapshot else {"$exists": False}
        now = datetime.utcnow()
        event = {
            "action": action, "actor_id": str(actor_id),
            "from_state": snapshot["negotiation_status"], "to_state": target,
            "created_at": now,
        }
        result = await self.collection.update_one(query, {
            "$set": {"negotiation_status": target, "updated_at": now,
                     "lifecycle_effects": {"pending": True, "message": message}},
            "$inc": {"lifecycle_revision": 1},
            "$push": {"lifecycle_history": event},
        })
        return result.matched_count == 1

    async def complete_effects(self, negotiation_id, revision):
        await self.collection.update_one(
            {"_id": object_id(negotiation_id), "lifecycle_revision": revision},
            {"$set": {"lifecycle_effects.pending": False}},
        )
