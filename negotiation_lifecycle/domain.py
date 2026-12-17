"""Pure lifecycle policy: no web framework, database or transport dependencies."""
from dataclasses import dataclass
from typing import FrozenSet, Optional


class LifecycleError(Exception):
    """A safe, public business error; translated to HTTP only at the API boundary."""


class InvalidIdentifier(LifecycleError):
    pass


class NotFound(LifecycleError):
    pass


class Forbidden(LifecycleError):
    pass


class Conflict(LifecycleError):
    pass


class DependencyUnavailable(LifecycleError):
    pass


@dataclass(frozen=True)
class Transition:
    sources: FrozenSet[str]
    target: str
    role: Optional[str]
    message: str


# These rules reflect the existing product UI, not a claim of DSP conformance.
TRANSITIONS = {
    "accept": Transition(frozenset({"offered"}), "accepted", "consumer", "Offer accepted successfully"),
    "agree": Transition(frozenset({"requested", "accepted"}), "agreed", "provider", "Request agreed successfully"),
    "verify": Transition(frozenset({"agreed"}), "verified", "consumer", "Offer verified successfully"),
    "finalize": Transition(frozenset({"verified"}), "finalized", "provider", "Offer finalized successfully"),
    "terminate": Transition(
        frozenset({"draft", "requested", "offered", "accepted", "agreed", "verified"}),
        "terminated", None, "Negotiation terminated successfully",
    ),
}


def authorize(snapshot, actor_id, rule):
    """Account roles do not confer membership in an individual negotiation."""
    roles = (rule.role,) if rule.role else ("consumer", "provider")
    if not any(snapshot.get(role + "_id") is not None
               and str(snapshot[role + "_id"]) == str(actor_id) for role in roles):
        raise Forbidden("You are not the required participant in this negotiation")


def validate_state(snapshot, rule):
    if snapshot.get("negotiation_status") not in rule.sources:
        raise Conflict("This action is not allowed in the current negotiation state")
