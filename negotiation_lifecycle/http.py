"""Translate domain failures into HTTP responses at the transport boundary only."""
import logging
from fastapi import HTTPException

from .domain import Conflict, DependencyUnavailable, Forbidden, InvalidIdentifier, NotFound

logger = logging.getLogger(__name__)
STATUS_CODES = {InvalidIdentifier: 400, NotFound: 404, Forbidden: 403,
                Conflict: 409, DependencyUnavailable: 503}


async def execute_lifecycle(service, action, negotiation_id, actor_id, access_token=None):
    try:
        return await service.execute(action, negotiation_id, actor_id, access_token)
    except tuple(STATUS_CODES) as exc:
        raise HTTPException(status_code=STATUS_CODES[type(exc)], detail=str(exc)) from None
    except Exception:
        logger.exception("Lifecycle action failed: %s", action)
        raise HTTPException(status_code=500, detail="Unable to process negotiation action") from None
