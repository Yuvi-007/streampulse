"""Boilerplate scorer skeleton (:8002) for Atharv (@Atharvj104) on feat/ml."""

import os


def get_scorer_port() -> int:
    """Read port from environment (.env), defaulting to 8002."""
    return int(os.getenv("ML_SCORER_PORT", "8002"))


def rerank_stub(user_id: str) -> None:
    """
    Placeholder for GET /rerank/{user_id} using Redis recent:{user_id}
    entries formatted as 'content_id|action' (implemented after 0:00).
    """
    _ = os.getenv("REDIS_HOST")
    # TODO: Implement GET /rerank/{user_id} logic after 0:00 kick-off.
    raise NotImplementedError(f"Scorer logic for {user_id} starts at 0:00.")


if __name__ == "__main__":
    _ = get_scorer_port()