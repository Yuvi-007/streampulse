"""Reference data package skeleton for ml/reference/."""
"""Boilerplate reference-data skeleton for Atharv (@Atharvj104) on feat/ml."""

import os


def read_reference_env() -> dict[str, str | None]:
    """Read environment settings (.env); never hardcode secrets."""
    return {
        "redis_host": os.getenv("REDIS_HOST"),
        "redis_port": os.getenv("REDIS_PORT"),
        "sim_mode": os.getenv("SIM_MODE"),
    }


def build_reference_data() -> None:
    """Placeholder for reference data preparation (implemented after 0:00)."""
    # TODO: Implement reference data generation after 0:00 kick-off (UTC ISO-8601 ms).
    raise NotImplementedError("Reference generation business logic starts at 0:00.")


if __name__ == "__main__":
    _ = read_reference_env()