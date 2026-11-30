"""Settings from environment variables. There are no secrets here."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Settings:
    db_path: str = "broker.db"
    idle_minutes: int = 5
    seed: int = 42
    log_level: str = "INFO"
    spot_for_low: bool = False
    aging_minutes: int = 60

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            db_path=os.getenv("BROKER_DB_PATH", cls.db_path),
            idle_minutes=int(os.getenv("BROKER_IDLE_MINUTES", cls.idle_minutes)),
            seed=int(os.getenv("BROKER_SEED", cls.seed)),
            log_level=os.getenv("BROKER_LOG_LEVEL", cls.log_level),
            spot_for_low=_bool("BROKER_SPOT_FOR_LOW", cls.spot_for_low),
            aging_minutes=int(os.getenv("BROKER_AGING_MINUTES", cls.aging_minutes)),
        )
