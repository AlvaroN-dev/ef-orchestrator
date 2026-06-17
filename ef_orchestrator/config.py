"""Environment-driven config for the post-session orchestrator (additive)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _bool(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class OrchestratorConfig:
    enabled: bool
    kafka_enabled: bool
    kafka_bootstrap: str
    consumer_group: str
    database_url: str
    maverick_job_topic: str

    @staticmethod
    def from_env() -> "OrchestratorConfig":
        return OrchestratorConfig(
            enabled=_bool("ORCHESTRATOR_ENABLED", False),
            kafka_enabled=_bool("KAFKA_ENABLED", False),
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
            consumer_group=os.getenv("ORCHESTRATOR_GROUP", "ef-orchestrator"),
            database_url=os.getenv("DATABASE_URL", ""),
            # Topic the EXTERNAL Maverick service consumes. Name/format must be
            # agreed with the Maverick team (this is the hand-off contract).
            maverick_job_topic=os.getenv("MAVERICK_JOB_TOPIC", "maverick.job"),
        )
