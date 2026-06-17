"""Entrypoint:  python -m ef_orchestrator

With ORCHESTRATOR_ENABLED=false it exits immediately (no-op)."""

from __future__ import annotations

import asyncio
import logging


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    from ef_orchestrator.config import OrchestratorConfig

    config = OrchestratorConfig.from_env()
    logger = logging.getLogger("orchestrator")
    if not config.enabled:
        logger.info("ORCHESTRATOR_ENABLED=false -> orchestrator not starting")
        return
    if not config.database_url:
        logger.error("DATABASE_URL is required for the orchestrator barrier")
        return

    from ef_shared_kafka import SafeProducer
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from ef_orchestrator.barrier import BarrierRepository
    from ef_orchestrator.worker import OrchestratorWorker

    engine = create_engine(config.database_url, pool_pre_ping=True)
    session_factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    producer = SafeProducer(config.kafka_bootstrap, enabled=config.kafka_enabled, client_id="orchestrator")
    worker = OrchestratorWorker(config, BarrierRepository(session_factory), producer)
    try:
        asyncio.run(worker.run())
    except KeyboardInterrupt:
        logger.info("orchestrator stopped")


if __name__ == "__main__":
    main()
