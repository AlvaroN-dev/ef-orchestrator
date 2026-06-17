"""Post-session orchestrator worker.

Consumes session.started (language), recording.ready and
voice.transcription.ready; records each into the barrier; and after either
control signal, attempts the claim-once dispatch. When both signals are present
and the dispatch is won, it assembles the Maverick contract (participants from
operational) and PUBLISHES it to the Maverick job topic for the EXTERNAL
Maverick service to consume. DB work runs in a thread so the async consumer
loop never blocks; the producer is fail-open.
"""

from __future__ import annotations

import asyncio
import logging

from ef_shared_kafka import (
    TOPIC_RECORDING_READY,
    TOPIC_SESSION_STARTED,
    TOPIC_VOICE_TRANSCRIPTION_READY,
    IdempotentConsumer,
    SafeProducer,
)

from ef_orchestrator.barrier import BarrierRepository
from ef_orchestrator.config import OrchestratorConfig
from ef_orchestrator.contract import build_maverick_contract

logger = logging.getLogger("orchestrator.worker")


class _InMemoryDedupe:
    def __init__(self) -> None:
        self._seen: set[tuple[str, str]] = set()

    async def seen(self, consumer: str, event_id: str) -> bool:
        return (consumer, event_id) in self._seen

    async def record(self, consumer: str, event_id: str, session_id: str) -> None:
        self._seen.add((consumer, event_id))


class OrchestratorWorker:
    def __init__(self, config: OrchestratorConfig, barrier: BarrierRepository, producer: SafeProducer):
        self.config = config
        self.barrier = barrier
        self.producer = producer
        self.consumer = IdempotentConsumer(
            bootstrap_servers=config.kafka_bootstrap,
            group_id=config.consumer_group,
            topics=[TOPIC_SESSION_STARTED, TOPIC_RECORDING_READY, TOPIC_VOICE_TRANSCRIPTION_READY],
            dedupe=_InMemoryDedupe(),
        )

    async def _handle(self, topic: str, envelope, data) -> None:
        session_id = envelope.session_id
        if topic == TOPIC_SESSION_STARTED:
            await asyncio.to_thread(self.barrier.set_language, session_id, getattr(data, "language", "es"))
            return
        if topic == TOPIC_RECORDING_READY:
            await asyncio.to_thread(self.barrier.mark_recording, session_id, data.video_url)
        elif topic == TOPIC_VOICE_TRANSCRIPTION_READY:
            await asyncio.to_thread(self.barrier.mark_transcription, session_id, data.transcription_url)
        else:
            return
        await self._try_dispatch(session_id)

    async def _try_dispatch(self, session_id: str) -> None:
        claimed = await asyncio.to_thread(self.barrier.claim_if_ready, session_id)
        if not claimed:
            return
        participants = await asyncio.to_thread(self.barrier.read_participants, session_id)
        contract = build_maverick_contract(
            session_id=session_id,
            video_url=claimed["video_url"],
            transcription_url=claimed["transcription_url"],
            participants=participants,
            language=claimed.get("language") or "es",
        )
        # Emit the RAW contract as the message value (exactly what Maverick expects).
        delivered = await self.producer.emit(self.config.maverick_job_topic, key=session_id, value=contract)
        logger.info("maverick job published session=%s topic=%s delivered=%s",
                    session_id, self.config.maverick_job_topic, delivered)

    async def run(self) -> None:
        await self.producer.start()
        await self.consumer.start()
        try:
            await self.consumer.run(self._handle)
        finally:
            await self.consumer.stop()
            await self.producer.stop()
