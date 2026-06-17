"""Post-session barrier over ``live.post_session_barrier`` with claim-once.

A separate service, so it talks to the shared Postgres via raw SQL (no
dependency on the reporting ORM). The barrier idempotently records the two
control signals (recording + transcription) and the language, then a single
atomic ``UPDATE ... WHERE NOT dispatched RETURNING`` lets exactly one consumer
"win" the dispatch — so Maverick fires once even under at-least-once delivery
and duplicate events (resolves the lost-update race, reusing the claim-once
pattern the codebase already uses for analysis jobs).
"""

from __future__ import annotations

from typing import Callable, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

SessionFactory = Callable[[], Session]

_UPSERT_RECORDING = text(
    """
    INSERT INTO live.post_session_barrier (session_id, video_url, recording_ready)
    VALUES (:sid, :video_url, TRUE)
    ON CONFLICT (session_id) DO UPDATE
       SET video_url = EXCLUDED.video_url,
           recording_ready = TRUE,
           updated_at = now()
    """
)

_UPSERT_TRANSCRIPTION = text(
    """
    INSERT INTO live.post_session_barrier (session_id, transcription_url, transcription_ready)
    VALUES (:sid, :transcription_url, TRUE)
    ON CONFLICT (session_id) DO UPDATE
       SET transcription_url = EXCLUDED.transcription_url,
           transcription_ready = TRUE,
           updated_at = now()
    """
)

_UPSERT_LANGUAGE = text(
    """
    INSERT INTO live.post_session_barrier (session_id, language)
    VALUES (:sid, :language)
    ON CONFLICT (session_id) DO UPDATE
       SET language = EXCLUDED.language,
           updated_at = now()
    """
)

# Claim-once: only the call that flips dispatched FALSE->TRUE gets the row back.
_CLAIM = text(
    """
    UPDATE live.post_session_barrier
       SET dispatched = TRUE, updated_at = now()
     WHERE session_id = :sid
       AND recording_ready
       AND transcription_ready
       AND dispatched = FALSE
    RETURNING video_url, transcription_url, language
    """
)

_PARTICIPANTS = text(
    """
    SELECT ss.subject_id AS subject_id, sr.name AS role
      FROM operational.session_subjects ss
      JOIN operational.subject_roles sr ON sr.subject_role_id = ss.subject_role_id
     WHERE ss.session_id = :sid
       AND ss.deleted_at IS NULL
    """
)


class BarrierRepository:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._sf = session_factory

    def mark_recording(self, session_id: str, video_url: str) -> None:
        with self._sf() as s:
            s.execute(_UPSERT_RECORDING, {"sid": session_id, "video_url": video_url})
            s.commit()

    def mark_transcription(self, session_id: str, transcription_url: str) -> None:
        with self._sf() as s:
            s.execute(_UPSERT_TRANSCRIPTION, {"sid": session_id, "transcription_url": transcription_url})
            s.commit()

    def set_language(self, session_id: str, language: str) -> None:
        with self._sf() as s:
            s.execute(_UPSERT_LANGUAGE, {"sid": session_id, "language": language})
            s.commit()

    def claim_if_ready(self, session_id: str) -> Optional[dict]:
        """Atomically claim the dispatch. Returns the barrier row exactly once
        (when both signals are present and it was not yet dispatched), else None."""
        with self._sf() as s:
            row = s.execute(_CLAIM, {"sid": session_id}).mappings().first()
            s.commit()
            return dict(row) if row else None

    def read_participants(self, session_id: str) -> list[dict]:
        with self._sf() as s:
            rows = s.execute(_PARTICIPANTS, {"sid": session_id}).mappings().all()
            return [{"subject_id": str(r["subject_id"]), "role": r["role"]} for r in rows]
