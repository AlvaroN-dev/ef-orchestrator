"""Maverick hand-off contract.

Maverick is an EXTERNAL service we feed via Kafka. We do not run its analysis
nor persist its observations; we only publish the job. The Kafka message value
is EXACTLY this contract (the raw object Maverick expects — no envelope, no
extra fields), keyed by session_id. The barrier's claim-once guarantees we
publish it once per session.
"""

from __future__ import annotations


def build_maverick_contract(
    *,
    session_id: str,
    video_url: str,
    transcription_url: str,
    participants: list[dict],
    language: str,
) -> dict:
    """Exact Maverick contract:
    {session_id, video_url, transcription_url, participants:[{subject_id, role}], language}
    """
    return {
        "session_id": session_id,
        "video_url": video_url,
        "transcription_url": transcription_url,
        "participants": participants,
        "language": language,
    }
