"""The barrier must dispatch exactly once (claim-once), only when both the
recording and the transcription signals are present."""

from ef_orchestrator.barrier import BarrierRepository
from ef_orchestrator.contract import build_maverick_contract


class _FakeResult:
    def __init__(self, payload):
        self._payload = payload

    def mappings(self):
        return self

    def first(self):
        return self._payload

    def all(self):
        return self._payload or []


class _FakeSession:
    """Minimal stateful simulation of the barrier SQL semantics."""

    def __init__(self, state: dict):
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def commit(self):
        pass

    def execute(self, stmt, params=None):
        sql = str(stmt)
        sid = (params or {}).get("sid")
        b = self.state.setdefault(
            sid,
            {"recording_ready": False, "transcription_ready": False, "dispatched": False,
             "video_url": None, "transcription_url": None, "language": "es"},
        )
        if "video_url, recording_ready" in sql:
            b["recording_ready"] = True
            b["video_url"] = params.get("video_url")
            return _FakeResult(None)
        if "transcription_url, transcription_ready" in sql:
            b["transcription_ready"] = True
            b["transcription_url"] = params.get("transcription_url")
            return _FakeResult(None)
        if "(session_id, language)" in sql:
            b["language"] = params.get("language")
            return _FakeResult(None)
        if "SET dispatched = TRUE" in sql:
            if b["recording_ready"] and b["transcription_ready"] and not b["dispatched"]:
                b["dispatched"] = True
                return _FakeResult({
                    "video_url": b["video_url"],
                    "transcription_url": b["transcription_url"],
                    "language": b["language"],
                })
            return _FakeResult(None)
        if "FROM operational.session_subjects" in sql:
            return _FakeResult([{"subject_id": "11111111-1111-1111-1111-111111111111", "role": "patient"}])
        return _FakeResult(None)


def _repo():
    state: dict = {}
    return BarrierRepository(lambda: _FakeSession(state))


def test_no_dispatch_until_both_signals():
    repo = _repo()
    repo.mark_recording("s1", "s3://v.mp4")
    assert repo.claim_if_ready("s1") is None  # transcription missing


def test_claim_once_after_both_signals():
    repo = _repo()
    repo.mark_recording("s1", "s3://v.mp4")
    repo.mark_transcription("s1", "s3://t.json")

    first = repo.claim_if_ready("s1")
    assert first is not None
    assert first["video_url"] == "s3://v.mp4"
    assert first["transcription_url"] == "s3://t.json"

    # Claim-once: a second attempt (duplicate event) returns nothing.
    assert repo.claim_if_ready("s1") is None


def test_read_participants_and_contract():
    repo = _repo()
    participants = repo.read_participants("s1")
    contract = build_maverick_contract(
        session_id="s1", video_url="s3://v.mp4", transcription_url="s3://t.json",
        participants=participants, language="es",
    )
    assert contract["participants"][0]["role"] == "patient"
    assert set(contract) == {"session_id", "video_url", "transcription_url", "participants", "language"}
