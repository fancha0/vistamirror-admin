"""Only report duration for an observed, unambiguous playback lifecycle."""
from __future__ import annotations

from datetime import datetime
import threading
import time
from typing import Any


class PlaybackWatchTracker:
    MAX_SECONDS = 12 * 3600

    def __init__(self, *, clock=time.time) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._sessions: dict[tuple[str, str, str], dict[str, Any]] = {}

    def record(self, *, action: str, session_id: str, item_id: str, user: str,
               payload: dict[str, Any]) -> float | None:
        # Without stable identities, simultaneous devices cannot be separated.
        if not session_id or not item_id or not user:
            return None
        received_at = self._clock()
        event_at = received_at
        has_event_time = False
        for field in ("Date", "date", "EventTime", "eventTime", "Timestamp", "timestamp"):
            value = payload.get(field)
            if isinstance(value, str) and value.strip():
                try:
                    event_at = datetime.fromisoformat(value.strip().replace("Z", "+00:00")).timestamp()
                    has_event_time = True
                    break
                except ValueError:
                    continue
        key = (session_id, item_id, user)
        with self._lock:
            self._sessions = {k: v for k, v in self._sessions.items()
                              if received_at - v["received"] <= self.MAX_SECONDS}
            state = self._sessions.get(key)
            if action == "start":
                if state:  # Duplicate start is not a second viewing session.
                    if event_at - state["last"] > 15:
                        state["valid"] = False
                    return None
                if len(self._sessions) >= 1024:
                    self._sessions.pop(next(iter(self._sessions)))
                self._sessions[key] = {"last": event_at, "received": received_at, "source": has_event_time,
                                       "active": True, "total": 0.0, "valid": True, "action": action}
                return None
            if not state:
                return None  # Includes process restarts and orphaned stop events.
            if has_event_time != state["source"] or event_at < state["last"]:
                state["valid"] = False
            if action == state["action"] and action in {"pause", "resume"}:
                return None
            delta = event_at - state["last"]
            if delta > self.MAX_SECONDS or delta < 0:
                state["valid"] = False
            if state["active"] and delta >= 0:
                state["total"] += delta
            if action == "resume" and state["active"]:
                state["valid"] = False  # A pause event was missed.
            state.update(last=event_at, received=received_at, action=action, active=action == "resume")
            if action == "stop":
                self._sessions.pop(key, None)
                if state["valid"] and 0 <= state["total"] <= self.MAX_SECONDS:
                    return state["total"]
            return None
