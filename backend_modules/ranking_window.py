"""Time windows and honest coverage metadata for the playback ranking."""
from datetime import datetime, timedelta, timezone


def parse_time(value):
    try:
        dt = datetime.fromisoformat(str(value or "").replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None


def select_window(events, logs, period="all", now=None):
    now = now or datetime.now().astimezone()
    period = period if period in {"all", "7d", "30d", "year"} else "all"
    start = (now - timedelta(days=int(period[:-1]))) if period in {"7d", "30d"} else (
        now.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0) if period == "year" else None
    )
    selected = []
    for event in events:
        played = parse_time(event.get("playedAt"))
        if played and played > now:
            continue
        if start is None or (played and played >= start):
            selected.append(event)
    dates = [dt for row in logs if (dt := parse_time(row.get("Date") or row.get("StartDate") or row.get("DateCreated"))) and dt <= now]
    earliest, latest = (min(dates), max(dates)) if dates else (None, None)
    return selected, {
        "period": period,
        "requestedStart": start.isoformat() if start else None,
        "requestedEnd": now.isoformat(),
        "availableStart": earliest.isoformat() if earliest else None,
        "availableEnd": latest.isoformat() if latest else None,
        "logLimit": 2000,
        "limitReached": len(logs) >= 2000,
        "partial": bool(start and (not earliest or earliest > start)),
        "basis": "activity_logs",
    }
