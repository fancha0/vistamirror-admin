"""Bounded per-work analysis of the same events used by the ranking totals."""
from datetime import datetime


def new_analysis():
    return {"days": {}, "users": {}, "recent": [], "unknownTimeCount": 0, "missingDurationCount": 0}


def record_analysis(analysis, event, minutes, estimated=False):
    minutes = max(0, minutes)
    name = str(event.get("userName") or "未知用户").strip() or "未知用户"
    user = analysis["users"].setdefault(name.casefold(), {"name": name, "playCount": 0, "durationMinutes": 0})
    user["playCount"] += 1
    user["durationMinutes"] += minutes
    try:
        ts = float(event.get("playedTs") or 0)
        date = datetime.fromtimestamp(ts).strftime("%Y-%m-%d") if ts > 0 else ""
    except (ValueError, TypeError, OverflowError, OSError):
        date, ts = "", 0
    if date:
        day = analysis["days"].setdefault(date, {"date": date, "playCount": 0, "durationMinutes": 0})
        day["playCount"] += 1
        day["durationMinutes"] += minutes
    else:
        analysis["unknownTimeCount"] += 1
    if not minutes:
        analysis["missingDurationCount"] += 1
    analysis["recent"].append({"time": str(event.get("playedAt") or ""), "userName": name,
                               "durationMinutes": minutes, "estimated": bool(estimated), "timestamp": ts if date else 0})
    # Keep only a few real events, independent of the incoming log order.
    analysis["recent"].sort(key=lambda row: row["timestamp"], reverse=True)
    del analysis["recent"][8:]


def public_analysis(analysis):
    users = sorted(analysis["users"].values(), key=lambda row: (-row["playCount"], row["name"]))
    return {"daily": sorted(analysis["days"].values(), key=lambda row: row["date"]),
            "viewers": users[:12], "viewerCount": len(users),
            "recentEvents": [{k: v for k, v in row.items() if k != "timestamp"} for row in analysis["recent"]],
            "unknownTimeCount": analysis["unknownTimeCount"], "missingDurationCount": analysis["missingDurationCount"]}
