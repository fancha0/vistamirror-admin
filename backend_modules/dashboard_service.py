"""Read-only library trend aggregation; bounded pagination and in-memory cache."""
from __future__ import annotations

import copy
import hashlib
import re
import threading
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Any, Callable


class LibraryTrendService:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cache: dict[tuple, dict] = {}

    def get(self, base_url: str, api_key: str, offset: int, fetch: Callable[[str], Any],
            *, now: datetime | None = None, max_pages: int = 100, force: bool = False,
            day: str = "", start_index: int = 0, limit: int = 48) -> dict:
        zone = timezone(timedelta(minutes=max(-840, min(840, offset))))
        current = (now or datetime.now(timezone.utc)).astimezone(zone)
        today = current.date()
        start = today - timedelta(days=29)
        if day and day not in {str(start + timedelta(days=i)) for i in range(30)}:
            raise ValueError("请选择最近 30 天内的日期")
        key = (base_url, hashlib.sha256(api_key.encode()).hexdigest(), offset, str(today))
        # Single flight: dashboard polls share the same cached aggregation.
        with self._lock:
            cached = self._cache.get(key)
            if cached and not force and time.monotonic() - cached["at"] < 300:
                return self._response(cached, day, start_index, limit)
            bins = {str(start + timedelta(days=i)): {"movies": 0, "episodes": 0, "review": 0} for i in range(30)}
            records = {date: [] for date in bins}
            seen = set()
            scanned = 0
            complete = False
            invalid = 0
            deadline = time.monotonic() + 25
            for page in range(max_pages):
                if page and time.monotonic() >= deadline:
                    break
                query = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                    "SortBy": "DateCreated", "SortOrder": "Descending", "Limit": 500,
                    "StartIndex": page * 500,
                    "Fields": "DateCreated,SeriesId,SeriesName,SeriesPrimaryImageTag,ParentId,ParentPrimaryImageTag,PrimaryImageItemId,ProductionYear,ParentIndexNumber,IndexNumber",
                    "EnableImages": "true", "EnableImageTypes": "Primary",
                    "EnableUserData": "false"})
                data = fetch(f"/Items?{query}")
                if not isinstance(data, dict) or not isinstance(data.get("Items"), list):
                    raise ValueError("入库趋势返回格式不正确")
                items = data["Items"]
                new_count = 0
                crossed_start = False
                for item in items:
                    identity = item.get("Id")
                    if identity and identity in seen:
                        continue
                    if identity:
                        seen.add(identity)
                    new_count += 1
                    scanned += 1
                    try:
                        created = datetime.fromisoformat(str(item.get("DateCreated") or "").replace("Z", "+00:00"))
                        created_day = created.replace(tzinfo=timezone.utc).astimezone(zone).date() if created.tzinfo is None else created.astimezone(zone).date()
                    except ValueError:
                        invalid += 1
                        continue
                    if created_day < start:
                        crossed_start = True
                    if str(created_day) in bins and item.get("Type") in {"Movie", "Episode"}:
                        bins[str(created_day)]["movies" if item["Type"] == "Movie" else "episodes"] += 1
                        review = item["Type"] == "Movie" and bool(re.search(r"\bS\d{1,3}E\d{1,4}\b", str(item.get("Name") or ""), re.I))
                        bins[str(created_day)]["review"] += int(review)
                        # Keep only card metadata, never paths or user playback data.
                        record = {field: item[field] for field in (
                            "Id", "Type", "Name", "DateCreated", "ProductionYear", "ImageTags",
                            "SeriesId", "SeriesName", "SeriesPrimaryImageTag", "ParentId",
                            "ParentPrimaryImageTag", "PrimaryImageItemId", "IndexNumber", "ParentIndexNumber"
                        ) if field in item}
                        record["needsReview"] = review
                        records[str(created_day)].append(record)
                total = data.get("TotalRecordCount")
                if crossed_start or len(items) < 500 or (isinstance(total, int) and (page + 1) * 500 >= total):
                    complete = True
                    break
                if not new_count:
                    break  # Upstream ignored StartIndex; disclose partial data.
            payload = {"days": [{"date": day, **counts} for day, counts in bins.items()],
                       "partial": not complete or invalid > 0, "scanned": scanned,
                       "checkedAt": current.isoformat()}
            if len(self._cache) >= 8:
                self._cache.pop(next(iter(self._cache)))
            self._cache[key] = {"at": time.monotonic(), "payload": payload, "items": records}
            return self._response(self._cache[key], day, start_index, limit)

    @staticmethod
    def _response(cached: dict, day: str, start_index: int, limit: int) -> dict:
        if not day:
            return copy.deepcopy(cached["payload"])
        records = cached["items"].get(day, [])
        start_index, limit = max(0, start_index), max(1, min(96, limit))
        counts = next(entry for entry in cached["payload"]["days"] if entry["date"] == day)
        return copy.deepcopy({**counts, "items": records[start_index:start_index + limit],
                              "total": len(records), "startIndex": start_index,
                              "partial": cached["payload"]["partial"],
                              "checkedAt": cached["payload"]["checkedAt"]})
