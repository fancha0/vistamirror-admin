"""Snapshot updates for the missing-episode workspace; never write Emby metadata."""
from __future__ import annotations

import copy
from typing import Any


def missing_status_counts(rows: list[dict[str, Any]]) -> dict[str, int]:
    counts = {"missing": 0, "review": 0, "match_failed": 0, "missingEpisodes": 0}
    for row in rows:
        status = row.get("status")
        if status in counts and status != "missingEpisodes":
            counts[status] += 1
        if status == "missing":
            counts["missingEpisodes"] += len(row.get("missingLabels") or [])
    return counts


def merge_missing_recheck(snapshot: dict[str, Any], checked: dict[str, Any]) -> dict[str, Any]:
    """Replace one result atomically while keeping the full-scan timestamp."""
    output = copy.deepcopy(snapshot)
    rows = output.get("rows") or []
    series_id = str(checked.get("embySeriesId") or "")
    previous = next((r for r in rows if str(r.get("embySeriesId") or "") == series_id), None)
    if not series_id or previous is None:
        raise ValueError("该作品已不在待处理结果中，请刷新结果。")
    if checked.get("status") not in {"missing", "review", "match_failed", "complete"}:
        raise ValueError("单部核对状态无效，上次结果已保留。")
    rows = [r for r in rows if str(r.get("embySeriesId") or "") != series_id]
    if checked["status"] != "complete":
        rows.append(copy.deepcopy(checked))
    rows.sort(key=lambda r: (r.get("status") != "missing", str(r.get("seriesName") or "")))
    output["rows"] = rows
    summary = output.setdefault("summary", {})
    counts = missing_status_counts(rows)
    summary.update(missingSeries=counts["missing"], missingEpisodeCount=counts["missingEpisodes"],
                   reviewSeries=counts["review"], unknownMatchCount=counts["match_failed"],
                   lastCheckedAt=checked.get("scannedAt", ""))
    old_matched = previous.get("status") != "match_failed"
    new_matched = checked["status"] != "match_failed"
    summary["matchedTmdbSeries"] = max(0, int(summary.get("matchedTmdbSeries") or 0) + int(new_matched) - int(old_matched))
    output.setdefault("debug", {})["rowCount"] = len(rows)
    return output
