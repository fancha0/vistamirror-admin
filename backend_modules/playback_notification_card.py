"""Compact playback cards shared by webhook delivery and template previews."""
from __future__ import annotations

from datetime import datetime
import ipaddress
import math
import re
from typing import Any
from urllib.parse import urlsplit

from .message_formatter import extract_media_year, format_episode_tag


def playback_card_template(action: str) -> str:
    header = "{{title_line}}\n\n{{user_line}}\n{{device_line}}"
    if action == "start":
        return header + "\n{{playback_summary_line}}\n\n{{progress_line}}\n{{rating_line}}\n\n{{overview_line}}\n\n{{ip_line}}\n{{time_line}}"
    if action == "stop":
        return header + "\n\n{{progress_line}}\n{{watch_duration_line}}\n\n{{time_line}}"
    return header + "\n{{progress_line}}\n\n{{time_line}}"


def format_watch_duration(seconds: float | None) -> str:
    if seconds is None or not math.isfinite(seconds) or seconds < 0:
        return ""
    value = int(seconds)
    hours, remainder = divmod(value, 3600)
    minutes, secs = divmod(remainder, 60)
    parts = ([f"{hours} 小时"] if hours else []) + ([f"{minutes} 分"] if minutes else [])
    if secs or not parts:
        parts.append(f"{secs} 秒")
    return "本次观看：" + " ".join(parts)


def build_playback_card_fields(
    *, action: str, payload: dict[str, Any], item_detail: dict[str, Any],
    content_type: str, series_name: str, item_name: str, user_name: str,
    client_name: str, device_name: str, strategy: str, media_spec: str,
    rating: float | None, position_sec: int, runtime_sec: int,
    position_known: bool, format_hms: Any, overview: str, overview_is_series: bool,
    ip_display: str, occurred_at: str, show_overview: bool,
    watch_seconds: float | None = None,
) -> dict[str, str]:
    icon, status = {
        "start": ("🟢", "开始播放"), "pause": ("🟡", "暂停播放"),
        "resume": ("🟢", "继续播放"), "stop": ("🔴", "停止播放"),
    }.get(action, ("🟢", "播放状态"))
    episode = content_type == "剧集"
    if episode:
        title = series_name or item_name
        tag = format_episode_tag(payload, item_detail)
        match = re.fullmatch(r"S(\d+)E(\d+)|S(\d+)|E(\d+)", tag)
        parts = []
        if match:
            season = match.group(1) or match.group(3)
            number = match.group(2) or match.group(4)
            if season is not None:
                parts.append(f"第 {int(season)} 季")
            if number is not None:
                parts.append(f"第 {int(number)} 集")
        if item_name and item_name != title:
            parts.append(item_name)
        episode_line = " · ".join(parts)
    else:
        year = extract_media_year(payload, item_detail)
        title = item_name or series_name
        if year and not re.search(rf"[（(]{re.escape(year)}[）)]\s*$", title):
            title += f"（{year}）"
        episode_line = ""

    device_parts = []
    for text in (client_name, device_name):
        text = str(text or "").strip()
        if text and text.casefold() not in [part.casefold() for part in device_parts]:
            device_parts.append(text)
    full = action == "start"
    strategy = re.sub(r"\s*\([^)]*\)", "", strategy).strip()
    summary = " · ".join(part for part in (strategy, media_spec.replace(" | ", " · ")) if part)
    progress = ""
    if position_known:
        progress = ("停止位置：" if action == "stop" else "播放进度：") + format_hms(position_sec)
        if runtime_sec > 0:
            progress += " / " + format_hms(runtime_sec)
            if action != "start":
                ratio = max(0, min(1, position_sec / runtime_sec))
                progress += f" · {int(round(ratio * 100))}%"
    rating_line = ""
    if rating is not None and math.isfinite(rating) and 0 < rating <= 10:
        rating_line = f"{'剧集' if episode else '影片'}评分：⭐ {rating:.1f}"
    synopsis = ""
    if show_overview and overview.strip():
        text = re.sub(r"\s+", " ", overview).strip()
        text = text if len(text) <= 120 else text[:119].rstrip() + "…"
        label = ("剧集简介" if overview_is_series else "本集简介") if episode else "剧情简介"
        synopsis = f"📖 {label}\n{text}"
    try:
        dt = datetime.fromisoformat(occurred_at)
        time_text = f"{dt.month}月{dt.day}日 {dt:%H:%M}"
    except (ValueError, TypeError):
        time_text = occurred_at
    network = ip_display.strip()
    ip, _, geo = network.partition(" ")
    network = " · ".join(part for part in (geo.strip(), ip) if part)
    return {
        "title_line": f"{icon} {status}\n\n" + "\n".join(part for part in (title, episode_line) if part),
        "user_line": f"👤 {'播放用户：' if full else ''}{user_name}" if user_name and user_name != "未知用户" else "",
        "device_line": f"📺 {'播放设备：' if full else ''}{' · '.join(device_parts)}" if device_parts else "",
        "playback_summary_line": f"▶️ {summary}" if summary else "",
        "rating_line": rating_line, "progress_line": progress,
        "overview_line": synopsis, "ip_line": f"📍 {network}" if network else "",
        "time_line": f"🕒 {time_text}" if time_text else "",
        "watch_duration_line": format_watch_duration(watch_seconds) if action == "stop" else "",
    }


def is_notification_url(url: str) -> bool:
    try:
        if any(char.isspace() for char in url):
            return False
        parsed = urlsplit(url)
        host = str(parsed.hostname or "").rstrip(".")
        if parsed.scheme not in {"http", "https"} or not host or parsed.username or parsed.password:
            return False
        if parsed.port is not None and parsed.port < 1:
            return False
        try:
            address = ipaddress.ip_address(host)
            return not (address.is_loopback or address.is_unspecified)
        except ValueError:
            domain = host.encode("idna").decode("ascii")
            # Telegram rejects bare Docker hostnames such as 88a48e53036d.
            return "." in domain and all(re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?", label) for label in domain.split("."))
    except (ValueError, UnicodeError):
        return False


def sanitize_notification_markup(markup: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(markup, dict) or not isinstance(markup.get("inline_keyboard"), list):
        return markup
    rows = []
    for row in markup["inline_keyboard"]:
        if not isinstance(row, list):
            continue
        buttons = [button for button in row if isinstance(button, dict)
                   and ("url" not in button or is_notification_url(str(button["url"] or "")))]
        if buttons:
            rows.append(buttons)
    return {**markup, "inline_keyboard": rows} if rows else None


def build_playback_buttons(*, web_base: str = "", detail_url: str = "", history_url: str = "") -> dict[str, Any] | None:

    links = (("打开 Emby", web_base.rstrip("/") + "/web/index.html#!/home" if web_base else ""),
             ("影片详情", detail_url), ("播放历史", history_url))
    buttons = [{"text": label, "url": url} for label, url in links if is_notification_url(url)]
    return {"inline_keyboard": [buttons]} if buttons else None
