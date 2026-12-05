#!/usr/bin/env python3
"""
Local development server for Emby Pulse UI.

Features:
- Serves static files from current directory.
- Proxies /api/emby/* requests to target Emby server.
- Avoids browser CORS issues by using same-origin proxy.
- Provides invite registration APIs and invite landing page routing.
"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import atexit
import copy
import cgi
from functools import partial
import hashlib
import html
import io
import ipaddress
import io
import json
import os
import pathlib
import re
import secrets
import socket
import ssl
import struct
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from backend_modules.ranking_window import select_window
from backend_modules.ranking_analysis import new_analysis, record_analysis, public_analysis
from backend_modules.discovery_service import tmdb_discovery_path, library_status, bangumi_request, normalize_bangumi, normalize_discovery_detail, unified_discovery_search

DISCOVERY_LIBRARY_CACHE = {}
DISCOVERY_LIBRARY_LOCK = threading.Lock()

from backend_modules.api_handlers.ai_directory_handlers import handle_directory_config
from backend_modules.ai_agent_jobs import AGENT_JOBS
from backend_modules.ai_task_agent import AITaskAgent
from backend_modules.ai_tool_provider import AIToolProvider
from backend_modules.ai_assistant import (
    merge_ai_draft, list_ai_models, stream_chat_completion, redact_ai_error,
    apply_ai_env_overrides,
    chat_completion,
    default_ai_config as module_default_ai_config,
    env_managed_ai_fields,
    normalize_ai_config as module_normalize_ai_config,
    validate_ai_config as module_validate_ai_config,
)
from backend_modules.moviepilot_config import (
    apply_moviepilot_env_overrides as module_apply_moviepilot_env_overrides,
    default_moviepilot_config as module_default_moviepilot_config,
    env_managed_moviepilot_fields,
    merge_moviepilot_config_for_save,
    normalize_moviepilot_config as module_normalize_moviepilot_config,
    public_moviepilot_config,
    validate_moviepilot_config as module_validate_moviepilot_config,
)
from backend_modules.moviepilot_service_adapter import MoviePilotServiceAdapter, MoviePilotServiceError
from backend_modules.missing_workspace import missing_status_counts, merge_missing_recheck
from backend_modules.drive115_service import (
    Drive115Service,
    apply_drive115_env_overrides,
    default_drive115_config as module_default_drive115_config,
    drive115_qrcode_clients,
    env_managed_drive115_fields,
    extract_115_share,
    admin_drive115_config,
    merge_drive115_config_for_save,
    normalize_drive115_config as module_normalize_drive115_config,
    public_drive115_config,
    redact_drive115_payload,
)
from backend_modules.strm115_service import (
    PlaybackAccessError,
    Strm115Service,
    default_strm115_config,
    merge_strm115_config,
    normalize_strm115_config,
    public_strm115_config,
)
from backend_modules.hdhive_service import (
    HDHiveError,
    HDHiveService,
    apply_hdhive_env_overrides,
    default_hdhive_config as module_default_hdhive_config,
    env_managed_hdhive_fields,
    merge_hdhive_config_for_save,
    normalize_hdhive_config as module_normalize_hdhive_config,
    public_hdhive_config,
)
from backend_modules.dashboard_service import LibraryTrendService
from backend_modules.host_metrics_service import HostMetricsService
from backend_modules.connectivity_service import targets as connectivity_targets, public_target, probe as connectivity_probe
from backend_modules.infra_service import InfraError, InfraService, set_registry_urlopen
from backend_modules.ip_locator import build_ip_display
from backend_modules.media_identity_service import MediaIdentityService
from backend_modules.notification_poster import default_poster_bytes
from backend_modules.notification_event_factory import PlaybackNotificationEventFactory, build_playback_image_candidates
from backend_modules.playback_notification_card import build_playback_buttons
from backend_modules.playback_watch_tracker import PlaybackWatchTracker
from backend_modules.missing_episode_service import MissingEpisodeService
from backend_modules.admin_auth_service import AdminAuthService, AuthConfig
from backend_modules.admin_profile import AdminProfileStore, MAX_PROFILE_BODY
from backend_modules.notification_config import (
    default_bot_config as module_default_bot_config,
    normalize_bot_config as module_normalize_bot_config,
    validate_bot_config as module_validate_bot_config,
)
from backend_modules.notification_platform import (
    NotificationDispatchService,
    any_route_enabled,
    build_notification_preview,
    deepcopy_default_notification_config,
    migrate_bot_config_to_notification_config,
    notification_capabilities,
    normalize_notification_config as module_normalize_notification_config,
    sync_notification_config_to_bot_config,
    validate_notification_config as module_validate_notification_config,
)
from backend_modules.playback_event_logger import append_playback_event
from backend_modules.playback_history_service import PlaybackHistoryService
from backend_modules.strm_event_log import recent_events as read_strm_events, sanitize as sanitize_strm_event
from backend_modules.project_event_logger import append_project_event, clear_project_events, read_project_events, redact_sensitive
from backend_modules.store import app_store
from backend_modules.cover_studio_service import (
    CoverStudioService,
    EmbyCoverService,
    default_cover_studio_config as module_default_cover_studio_config,
    normalize_cover_studio_config as module_normalize_cover_studio_config,
)
from backend_modules.cover_studio_scheduler import CoverStudioScheduler
from backend_modules.telegram_commands import TelegramCommandService
from backend_modules.telegram_sender import TelegramSender
from backend_modules.webhook_receiver import build_dedupe_key, detect_playback_action, maybe_extract_media_name
from backend_modules.api_handlers.config_handlers import (
    handle_ai_config_get,
    handle_ai_config_save,
    handle_bot_config_get,
    handle_bot_config_save,
)
from backend_modules.api_handlers.invite_sync_handlers import (
    handle_invite_sync,
    handle_invite_sync_status,
)
from backend_modules.api_handlers.cover_studio_handlers import (
    handle_cover_studio_apply,
    handle_cover_studio_config_get,
    handle_cover_studio_config_save,
    handle_cover_studio_preview,
    handle_cover_studio_restore,
    handle_cover_studio_status_get,
    handle_cover_studio_views_get,
)

try:
    from Crypto.Cipher import AES as _AES  # type: ignore[import-not-found]
except Exception:  # pragma: no cover
    _AES = None


PASS_HEADERS = {
    "Content-Type",
    "X-Emby-Client",
    "X-Emby-Device-Name",
    "X-Emby-Device-Id",
    "X-Emby-Client-Version",
}

INVITE_PAGE_PATH_PATTERN = re.compile(r"^/invite(?:/.*)?$")
INVITE_CODE_PAGE_PATTERN = re.compile(r"^/invite/([^/]+)$")
INVITE_API_GET_PATTERN = re.compile(r"^/api/invite/([^/]+)$")
INVITE_API_REGISTER_PATTERN = re.compile(r"^/api/invite/([^/]+)/register$")
TELEGRAM_CHAT_ID_PATTERN = re.compile(r"^-?\d+$")

STORE_LOCK = threading.Lock()
LAST_WEBHOOK_LOCK = threading.Lock()
PLAYBACK_WATCH_TRACKER = PlaybackWatchTracker()
ANNUAL_RANKING_CACHE_LOCK = threading.Lock()
STORE_FILE_NAME = "invites.json"
LEGACY_STORE_FILE_NAME = "invite_store.json"
BASE_DIR = pathlib.Path(__file__).resolve().parent
DEFAULT_EMBY_CLIENT_NAME = "VistaMirror User Console"
RUNTIME_DIR = pathlib.Path(str(os.environ.get("APP_RUNTIME_DIR") or (BASE_DIR / "runtime"))).expanduser()
DATA_DIR = pathlib.Path(str(os.environ.get("APP_DATA_DIR") or (BASE_DIR / "data"))).expanduser()
ADMIN_PROFILE = AdminProfileStore(DATA_DIR / "admin_profile.json")
MOVIEPILOT_IMAGE_CACHE_DIR = DATA_DIR / "moviepilot_image_cache"
STRM115_CONFIG_FILE = DATA_DIR / "strm115_config.json"
STRM115_INDEX_FILE = DATA_DIR / "strm115_index.json"
PLAYBACK_EVENT_LOG_FILE = DATA_DIR / "playback_events.jsonl"
PROJECT_EVENT_LOG_FILE = DATA_DIR / "project_events.jsonl"
PROJECT_EVENT_STATE_FILE = DATA_DIR / ".project_events_state.json"
MISSING_SCAN_CACHE_FILE = DATA_DIR / "missing_scan.json"
LOGIN_BACKDROP_CACHE_FILE = DATA_DIR / "login_backdrop_cache.json"
LOGIN_BACKDROP_EMBY_CACHE_FILE = DATA_DIR / "login_backdrop_emby_cache.json"
LOGIN_BACKDROP_IMAGE_DIR = DATA_DIR / "login_backdrop_images"
LOGIN_BACKDROP_CACHE_TTL_SECONDS = 12 * 3600
LOGIN_BACKDROP_EMBY_CACHE_TTL_SECONDS = 6 * 3600
LOGIN_BACKDROP_RETRY_SECONDS = 600
LOGIN_BACKDROP_LOCK = threading.Lock()
LOGIN_BACKDROP_LAST_ATTEMPT = 0.0
MISSING_SCAN_STATE_LOCK = threading.Lock()
MISSING_SCAN_STATE: dict[str, Any] = {
    "running": False,
    "startedAt": "",
    "finishedAt": "",
    "error": "",
    "progress": {"phase": "idle", "completed": 0, "total": 0, "currentTitle": ""},
    "summary": {},
    "warnings": [],
}
DEFAULT_WEBHOOK_TOKEN = "vistamirror"
PUBLIC_BASE_ENV_NAMES = ("VISTAMIRROR_PUBLIC_BASE_URL", "BOT_PUBLIC_BASE_URL")
LAST_WEBHOOK_STATE: dict[str, Any] = {
    "lastReceivedAt": "",
    "lastProcessed": None,
    "lastPlaybackReceivedAt": "",
    "lastPlaybackProcessed": None,
}


def _missing_scan_state_snapshot() -> dict[str, Any]:
    with MISSING_SCAN_STATE_LOCK:
        return copy.deepcopy(MISSING_SCAN_STATE)


def _update_missing_scan_state(**changes: Any) -> dict[str, Any]:
    with MISSING_SCAN_STATE_LOCK:
        for key, value in changes.items():
            if key == "progress" and isinstance(value, dict):
                current = MISSING_SCAN_STATE.get("progress")
                merged = dict(current) if isinstance(current, dict) else {}
                merged.update(value)
                MISSING_SCAN_STATE[key] = merged
            else:
                MISSING_SCAN_STATE[key] = value
        return copy.deepcopy(MISSING_SCAN_STATE)
RECENT_WEBHOOK_EVENTS: dict[str, float] = {}
ANNUAL_RANKING_MEMORY_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
ANNUAL_RANKING_REDIS_URL = str(os.environ.get("REDIS_URL") or "").strip()
ANNUAL_RANKING_CACHE_TTL_SECONDS = max(
    60,
    min(300, int(str(os.environ.get("RANKING_CACHE_TTL_SECONDS") or "180").strip() or "180")),
)
TELEGRAM_SENDER = TelegramSender()
TELEGRAM_COMMAND_SERVICE: TelegramCommandService | None = None
ADMIN_AUTH_SERVICE: AdminAuthService | None = None
DRIVE115_QRCODE_LOCK = threading.Lock()
STRM115_LOCK = threading.Lock()
STRM115_SYNC_LOCK = threading.Lock()
STRM115_PROGRESS_LOCK = threading.Lock()
STRM115_LIVE_PROGRESS: dict[str, Any] = {}
STRM115_SCHEDULE_STOP = threading.Event()
DRIVE115_QRCODE_SESSIONS: dict[str, dict[str, Any]] = {}
HDHIVE_OAUTH_LOCK = threading.Lock()
HDHIVE_OAUTH_STATES: dict[str, dict[str, Any]] = {}
HDHIVE_CHECKIN_STOP = threading.Event()
COVER_STUDIO_SCHEDULE_STOP = threading.Event()
_COVER_STUDIO_SERVICE: CoverStudioService | None = None
_INFRA_SERVICE: InfraService | None = None
_INFRA_SERVICE_LOCK = threading.Lock()
COVER_STUDIO_SCHEDULER: CoverStudioScheduler | None = None

EMBY_ENV_FIELD_MAP: dict[str, str] = {
    "serverUrl": "APP_EMBY_SERVER_URL",
    "apiKey": "APP_EMBY_API_KEY",
    "clientName": "APP_EMBY_CLIENT_NAME",
    "tmdbToken": "APP_TMDB_TOKEN",
}
BOT_ENV_FIELD_MAP: dict[str, str] = {
    "telegramToken": "APP_BOT_TELEGRAM_TOKEN",
    "telegramChatId": "APP_BOT_TELEGRAM_CHAT_ID",
}
ADMIN_AUTH_ENV_FIELD_MAP: dict[str, str] = {
    "username": "APP_ADMIN_USERNAME",
    "password": "APP_ADMIN_PASSWORD",
    "passwordHash": "APP_ADMIN_PASSWORD_HASH",
}

PLAYBACK_EVENT_KEYWORDS = (
    "playback",
    "sessionstart",
    "sessionend",
    "play",
    "pause",
    "resume",
    "stop",
    "播放",
)
LIBRARY_EVENT_KEYWORDS = (
    "library",
    "itemadded",
    "newitem",
    "newitems",
    "scanfinished",
    "scancompleted",
    "新增",
    "入库",
    "媒体库",
)


def _now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _env_bool(name: str, default: bool = False) -> bool:
    raw = str(os.environ.get(name) or "").strip().lower()
    if not raw:
        return bool(default)
    return raw in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = str(os.environ.get(name) or "").strip()
    if not raw:
        return int(default)
    try:
        return int(raw)
    except Exception:
        return int(default)


def _write_project_event(
    *,
    level: str = "info",
    module: str = "system",
    action: str = "",
    message: str = "",
    user_id: str = "",
    ip: str = "",
    request_path: str = "",
    status: int | str = "",
    detail: Any = None,
) -> None:
    if module == "strm115":
        message = sanitize_strm_event(message)
        detail = sanitize_strm_event(detail)
        request_path = sanitize_strm_event(request_path)
    try:
        append_project_event(
            PROJECT_EVENT_LOG_FILE,
            level=level,
            module=module,
            action=action,
            message=message,
            user_id=user_id,
            ip=ip,
            request_path=request_path,
            status=status,
            detail=detail,
        )
    except Exception as err:  # pragma: no cover
        print(f"[project_log] write failed: {err}")


def _infra_service() -> InfraService:
    global _INFRA_SERVICE
    with _INFRA_SERVICE_LOCK:
        if _INFRA_SERVICE is None:
            _INFRA_SERVICE = InfraService(data_dir=DATA_DIR, event_logger=_write_project_event)
        return _INFRA_SERVICE


LIBRARY_TREND_SERVICE = LibraryTrendService()
HOST_METRICS_SERVICE = HostMetricsService.from_env()
INFRA_AUTO_UPDATE_STOP = threading.Event()


def _infra_auto_update_loop() -> None:
    """每 6 小时巡检一次开启「自动更新」的容器，有新版就排队重建。"""
    while not INFRA_AUTO_UPDATE_STOP.wait(6 * 3600):
        try:
            summary = _infra_service().run_auto_image_updates()
            if summary.get("queued"):
                _write_project_event(
                    level="info", module="docker", action="infra_auto_update",
                    message=f"自动更新巡检：检查 {summary.get('checked', 0)} 个容器，排队更新 {summary['queued']} 个。",
                )
        except Exception as err:
            print(f"[infra_auto_update] {err}")


def _cover_studio_service() -> CoverStudioService:
    global _COVER_STUDIO_SERVICE
    if _COVER_STUDIO_SERVICE is None:
        _COVER_STUDIO_SERVICE = CoverStudioService(data_dir=DATA_DIR)
    return _COVER_STUDIO_SERVICE


def _build_cover_emby_service(config: dict[str, Any]) -> EmbyCoverService:
    return EmbyCoverService(
        base_url=str(config.get("serverUrl") or "").strip(),
        api_key=str(config.get("apiKey") or "").strip(),
        client_name=str(config.get("clientName") or DEFAULT_EMBY_CLIENT_NAME).strip() or DEFAULT_EMBY_CLIENT_NAME,
    )


def _record_service_start(host: str, port: int) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if PROJECT_EVENT_STATE_FILE.exists():
        try:
            previous = json.loads(PROJECT_EVENT_STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            previous = {}
        if isinstance(previous, dict) and previous.get("state") == "running":
            _write_project_event(
                level="warning",
                module="docker",
                action="previous_exit_unclean",
                message="检测到上次服务未正常停止，可能发生过异常退出或容器重启。",
                detail=previous,
            )
    state = {"state": "running", "pid": os.getpid(), "startedAt": _now_iso(), "host": host, "port": port}
    PROJECT_EVENT_STATE_FILE.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
    _write_project_event(
        level="info",
        module="docker",
        action="service_started",
        message=f"服务已启动：http://{host}:{port}",
        status=200,
        detail={"pid": os.getpid(), "host": host, "port": port},
    )


def _record_service_stop(reason: str = "shutdown") -> None:
    if not PROJECT_EVENT_STATE_FILE.exists():
        return
    _write_project_event(
        level="info",
        module="docker",
        action="service_stopped",
        message="服务已正常停止。",
        detail={"pid": os.getpid(), "reason": reason},
    )
    try:
        PROJECT_EVENT_STATE_FILE.unlink(missing_ok=True)
    except OSError:
        pass


def _mark_webhook_received(event_type: str = "") -> None:
    with LAST_WEBHOOK_LOCK:
        LAST_WEBHOOK_STATE["lastReceivedAt"] = _now_iso()
        if str(event_type or "").strip() == "playback":
            LAST_WEBHOOK_STATE["lastPlaybackReceivedAt"] = LAST_WEBHOOK_STATE["lastReceivedAt"]


def _set_last_webhook_processed(*, event_type: str, result: str, detail: str = "") -> dict[str, str]:
    record = {
        "at": _now_iso(),
        "eventType": str(event_type or "").strip() or "unknown",
        "result": str(result or "").strip() or "unknown",
        "detail": str(detail or "").strip()[:320],
    }
    with LAST_WEBHOOK_LOCK:
        LAST_WEBHOOK_STATE["lastProcessed"] = record
        if record["eventType"] == "playback":
            LAST_WEBHOOK_STATE["lastPlaybackProcessed"] = dict(record)
    return record


def _build_webhook_status_payload() -> dict[str, Any]:
    with LAST_WEBHOOK_LOCK:
        last_received_at = str(LAST_WEBHOOK_STATE.get("lastReceivedAt") or "").strip()
        last_processed_raw = LAST_WEBHOOK_STATE.get("lastProcessed")
        last_processed = dict(last_processed_raw) if isinstance(last_processed_raw, dict) else None
        last_playback_received_at = str(LAST_WEBHOOK_STATE.get("lastPlaybackReceivedAt") or "").strip()
        last_playback_processed_raw = LAST_WEBHOOK_STATE.get("lastPlaybackProcessed")
        last_playback_processed = (
            dict(last_playback_processed_raw) if isinstance(last_playback_processed_raw, dict) else None
        )
    playback_status = {
        "received": bool(last_playback_received_at),
        "lastReceivedAt": last_playback_received_at or None,
        "lastProcessed": last_playback_processed,
        "result": "not_received",
        "detail": "最近未收到 Emby 播放回调，播放通知不会触发。",
    }
    if last_playback_received_at:
        playback_status["detail"] = "最近已收到 Emby 播放回调。"
        if last_playback_processed:
            playback_status["result"] = str(last_playback_processed.get("result") or "unknown").strip() or "unknown"
            playback_status["detail"] = str(last_playback_processed.get("detail") or "已处理最近一次播放回调").strip() or "已处理最近一次播放回调"
    return {
        "lastReceivedAt": last_received_at or None,
        "lastProcessed": last_processed,
        "lastPlaybackReceivedAt": last_playback_received_at or None,
        "lastPlaybackProcessed": last_playback_processed,
        "playbackStatus": playback_status,
        # backward compatibility for current UI logic
        "lastWebhook": last_processed,
    }


def _normalize_playback_user_rows(payload: Any) -> list[dict[str, Any]]:
    source = payload.get("Items") if isinstance(payload, dict) and isinstance(payload.get("Items"), list) else payload
    rows = source if isinstance(source, list) else []
    result: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        user_id = str(row.get("Id") or row.get("UserId") or "").strip()
        user_name = str(row.get("Name") or row.get("UserName") or row.get("Username") or "").strip()
        if not user_name and not user_id:
            continue
        dedupe_key = (user_name.casefold(), user_id.casefold())
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        policy = row.get("Policy") if isinstance(row.get("Policy"), dict) else {}
        result.append(
            {
                "id": user_id,
                "name": user_name,
                "disabled": bool(policy.get("IsDisabled", False)),
            }
        )
    return sorted(result, key=lambda item: (str(item.get("name") or "").casefold(), str(item.get("id") or "").casefold()))


def _playback_user_scope_matches(notification_config: Any, *, user_name: str = "", user_id: str = "") -> tuple[bool, str]:
    normalized = module_normalize_notification_config(notification_config)
    playback_runtime = normalized.get("runtime", {}).get("playback", {})
    user_scope = playback_runtime.get("userScope") if isinstance(playback_runtime.get("userScope"), dict) else {}
    mode = str(user_scope.get("mode") or "all").strip().lower() or "all"
    if mode != "selected":
        return True, ""

    selected_names = user_scope.get("selectedUserNames") if isinstance(user_scope.get("selectedUserNames"), list) else []
    selected_meta = user_scope.get("selectedUsersMeta") if isinstance(user_scope.get("selectedUsersMeta"), list) else []
    selected_name_keys = {str(name or "").strip().casefold() for name in selected_names if str(name or "").strip()}
    selected_id_keys = {
        str(row.get("id") or row.get("userId") or "").strip().casefold()
        for row in selected_meta
        if isinstance(row, dict) and str(row.get("id") or row.get("userId") or "").strip()
    }
    safe_user_name = str(user_name or "").strip()
    safe_user_id = str(user_id or "").strip()
    if safe_user_name and safe_user_name.casefold() in selected_name_keys:
        return True, ""
    if safe_user_id and safe_user_id.casefold() in selected_id_keys:
        return True, ""
    display_user = safe_user_name or safe_user_id or "未知用户"
    return False, f"播放用户 {display_user} 不在通知名单中"


def _json_clone(payload: dict[str, Any]) -> dict[str, Any]:
    return json.loads(json.dumps(payload, ensure_ascii=False))


def _redis_pack_command(parts: tuple[str, ...]) -> bytes:
    chunks: list[bytes] = [f"*{len(parts)}\r\n".encode("utf-8")]
    for part in parts:
        raw = str(part).encode("utf-8")
        chunks.append(f"${len(raw)}\r\n".encode("utf-8"))
        chunks.append(raw)
        chunks.append(b"\r\n")
    return b"".join(chunks)


def _redis_read_exact(sock: socket.socket, length: int) -> bytes:
    chunks: list[bytes] = []
    remaining = length
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("Redis connection closed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _redis_read_line(sock: socket.socket) -> bytes:
    chunks: list[bytes] = []
    while True:
        char = sock.recv(1)
        if not char:
            raise ConnectionError("Redis connection closed")
        if char == b"\r":
            lf = sock.recv(1)
            if lf != b"\n":
                raise ConnectionError("Invalid Redis response")
            return b"".join(chunks)
        chunks.append(char)


def _redis_read_response(sock: socket.socket) -> Any:
    prefix = sock.recv(1)
    if not prefix:
        raise ConnectionError("Redis connection closed")
    if prefix == b"+":
        return _redis_read_line(sock).decode("utf-8", errors="replace")
    if prefix == b"-":
        raise RuntimeError(_redis_read_line(sock).decode("utf-8", errors="replace"))
    if prefix == b":":
        return int(_redis_read_line(sock).decode("ascii", errors="replace") or "0")
    if prefix == b"$":
        length = int(_redis_read_line(sock).decode("ascii", errors="replace") or "-1")
        if length < 0:
            return None
        data = _redis_read_exact(sock, length)
        _redis_read_exact(sock, 2)
        return data.decode("utf-8", errors="replace")
    if prefix == b"*":
        length = int(_redis_read_line(sock).decode("ascii", errors="replace") or "0")
        return [_redis_read_response(sock) for _ in range(max(0, length))]
    raise ConnectionError("Unsupported Redis response")


def _redis_command(*parts: str) -> Any:
    if not ANNUAL_RANKING_REDIS_URL:
        return None
    parsed = urllib.parse.urlsplit(ANNUAL_RANKING_REDIS_URL)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (6380 if parsed.scheme == "rediss" else 6379)
    password = urllib.parse.unquote(parsed.password or "")
    db_raw = parsed.path.strip("/")
    db_index = int(db_raw or "0") if db_raw.isdigit() else 0

    raw_sock = socket.create_connection((host, port), timeout=1.2)
    sock: socket.socket
    if parsed.scheme == "rediss":
        sock = ssl.create_default_context().wrap_socket(raw_sock, server_hostname=host)
    else:
        sock = raw_sock
    with sock:
        if password:
            sock.sendall(_redis_pack_command(("AUTH", password)))
            _redis_read_response(sock)
        if db_index:
            sock.sendall(_redis_pack_command(("SELECT", str(db_index))))
            _redis_read_response(sock)
        sock.sendall(_redis_pack_command(tuple(str(part) for part in parts)))
        return _redis_read_response(sock)


def _annual_cache_memory_get(cache_key: str) -> dict[str, Any] | None:
    now = time.time()
    with ANNUAL_RANKING_CACHE_LOCK:
        entry = ANNUAL_RANKING_MEMORY_CACHE.get(cache_key)
        if not entry:
            return None
        expires_at, payload = entry
        if expires_at <= now:
            ANNUAL_RANKING_MEMORY_CACHE.pop(cache_key, None)
            return None
        cached = _json_clone(payload)
    cached["cached"] = True
    cached["cacheStore"] = "memory"
    return cached


def _annual_cache_memory_set(cache_key: str, payload: dict[str, Any], ttl_seconds: int) -> None:
    expires_at = time.time() + max(1, ttl_seconds)
    with ANNUAL_RANKING_CACHE_LOCK:
        ANNUAL_RANKING_MEMORY_CACHE[cache_key] = (expires_at, _json_clone(payload))


def _annual_cache_get(cache_key: str) -> dict[str, Any] | None:
    redis_key = f"vistamirror:annual-ranking:{cache_key}"
    if ANNUAL_RANKING_REDIS_URL:
        try:
            raw = _redis_command("GET", redis_key)
            if raw:
                cached = json.loads(str(raw))
                if isinstance(cached, dict):
                    cached["cached"] = True
                    cached["cacheStore"] = "redis"
                    return cached
        except Exception:
            pass
    return _annual_cache_memory_get(cache_key)


def _annual_cache_set(cache_key: str, payload: dict[str, Any], ttl_seconds: int) -> None:
    redis_key = f"vistamirror:annual-ranking:{cache_key}"
    stored = _json_clone(payload)
    stored["cached"] = False
    if ANNUAL_RANKING_REDIS_URL:
        try:
            _redis_command("SETEX", redis_key, str(max(1, ttl_seconds)), json.dumps(stored, ensure_ascii=False))
        except Exception:
            pass
    _annual_cache_memory_set(cache_key, stored, ttl_seconds)


def _normalize_invite_code(code: str) -> str:
    return str(code or "").strip().lower()


def _parse_expiry(value: str) -> date | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _effective_invite_status(invite: dict[str, Any]) -> str:
    raw_status = str(invite.get("status") or "active").lower()
    if raw_status in {"used", "已用"}:
        return "used"
    if raw_status not in {"active", "空闲", "idle", "free"}:
        return "invalid"

    expiry = _parse_expiry(str(invite.get("expiresAt") or ""))
    if expiry and expiry < date.today():
        return "expired"
    return "active"


def _default_bot_config() -> dict[str, Any]:
    return module_default_bot_config()


def _default_ai_config() -> dict[str, Any]:
    return module_default_ai_config()


def _default_moviepilot_config() -> dict[str, Any]:
    return module_default_moviepilot_config()


def _default_cover_studio_config() -> dict[str, Any]:
    return module_default_cover_studio_config()


def _default_notification_config() -> dict[str, Any]:
    return deepcopy_default_notification_config()


def _default_library_directory_config() -> dict[str, Any]:
    return {"roots": []}


def _normalize_bot_config(raw: Any) -> dict[str, Any]:
    return module_normalize_bot_config(raw)


def _normalize_ai_config(raw: Any) -> dict[str, Any]:
    return module_normalize_ai_config(raw)


def _normalize_moviepilot_config(raw: Any) -> dict[str, Any]:
    return module_normalize_moviepilot_config(raw)


def _normalize_cover_studio_config(raw: Any) -> dict[str, Any]:
    return module_normalize_cover_studio_config(raw)


def _normalize_notification_config(raw: Any, *, legacy_bot_config: Any = None) -> dict[str, Any]:
    return module_normalize_notification_config(raw, legacy_bot_config=legacy_bot_config)


def _clamp_positive_int(value: Any, *, fallback: int = 0, minimum: int = 0, maximum: int = 0) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        number = int(fallback or 0)
    if number < minimum:
        number = minimum
    if maximum > 0:
        number = min(number, maximum)
    return number


def _normalize_library_directory_config(raw: Any) -> dict[str, Any]:
    source = raw if isinstance(raw, dict) else {}
    raw_roots = source.get("roots")
    if not isinstance(raw_roots, list):
        raw_roots = source.get("directories") if isinstance(source.get("directories"), list) else []
    roots: list[dict[str, Any]] = []
    for item in raw_roots:
        if isinstance(item, str):
            item = {"path": item, "enabled": True}
        if not isinstance(item, dict):
            continue
        path = str(item.get("path") or "").strip()
        if not path:
            continue
        name = str(item.get("name") or pathlib.Path(path).name or "本地媒体库").strip() or "本地媒体库"
        enabled = bool(item.get("enabled", True))
        max_depth = _clamp_positive_int(item.get("maxDepth"), fallback=4, minimum=1, maximum=8)
        raw_categories = item.get("categories") if isinstance(item.get("categories"), list) else []
        categories: list[dict[str, Any]] = []
        for category in raw_categories:
            if isinstance(category, str):
                category = {"label": category}
            if not isinstance(category, dict):
                continue
            label = str(category.get("label") or category.get("name") or "").strip()
            aliases = category.get("aliases") if isinstance(category.get("aliases"), list) else []
            path_value = str(category.get("path") or category.get("relativePath") or "").strip()
            if not label and not path_value:
                continue
            categories.append(
                {
                    "label": label,
                    "aliases": [str(value).strip() for value in aliases if str(value).strip()],
                    "path": path_value,
                }
            )
        roots.append(
            {
                "name": name,
                "path": path,
                "enabled": enabled,
                "maxDepth": max_depth,
                "categories": categories,
            }
        )
    return {"roots": roots}


def _validate_bot_config(raw: Any) -> tuple[dict[str, Any] | None, str | None]:
    return module_validate_bot_config(raw)


def _validate_ai_config(raw: Any) -> tuple[dict[str, Any] | None, str | None]:
    return module_validate_ai_config(raw)


def _validate_moviepilot_config(raw: Any) -> tuple[dict[str, Any], str]:
    return module_validate_moviepilot_config(raw)


def _validate_notification_config(raw: Any, *, legacy_bot_config: Any = None) -> tuple[dict[str, Any] | None, str | None]:
    return module_validate_notification_config(raw, legacy_bot_config=legacy_bot_config)


def _env_override_value(env_name: str) -> str:
    return str(os.environ.get(env_name) or "").strip()


def _env_managed_emby_fields() -> list[str]:
    managed: list[str] = []
    for field, env_name in EMBY_ENV_FIELD_MAP.items():
        if _env_override_value(env_name):
            managed.append(field)
    return managed


def _env_managed_bot_fields() -> list[str]:
    managed: list[str] = []
    for field, env_name in BOT_ENV_FIELD_MAP.items():
        if _env_override_value(env_name):
            managed.append(field)
    return managed


NETWORK_ENV_FIELD_MAP: dict[str, str] = {
    "proxyUrl": "APP_NETWORK_PROXY_URL",
}


def _normalize_network_config(raw: Any) -> dict[str, Any]:
    source = raw if isinstance(raw, dict) else {}
    proxy = str(source.get("proxyUrl") or "").strip()
    # urllib 原生只支持 http/https 代理；socks 等其他协议一律视为未配置。
    if proxy and not re.match(r"^https?://", proxy, flags=re.IGNORECASE):
        proxy = ""
    return {"proxyUrl": proxy}


def _apply_network_env_overrides(raw: Any) -> dict[str, Any]:
    merged = _normalize_network_config(raw)
    for field, env_name in NETWORK_ENV_FIELD_MAP.items():
        env_value = _env_override_value(env_name)
        if env_value:
            merged[field] = _normalize_network_config({field: env_value}).get(field) or ""
    return merged


def _env_managed_network_fields() -> list[str]:
    managed: list[str] = []
    for field, env_name in NETWORK_ENV_FIELD_MAP.items():
        if _env_override_value(env_name):
            managed.append(field)
    return managed


def _network_proxy_url() -> str:
    try:
        with STORE_LOCK:
            store = _read_store_unlocked()
            config = _apply_network_env_overrides(store.get("networkConfig"))
    except Exception:
        config = _apply_network_env_overrides(None)
    return str(config.get("proxyUrl") or "").strip()


from backend_modules.outbound_network import open_request as _open_outbound, set_proxy_resolver

set_proxy_resolver(_network_proxy_url)


def _urlopen_global(request: urllib.request.Request, *, timeout: float, context: ssl.SSLContext | None = None):
    return _open_outbound(request, timeout=timeout, context=context)


set_registry_urlopen(_urlopen_global)  # Docker Hub 更新检测走全局代理


def _env_managed_ai_fields() -> list[str]:
    return env_managed_ai_fields()


def _env_managed_moviepilot_fields() -> list[str]:
    return env_managed_moviepilot_fields()


def _env_managed_drive115_fields() -> list[str]:
    return env_managed_drive115_fields()


def _default_hdhive_config() -> dict[str, Any]:
    return module_default_hdhive_config()


def _normalize_hdhive_config(raw: Any) -> dict[str, Any]:
    return module_normalize_hdhive_config(raw)


def _apply_hdhive_env_overrides(raw: Any) -> dict[str, Any]:
    return apply_hdhive_env_overrides(raw)


def _env_managed_hdhive_fields() -> list[str]:
    return env_managed_hdhive_fields()


def _save_hdhive_background_config(config: dict[str, Any]) -> None:
    with STORE_LOCK:
        store = _read_store_unlocked()
        stored = _normalize_hdhive_config(config)
        current = _normalize_hdhive_config(store.get("hdhiveConfig"))
        for field in _env_managed_hdhive_fields():
            stored[field] = current.get(field)
        store["hdhiveConfig"] = stored
        _write_store_unlocked(store)


def _hdhive_direct_checkin_loop() -> None:
    while not HDHIVE_CHECKIN_STOP.wait(60):
        try:
            with STORE_LOCK:
                store = _read_store_unlocked()
                config = _apply_hdhive_env_overrides(store.get("hdhiveConfig"))
            if not config.get("enabled") or str(config.get("authMode") or "") != "direct" or not config.get("autoCheckin"):
                continue
            if not config.get("accessToken") or "write" not in str(config.get("scopes") or "").split():
                continue
            try:
                from zoneinfo import ZoneInfo
                date_key = datetime.now(ZoneInfo(str(config.get("timezone") or "Asia/Shanghai"))).date().isoformat()
            except Exception:
                date_key = datetime.now(timezone.utc).date().isoformat()
            if str(config.get("lastCheckinDate") or "") == date_key:
                continue
            service = HDHiveService(config, save_config=_save_hdhive_background_config)
            result = service.checkin()
            _write_project_event(
                level="info", module="hdhive", action="hdhive_auto_checkin",
                message="影巢每日普通签到已执行。",
                detail={"checkedIn": bool(result.get("checked_in")), "points": result.get("points")},
            )
        except Exception as err:
            _write_project_event(
                level="warning", module="hdhive", action="hdhive_auto_checkin_failed",
                message="影巢每日签到失败。", detail={"error": str(err)},
            )


def _env_managed_admin_auth_fields() -> list[str]:
    managed: list[str] = []
    for field, env_name in ADMIN_AUTH_ENV_FIELD_MAP.items():
        if _env_override_value(env_name):
            managed.append(field)
    return managed


def _apply_emby_env_overrides(raw: Any) -> dict[str, Any]:
    source = raw if isinstance(raw, dict) else {}
    merged = {
        "serverUrl": str(source.get("serverUrl") or "").strip(),
        "apiKey": str(source.get("apiKey") or "").strip(),
        "clientName": str(source.get("clientName") or "").strip() or DEFAULT_EMBY_CLIENT_NAME,
        "tmdbEnabled": bool(source.get("tmdbEnabled")),
        "tmdbToken": str(source.get("tmdbToken") or "").strip(),
        "tmdbLanguage": str(source.get("tmdbLanguage") or "zh-CN").strip() or "zh-CN",
        "tmdbRegion": str(source.get("tmdbRegion") or "CN").strip().upper() or "CN",
        "updatedAt": str(source.get("updatedAt") or "").strip(),
    }
    for field, env_name in EMBY_ENV_FIELD_MAP.items():
        env_value = _env_override_value(env_name)
        if env_value:
            merged[field] = env_value
    legacy_tmdb_token = _env_override_value("TMDB_TOKEN")
    if legacy_tmdb_token and not _env_override_value("APP_TMDB_TOKEN"):
        merged["tmdbToken"] = legacy_tmdb_token
    if merged["tmdbToken"] and (legacy_tmdb_token or _env_override_value("APP_TMDB_TOKEN")):
        merged["tmdbEnabled"] = True
    return merged


def _normalize_emby_web_proxy_base(raw_url: Any) -> str:
    """Return the Emby web root for the dedicated STRM playback proxy.

    The normal Emby setting may point at either ``http://host:8096`` or its
    API base ``http://host:8096/emby``.  A browser-facing proxy must use the
    web root in both cases so requests such as ``/web/index.html`` stay valid.
    """
    value = str(raw_url or "").strip().rstrip("/")
    if not value:
        return ""
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        return ""
    path = parsed.path.rstrip("/")
    if path.lower().endswith("/emby"):
        path = path[:-5]
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, path.rstrip("/"), "", ""))


def _merge_emby_config_for_save(current: Any, submitted: Any) -> dict[str, Any]:
    existing = current if isinstance(current, dict) else {}
    incoming = submitted if isinstance(submitted, dict) else {}
    submitted_tmdb_token = str(incoming.get("tmdbToken") or "").strip()
    return {
        "serverUrl": str(incoming.get("serverUrl") or "").strip(),
        "apiKey": str(incoming.get("apiKey") or "").strip(),
        "clientName": str(incoming.get("clientName") or "").strip(),
        "tmdbEnabled": bool(incoming.get("tmdbEnabled")),
        "tmdbToken": submitted_tmdb_token or str(existing.get("tmdbToken") or "").strip(),
        "tmdbLanguage": str(incoming.get("tmdbLanguage") or existing.get("tmdbLanguage") or "zh-CN").strip() or "zh-CN",
        "tmdbRegion": str(incoming.get("tmdbRegion") or existing.get("tmdbRegion") or "CN").strip().upper() or "CN",
        "updatedAt": _now_iso(),
    }


def _apply_bot_env_overrides(raw: Any) -> dict[str, Any]:
    source = _normalize_bot_config(raw)
    merged = dict(source)
    for field, env_name in BOT_ENV_FIELD_MAP.items():
        env_value = _env_override_value(env_name)
        if env_value:
            merged[field] = env_value
    return _normalize_bot_config(merged)


def _notification_env_controlled_fields() -> list[str]:
    managed: list[str] = []
    if _env_override_value("APP_BOT_TELEGRAM_TOKEN"):
        managed.append("channels.telegram.botToken")
    if _env_override_value("APP_BOT_TELEGRAM_CHAT_ID"):
        managed.append("channels.telegram.chatId")
    return managed


def _apply_notification_env_overrides(raw: Any, *, legacy_bot_config: Any = None) -> dict[str, Any]:
    source = _normalize_notification_config(raw, legacy_bot_config=legacy_bot_config)
    merged = copy.deepcopy(source)
    channels = merged.get("channels") if isinstance(merged.get("channels"), dict) else {}
    telegram = channels.get("telegram") if isinstance(channels.get("telegram"), dict) else {}
    env_token = _env_override_value("APP_BOT_TELEGRAM_TOKEN")
    env_chat_id = _env_override_value("APP_BOT_TELEGRAM_CHAT_ID")
    if env_token:
        telegram["botToken"] = env_token
    if env_chat_id:
        telegram["chatId"] = env_chat_id
    channels["telegram"] = telegram
    merged["channels"] = channels
    return _normalize_notification_config(merged, legacy_bot_config=legacy_bot_config)


def _sync_bot_config_into_notification(current_notification: Any, bot_config: Any) -> dict[str, Any]:
    current = _normalize_notification_config(current_notification, legacy_bot_config=bot_config)
    legacy = migrate_bot_config_to_notification_config(bot_config)
    current["enabled"] = bool(legacy.get("enabled", current.get("enabled", True)))
    current["channels"]["telegram"].update(legacy.get("channels", {}).get("telegram", {}))
    current["channels"]["wecom"].update(legacy.get("channels", {}).get("wecom", {}))
    current["routes"]["telegram"].update(legacy.get("routes", {}).get("telegram", {}))
    current["templates"]["telegram"]["library.single"] = legacy.get("templates", {}).get("telegram", {}).get(
        "library.single",
        current["templates"]["telegram"].get("library.single", ""),
    )
    current["templates"]["telegram"]["library.grouped"] = legacy.get("templates", {}).get("telegram", {}).get(
        "library.grouped",
        current["templates"]["telegram"].get("library.grouped", ""),
    )
    current["templates"]["wecom"]["library.single"] = legacy.get("templates", {}).get("wecom", {}).get(
        "library.single",
        current["templates"]["wecom"].get("library.single", ""),
    )
    current["templates"]["wecom"]["library.grouped"] = legacy.get("templates", {}).get("wecom", {}).get(
        "library.grouped",
        current["templates"]["wecom"].get("library.grouped", ""),
    )
    current["runtime"] = legacy.get("runtime", current.get("runtime", {}))
    return _normalize_notification_config(current, legacy_bot_config=bot_config)


def _apply_ai_env_overrides(raw: Any) -> dict[str, Any]:
    return apply_ai_env_overrides(raw)


def _apply_moviepilot_env_overrides(raw: Any) -> dict[str, Any]:
    return module_apply_moviepilot_env_overrides(raw)


def _default_drive115_config() -> dict[str, Any]:
    return module_default_drive115_config()


def _normalize_drive115_config(raw: Any) -> dict[str, Any]:
    return module_normalize_drive115_config(raw)


def _apply_drive115_env_overrides(raw: Any) -> dict[str, Any]:
    return apply_drive115_env_overrides(raw)


def _env_controlled_fields_payload() -> dict[str, list[str]]:
    return {
        "embyConfig": _env_managed_emby_fields(),
        "botConfig": _env_managed_bot_fields(),
        "notificationConfig": _notification_env_controlled_fields(),
        "moviePilotConfig": _env_managed_moviepilot_fields(),
        "aiConfig": _env_managed_ai_fields(),
        "drive115Config": _env_managed_drive115_fields(),
        "hdhiveConfig": _env_managed_hdhive_fields(),
        "adminAuth": _env_managed_admin_auth_fields(),
    }


def _extract_json_error_message(raw: str) -> str:
    text = str(raw or "").strip()
    if not text:
        return "请求失败"
    try:
        payload = json.loads(text)
    except Exception:
        return text[:240]
    if isinstance(payload, dict):
        for key in ("description", "error", "message", "detail"):
            value = payload.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return text[:240]


def _is_local_or_private_host(host: str) -> bool:
    text = str(host or "").strip().lower()
    if not text:
        return True
    if text in {"localhost", "127.0.0.1", "::1", "0.0.0.0", "::"}:
        return True
    try:
        ip = ipaddress.ip_address(text)
        return bool(ip.is_private or ip.is_loopback or ip.is_link_local)
    except ValueError:
        pass
    if text.endswith(".in-addr.arpa") or text.endswith(".ip6.arpa"):
        return True
    if text.endswith(".local"):
        return True
    if "." not in text:
        return True  # Docker/container and intranet names are not public origins.
    return False


def _parse_origin_from_url(value: str) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme in {"http", "https"} and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}".rstrip("/")
    return ""


def _extract_host_from_origin(origin: str) -> str:
    parsed = urllib.parse.urlsplit(str(origin or "").strip())
    return str(parsed.hostname or "").strip().lower()


def _guess_public_origins_from_store() -> list[str]:
    candidates: list[str] = []
    try:
        with STORE_LOCK:
            store = _read_store_unlocked()
    except Exception:
        return candidates

    notification = store.get("notificationConfig") if isinstance(store, dict) else {}
    if isinstance(notification, dict):
        channels = notification.get("channels") if isinstance(notification.get("channels"), dict) else {}
        wecom = channels.get("wecom") if isinstance(channels.get("wecom"), dict) else {}
        callback_origin = _parse_origin_from_url(str(wecom.get("callbackUrl") or "").strip())
        if callback_origin and not _is_local_or_private_host(_extract_host_from_origin(callback_origin)):
            candidates.append(callback_origin)

    emby = store.get("embyConfig") if isinstance(store, dict) else {}
    if isinstance(emby, dict):
        server_origin = _parse_origin_from_url(str(emby.get("serverUrl") or "").strip())
        if server_origin and not _is_local_or_private_host(_extract_host_from_origin(server_origin)):
            candidates.append(server_origin)

    deduped: list[str] = []
    seen: set[str] = set()
    for candidate in candidates:
        safe = candidate.rstrip("/")
        if safe and safe not in seen:
            seen.add(safe)
            deduped.append(safe)
    return deduped


def _store_path() -> pathlib.Path:
    return app_store.store_path(
        base_dir=BASE_DIR,
        data_dir=DATA_DIR,
        store_file_name=STORE_FILE_NAME,
        legacy_store_file_name=LEGACY_STORE_FILE_NAME,
    )


def _read_store_unlocked() -> dict[str, Any]:
    def _default_store_factory() -> dict[str, Any]:
        return app_store.default_store_payload(
            default_notification_config=_default_notification_config,
            default_bot_config=_default_bot_config,
            default_ai_config=_default_ai_config,
            default_moviepilot_config=_default_moviepilot_config,
            default_cover_studio_config=_default_cover_studio_config,
            default_drive115_config=_default_drive115_config,
            default_hdhive_config=_default_hdhive_config,
            default_library_directory_config=_default_library_directory_config,
            default_network_config=lambda: _normalize_network_config(None),
            sync_notification_config_to_bot_config=sync_notification_config_to_bot_config,
        )

    return app_store.read_store_unlocked(
        path=_store_path(),
        default_store_factory=_default_store_factory,
        normalize_bot_config=_normalize_bot_config,
        normalize_notification_config=_normalize_notification_config,
        sync_notification_config_to_bot_config=sync_notification_config_to_bot_config,
        normalize_ai_config=_normalize_ai_config,
        normalize_moviepilot_config=_normalize_moviepilot_config,
        normalize_cover_studio_config=_normalize_cover_studio_config,
        normalize_drive115_config=_normalize_drive115_config,
        normalize_hdhive_config=_normalize_hdhive_config,
        normalize_library_directory_config=_normalize_library_directory_config,
        normalize_network_config=_normalize_network_config,
    )


def _write_store_unlocked(store: dict[str, Any]) -> None:
    app_store.write_store_unlocked(path=_store_path(), store=store)


def _read_login_backdrop_cache() -> dict[str, Any]:
    try:
        payload = json.loads(LOGIN_BACKDROP_CACHE_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(payload, dict):
        return {}
    posters = payload.get("posters")
    if not isinstance(posters, list):
        return {}
    safe_posters = []
    for item in posters:
        if not isinstance(item, dict):
            continue
        path = str(item.get("path") or "").strip()
        if not re.fullmatch(r"/[A-Za-z0-9_-]+\.(?:jpg|png|webp)", path):
            # 兼容旧版缓存：从完整 url 里提取 poster path
            url = str(item.get("url") or "").strip()
            match = re.search(r"(/[A-Za-z0-9_-]+\.(?:jpg|png|webp))$", url)
            path = match.group(1) if match else ""
        if not path:
            continue
        try:
            rating = round(float(item.get("rating") or 0), 1)
        except (TypeError, ValueError):
            rating = 0.0
        safe_posters.append({
            "path": path,
            "title": str(item.get("title") or "").strip(),
            "mediaType": "tv" if item.get("mediaType") == "tv" else "movie",
            "rating": rating,
        })
    if not safe_posters:
        return {}
    return {
        "fetchedAt": float(payload.get("fetchedAt") or 0),
        "posters": safe_posters,
    }


def _write_login_backdrop_cache(posters: list[dict[str, Any]]) -> None:
    payload = {"fetchedAt": time.time(), "posters": posters}
    try:
        LOGIN_BACKDROP_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        temporary = LOGIN_BACKDROP_CACHE_FILE.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        temporary.replace(LOGIN_BACKDROP_CACHE_FILE)
    except OSError:
        pass


def _login_backdrop_public_posters(posters: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Expose posters through the same-origin image proxy so browsers never need
    direct access to image.tmdb.org (often unreachable from CN networks)."""
    public: list[dict[str, Any]] = []
    for item in posters:
        path = str(item.get("path") or "").strip()
        if not path:
            continue
        public.append({
            "url": f"/api/public/login-backdrop/image?p={urllib.parse.quote(path)}",
            "title": str(item.get("title") or "").strip(),
            "mediaType": str(item.get("mediaType") or "movie"),
            "rating": float(item.get("rating") or 0),
        })
    return public


def _fetch_tmdb_image_bytes(poster_path: str) -> bytes | None:
    request = urllib.request.Request(
        f"https://image.tmdb.org/t/p/w342{poster_path}",
        headers={"Accept": "image/*", "User-Agent": "Vistamirror/1.0"},
    )
    try:
        with _urlopen_global(request, timeout=15) as response:
            return response.read(3 * 1024 * 1024)
    except Exception:
        return None


def _load_login_backdrop_image(poster_path: str) -> bytes | None:
    """Fetch one TMDB poster server-side with a permanent on-disk cache."""
    if not re.fullmatch(r"/[A-Za-z0-9_-]+\.(?:jpg|png|webp)", poster_path or ""):
        return None
    safe_name = hashlib.sha1(poster_path.encode("utf-8")).hexdigest() + pathlib.Path(poster_path).suffix
    cache_file = LOGIN_BACKDROP_IMAGE_DIR / safe_name
    cached = _read_login_backdrop_image_cache(cache_file)
    if cached is not None:
        return cached
    # 与趋势接口同理：DNS 被污染时 getaddrinfo 不受 timeout 约束，用线程做硬超时。
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        content = executor.submit(_fetch_tmdb_image_bytes, poster_path).result(timeout=18)
    except Exception:
        content = None
    finally:
        executor.shutdown(wait=False)
    if not content:
        return None
    return _write_login_backdrop_image_cache(cache_file, content)


def _read_login_backdrop_image_cache(cache_file: pathlib.Path) -> bytes | None:
    try:
        if cache_file.is_file() and cache_file.stat().st_size > 0:
            return cache_file.read_bytes()
    except OSError:
        pass
    return None


def _write_login_backdrop_image_cache(cache_file: pathlib.Path, content: bytes) -> bytes | None:
    if not content:
        return None
    try:
        LOGIN_BACKDROP_IMAGE_DIR.mkdir(parents=True, exist_ok=True)
        temporary = cache_file.with_suffix(".tmp")
        temporary.write_bytes(content)
        temporary.replace(cache_file)
    except OSError:
        pass
    return content


def _load_login_backdrop_emby_image(item_id: str, tag: str) -> bytes | None:
    """Fetch one Emby primary poster via the configured server, disk-cached.

    Lets the login wall work even when TMDB is unreachable: browsers only talk
    to VistaMirror, never to Emby directly, and the API key stays server-side.
    """
    if not re.fullmatch(r"[A-Za-z0-9]{1,64}", item_id or ""):
        return None
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", tag or ""):
        return None
    with STORE_LOCK:
        store = _read_store_unlocked()
        emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
    server_url = str(emby_config.get("serverUrl") or "").strip().rstrip("/")
    api_key = str(emby_config.get("apiKey") or "").strip()
    if not server_url or not api_key:
        return None
    cache_key = f"emby:{item_id}:{tag}"
    cache_file = LOGIN_BACKDROP_IMAGE_DIR / (hashlib.sha1(cache_key.encode("utf-8")).hexdigest() + ".jpg")
    cached = _read_login_backdrop_image_cache(cache_file)
    if cached is not None:
        return cached
    api_base = server_url if server_url.lower().endswith("/emby") else f"{server_url}/emby"
    query = urllib.parse.urlencode({"tag": tag, "maxWidth": 342, "quality": 90})
    request = urllib.request.Request(
        f"{api_base}/Items/{item_id}/Images/Primary?{query}",
        headers={"X-Emby-Token": api_key, "Accept": "image/*", "User-Agent": "Vistamirror/1.0"},
    )
    ssl_ctx = ssl._create_unverified_context()
    try:
        with urllib.request.urlopen(request, context=ssl_ctx, timeout=15) as response:
            content = response.read(3 * 1024 * 1024)
    except Exception:
        return None
    return _write_login_backdrop_image_cache(cache_file, content)


def _read_login_backdrop_emby_cache() -> dict[str, Any]:
    try:
        payload = json.loads(LOGIN_BACKDROP_EMBY_CACHE_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(payload, dict) or not isinstance(payload.get("posters"), list):
        return {}
    safe = []
    for item in payload["posters"]:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("embyId") or "").strip()
        tag = str(item.get("tag") or "").strip()
        if not item_id or not tag:
            continue
        try:
            rating = round(float(item.get("rating") or 0), 1)
        except (TypeError, ValueError):
            rating = 0.0
        safe.append({
            "embyId": item_id,
            "tag": tag,
            "title": str(item.get("title") or "").strip(),
            "mediaType": "tv" if item.get("mediaType") == "tv" else "movie",
            "rating": rating,
        })
    if not safe:
        return {}
    return {"fetchedAt": float(payload.get("fetchedAt") or 0), "posters": safe}


def _write_login_backdrop_emby_cache(posters: list[dict[str, Any]]) -> None:
    payload = {"fetchedAt": time.time(), "posters": posters}
    try:
        LOGIN_BACKDROP_EMBY_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        temporary = LOGIN_BACKDROP_EMBY_CACHE_FILE.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        temporary.replace(LOGIN_BACKDROP_EMBY_CACHE_FILE)
    except OSError:
        pass


def _fetch_emby_library_posters(server_url: str, api_key: str, *, limit: int = 60) -> list[dict[str, Any]]:
    api_base = server_url if server_url.lower().endswith("/emby") else f"{server_url}/emby"
    query = urllib.parse.urlencode({
        "IncludeItemTypes": "Movie,Series",
        "Recursive": "true",
        "ImageTypes": "Primary",
        "SortBy": "Random",
        "Limit": max(limit * 2, 120),
        "Fields": "Name,CommunityRating",
    })
    request = urllib.request.Request(
        f"{api_base}/Items?{query}",
        headers={"X-Emby-Token": api_key, "Accept": "application/json", "User-Agent": "Vistamirror/1.0"},
    )
    ssl_ctx = ssl._create_unverified_context()
    with urllib.request.urlopen(request, context=ssl_ctx, timeout=15) as response:
        result = json.loads(response.read().decode("utf-8", errors="replace"))
    items = result.get("Items") if isinstance(result, dict) else None
    if not isinstance(items, list):
        raise RuntimeError("Emby 返回了无法识别的响应。")
    posters: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for item in items:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("Id") or "").strip()
        tags = item.get("ImageTags") if isinstance(item.get("ImageTags"), dict) else {}
        tag = str(tags.get("Primary") or "").strip()
        if not item_id or not tag or item_id in seen_ids:
            continue
        seen_ids.add(item_id)
        try:
            rating = round(float(item.get("CommunityRating") or 0), 1)
        except (TypeError, ValueError):
            rating = 0.0
        posters.append({
            "embyId": item_id,
            "tag": tag,
            "title": str(item.get("Name") or "").strip(),
            "mediaType": "tv" if item.get("Type") == "Series" else "movie",
            "rating": rating,
        })
        if len(posters) >= limit:
            break
    if not posters:
        raise RuntimeError("Emby 媒体库中没有可用的海报。")
    return posters


def _get_login_backdrop_emby_payload(emby_config: dict[str, Any]) -> dict[str, Any]:
    """Fallback poster source: the user's own Emby library."""
    server_url = str(emby_config.get("serverUrl") or "").strip().rstrip("/")
    api_key = str(emby_config.get("apiKey") or "").strip()
    if not server_url or not api_key:
        return {"ok": True, "configured": False, "posters": []}
    with LOGIN_BACKDROP_LOCK:
        cache = _read_login_backdrop_emby_cache()
        now = time.time()
        if cache and now - float(cache.get("fetchedAt") or 0) < LOGIN_BACKDROP_EMBY_CACHE_TTL_SECONDS:
            posters = cache["posters"]
        else:
            try:
                posters = _fetch_emby_library_posters(server_url, api_key)
            except Exception:
                posters = cache["posters"] if cache else []
            else:
                _write_login_backdrop_emby_cache(posters)
        public = []
        for item in posters:
            public.append({
                "url": "/api/public/login-backdrop/image?src=emby&id={}&tag={}".format(
                    urllib.parse.quote(item["embyId"]), urllib.parse.quote(item["tag"])),
                "title": item["title"],
                "mediaType": item["mediaType"],
                "rating": float(item.get("rating") or 0),
            })
        return {"ok": True, "configured": bool(public), "posters": public, "source": "emby"}


def _fetch_tmdb_trending_posters(token: str, language: str, region: str) -> list[dict[str, Any]]:
    """Collect up to 3 trending pages (deduped) so each wall column gets ~10
    unique posters before the seamless-loop copy kicks in."""
    posters: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    for page in (1, 2, 3):
        query = urllib.parse.urlencode({"language": language, "region": region, "page": page})
        request = urllib.request.Request(
            f"https://api.themoviedb.org/3/trending/all/week?{query}",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "Accept-Language": language,
                "User-Agent": "Vistamirror/1.0",
            },
        )
        with _urlopen_global(request, timeout=12) as response:
            result = json.loads(response.read().decode("utf-8", errors="replace"))
        items = result.get("results") if isinstance(result, dict) else None
        if not isinstance(items, list):
            raise RuntimeError("TMDB 返回了无法识别的响应。")
        for item in items:
            if not isinstance(item, dict):
                continue
            media_type = str(item.get("media_type") or "")
            if media_type not in {"movie", "tv"}:
                continue
            poster_path = str(item.get("poster_path") or "").strip()
            if not poster_path.startswith("/") or poster_path in seen_paths:
                continue
            seen_paths.add(poster_path)
            title = str(item.get("title") or item.get("name") or "").strip()
            try:
                rating = round(float(item.get("vote_average") or 0), 1)
            except (TypeError, ValueError):
                rating = 0.0
            posters.append({
                "path": poster_path,
                "title": title,
                "mediaType": media_type,
                "rating": rating,
            })
            if len(posters) >= 60:
                return posters
    if not posters:
        raise RuntimeError("TMDB 趋势列表中没有可用的海报。")
    return posters


def _fetch_tmdb_trending_posters_bounded(token: str, language: str, region: str, *, hard_timeout: float = 15.0) -> list[dict[str, Any]] | None:
    """TMDB fetch with a wall-clock cap.

    ``urlopen``'s timeout does not cover DNS resolution; on networks where the
    domain is poisoned/blocked ``getaddrinfo`` can hang forever and wedge every
    request queued behind the backdrop lock. Run the fetch in a worker thread
    and give up after ``hard_timeout`` seconds instead. The orphaned thread
    dies on its own once the OS finally errors the lookup; attempts are
    rate-limited by LOGIN_BACKDROP_RETRY_SECONDS so leaks stay bounded."""
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        future = executor.submit(_fetch_tmdb_trending_posters, token, language, region)
        return future.result(timeout=hard_timeout)
    except Exception:
        return None
    finally:
        executor.shutdown(wait=False)


def _get_login_backdrop_payload() -> dict[str, Any]:
    """Public login-page backdrop: cached TMDB trending posters, never leaks the token.

    Falls back to the user's own Emby library when TMDB is not configured or
    unreachable, so the wall works on isolated networks too."""
    global LOGIN_BACKDROP_LAST_ATTEMPT
    with STORE_LOCK:
        store = _read_store_unlocked()
        emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
    token = str(emby_config.get("tmdbToken") or "").strip()
    language = str(emby_config.get("tmdbLanguage") or "zh-CN").strip() or "zh-CN"
    region = str(emby_config.get("tmdbRegion") or "CN").strip().upper() or "CN"
    if not token:
        return _get_login_backdrop_emby_payload(emby_config)

    def _respond(posters: list[dict[str, Any]], **flags: Any) -> dict[str, Any]:
        payload = {"ok": True, "configured": True, "posters": _login_backdrop_public_posters(posters), "source": "tmdb"}
        payload.update(flags)
        return payload

    # Only cheap cache/lock bookkeeping here; never hold the lock across network I/O.
    with LOGIN_BACKDROP_LOCK:
        cache = _read_login_backdrop_cache()
        now = time.time()
        fresh = bool(cache) and now - float(cache.get("fetchedAt") or 0) < LOGIN_BACKDROP_CACHE_TTL_SECONDS
        if fresh and cache and not any(float(p.get("rating") or 0) > 0 for p in cache["posters"]):
            # 旧版缓存没有评分字段（角标依赖），当作过期处理强制刷新
            fresh = False
        cooling = now - LOGIN_BACKDROP_LAST_ATTEMPT < LOGIN_BACKDROP_RETRY_SECONDS
        should_fetch = not fresh and not cooling
        if should_fetch:
            LOGIN_BACKDROP_LAST_ATTEMPT = now

    if fresh:
        return _respond(cache["posters"], cached=True)
    if cooling:
        if cache:
            return _respond(cache["posters"], stale=True)
        return _get_login_backdrop_emby_payload(emby_config)

    posters = _fetch_tmdb_trending_posters_bounded(token, language, region)
    if not posters:
        if cache:
            return _respond(cache["posters"], stale=True)
        emby_payload = _get_login_backdrop_emby_payload(emby_config)
        if emby_payload.get("posters"):
            return emby_payload
        return {"ok": True, "configured": True, "posters": [], "error": "upstream"}
    _write_login_backdrop_cache(posters)
    return _respond(posters)


def _read_strm115_config_unlocked() -> dict[str, Any]:
    try:
        payload = json.loads(STRM115_CONFIG_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default_strm115_config()
    return normalize_strm115_config(payload)


def _write_strm115_config_unlocked(config: dict[str, Any]) -> None:
    STRM115_CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporary = STRM115_CONFIG_FILE.with_suffix(".tmp")
    temporary.write_text(json.dumps(normalize_strm115_config(config), ensure_ascii=False, indent=2), encoding="utf-8")
    temporary.replace(STRM115_CONFIG_FILE)


def _write_strm_event(**event: Any) -> None:
    if event.get("action") in {"strm115_scan", "strm115_progress"}:
        detail = event.get("detail") if isinstance(event.get("detail"), dict) else {}
        with STRM115_PROGRESS_LOCK:
            STRM115_LIVE_PROGRESS["progress"] = {key: detail[key] for key in ("scanned", "videos", "created", "updated", "failed", "pages", "remainingDirectories") if key in detail}
    _write_project_event(**sanitize_strm_event(event))


def _begin_strm115_operation(label: str) -> None:
    with STRM115_PROGRESS_LOCK:
        STRM115_LIVE_PROGRESS.clear()
        STRM115_LIVE_PROGRESS.update(operationLabel=label, progress={})


def _strm115_schedule_loop() -> None:
    """Run one bounded incremental batch per interval; never overlaps manual sync."""
    last_run = 0.0
    while not STRM115_SCHEDULE_STOP.wait(30):
        with STRM115_LOCK:
            config = _read_strm115_config_unlocked()
        if not config.get("enabled") or not config.get("scheduleEnabled"):
            continue
        interval = max(3600, int(config.get("scheduleIntervalHours") or 12) * 3600)
        now = time.time()
        if now - last_run < interval:
            continue
        if not STRM115_SYNC_LOCK.acquire(blocking=False):
            continue
        _begin_strm115_operation("正在同步")
        try:
            service = Strm115Service(config=config, index_path=STRM115_INDEX_FILE, drive=Drive115Service(_apply_drive115_env_overrides(_read_store_unlocked().get("drive115Config"))), event_callback=_write_strm_event)
            result = service.sync(mode="safe_incremental")
            _write_project_event(level="info" if result.get("ok") else "warning", module="strm115", action="strm115_scheduled_sync", message="115 STRM 定时安全增量已执行。" if result.get("ok") else "定时同步部分完成，存在失败文件。", detail=result.get("summary") if isinstance(result.get("summary"), dict) else {})
            last_run = now
        except Exception as err:
            _write_project_event(level="error", module="strm115", action="strm115_scheduled_sync_failed", message="115 STRM 定时同步失败。", detail={"error": str(err)})
            last_run = now
        finally:
            STRM115_SYNC_LOCK.release()


def _sanitize_invite_record(raw: dict[str, Any]) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None

    code = str(raw.get("code") or "").strip()
    if not code:
        return None

    status = str(raw.get("status") or "active").strip().lower()
    if status in {"已用", "used"}:
        status = "已用"
    elif status in {"active", "空闲", "idle", "free"}:
        status = "空闲"
    else:
        status = "空闲"

    expires_at = str(raw.get("expiresAt") or "").strip()
    if expires_at and _parse_expiry(expires_at) is None:
        expires_at = ""

    initial_days_raw = raw.get("initialDays")
    if initial_days_raw in (None, "", "permanent"):
        initial_days_raw = raw.get("duration")
    initial_days: int | None
    if initial_days_raw in (None, "", "permanent"):
        initial_days = None
    else:
        try:
            parsed_days = int(initial_days_raw)
            initial_days = parsed_days if parsed_days > 0 else None
        except (TypeError, ValueError):
            initial_days = None

    return {
        "id": str(raw.get("id") or ""),
        "code": code,
        "label": str(raw.get("label") or "").strip(),
        "username": str(raw.get("username") or "").strip(),
        "plan": str(raw.get("plan") or "").strip(),
        "initialDays": initial_days,
        "duration": initial_days,
        "expiresAt": expires_at,
        "status": status,
        "createdAt": str(raw.get("createdAt") or _now_iso()),
        "usedAt": str(raw.get("usedAt") or "").strip(),
        "createdUserId": str(raw.get("createdUserId") or "").strip(),
        "usedUsername": str(raw.get("usedUsername") or "").strip(),
    }


def _merge_invites(existing: list[dict[str, Any]], incoming: list[dict[str, Any]]) -> list[dict[str, Any]]:
    existing_map: dict[str, dict[str, Any]] = {}
    for invite in existing:
        code_key = _normalize_invite_code(invite.get("code"))
        if code_key:
            existing_map[code_key] = invite

    merged_map: dict[str, dict[str, Any]] = {}
    for invite in incoming:
        code_key = _normalize_invite_code(invite.get("code"))
        if not code_key:
            continue

        prev = existing_map.get(code_key)
        if prev and _effective_invite_status(prev) == "used":
            invite["status"] = "已用"
            invite["usedAt"] = str(prev.get("usedAt") or _now_iso())
            invite["createdUserId"] = str(prev.get("createdUserId") or invite.get("createdUserId") or "")
            invite["usedUsername"] = str(prev.get("usedUsername") or invite.get("usedUsername") or "")
        merged_map[code_key] = invite

    for code_key, prev in existing_map.items():
        if code_key not in merged_map:
            merged_map[code_key] = prev

    return list(merged_map.values())


def _parse_positive_int(raw: Any) -> int | None:
    if raw in (None, "", "permanent"):
        return None
    try:
        parsed = int(raw)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _resolve_invite_days(payload: dict[str, Any]) -> int | None:
    if payload.get("permanent") is True:
        return None
    for key in ("duration", "days", "initialDays"):
        parsed = _parse_positive_int(payload.get(key))
        if parsed is not None:
            return parsed
    return 7


def _generate_invite_code(existing_codes: set[str]) -> str:
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    for _ in range(80):
        code = "".join(secrets.choice(alphabet) for _ in range(6))
        if code not in existing_codes:
            return code
    while True:
        code = secrets.token_hex(4)[:8].lower()
        if code not in existing_codes:
            return code


def _public_emby_server_hint(emby_config: dict[str, Any] | None = None) -> dict[str, str] | None:
    raw = str(os.environ.get("EMBY_PUBLIC_WEB_URL") or "").strip().rstrip("/")
    if not raw and emby_config:
        raw = str(emby_config.get("serverUrl") or "").strip().rstrip("/")
    if not raw:
        return None

    if raw.lower().endswith("/emby"):
        raw = raw[:-5].rstrip("/")
    web_url = raw if re.match(r"^https?://", raw, re.IGNORECASE) else f"https://{raw}"
    parsed = urllib.parse.urlsplit(web_url)
    host = parsed.hostname or ""
    if not host:
        return None

    try:
        parsed_port = parsed.port
    except ValueError:
        return None

    if parsed_port:
        port = str(parsed_port)
    elif parsed.scheme.lower() == "http":
        port = "80"
    else:
        port = "443"

    return {
        "webUrl": web_url,
        "host": host,
        "port": port,
        "label": "极速主线路",
    }


def _extract_moviepilot_subscribe_id(payload: Any) -> int | None:
    """Extract a subscription id from MoviePilot's nested MCP response variants."""

    def as_positive_int(value: Any) -> int | None:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return None
        return parsed if parsed > 0 else None

    def walk(value: Any, *, subscription_context: bool = False) -> int | None:
        if isinstance(value, str):
            try:
                return walk(json.loads(value), subscription_context=subscription_context)
            except (TypeError, ValueError):
                return None
        if isinstance(value, list):
            for child in value:
                found = walk(child, subscription_context=subscription_context)
                if found is not None:
                    return found
            return None
        if not isinstance(value, dict):
            return None
        for key in ("subscribe_id", "subscribeId", "subscription_id", "subscriptionId"):
            found = as_positive_int(value.get(key))
            if found is not None:
                return found
        kind = " ".join(str(value.get(key) or "") for key in ("type", "kind", "resource", "message")).lower()
        is_subscription = subscription_context or "subscr" in kind or "订阅" in kind or any(
            key in value for key in ("tmdb_id", "tmdbId", "media_id", "lack_episode", "lackEpisode", "start_episode", "startEpisode")
        )
        if is_subscription:
            found = as_positive_int(value.get("id"))
            if found is not None:
                return found
        for key in ("result", "data", "content", "text", "item", "subscribe", "subscription"):
            if key in value:
                found = walk(value[key], subscription_context=is_subscription or key in {"subscribe", "subscription"})
                if found is not None:
                    return found
        return None

    return walk(payload)


class AppHandler(SimpleHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def __init__(self, *args, **kwargs):
        runtime_dir = RUNTIME_DIR.resolve()
        runtime_dir.mkdir(parents=True, exist_ok=True)
        super().__init__(*args, directory=str(runtime_dir), **kwargs)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        # A STRM file is consumed by Emby directly, outside of the admin UI
        # session. The URL itself is protected by a server-only HMAC signature.
        if path.startswith("/api/strm/115/"):
            self._handle_strm115_playback(path, parsed.query)
            return
        # Login-page poster wall: public by design; only returns TMDB image CDN
        # URLs, the TMDB token stays server-side.
        if path == "/api/public/login-backdrop":
            self._handle_login_backdrop()
            return
        if path == "/api/public/login-backdrop/image":
            self._handle_login_backdrop_image(parsed.query)
            return
        if not self._enforce_admin_auth(method="GET", path=path):
            return

        if path == "/api/auth/me":
            self._handle_auth_me()
            return
        if path == "/api/auth/admin-credential-meta":
            self._handle_auth_admin_credential_meta()
            return
        if path == "/api/auth/profile":
            self._handle_admin_profile()
            return
        if path == "/api/auth/profile/avatar":
            self._handle_admin_profile_avatar()
            return

        if path == "/api/bot/config":
            self._handle_bot_config_get()
            return
        if path == "/api/notifications/config":
            self._handle_notifications_config_get()
            return
        if path == "/api/notifications/capabilities":
            self._handle_notifications_capabilities_get()
            return
        if path == "/api/notifications/playback-users":
            self._handle_notifications_playback_users_get()
            return
        if path == "/api/ai/directory/config":
            self._handle_ai_directory(False)
            return
        if path == "/api/ai/agent/task":
            self._handle_ai_agent_task("get")
            return
        if path == "/api/ai/config":
            self._handle_ai_config_get()
            return
        if path == "/api/moviepilot/config":
            self._handle_moviepilot_config_get()
            return
        if path == "/api/network/connectivity":
            rows = self._connectivity_targets()
            self._send_json(200, {"ok": True, "targets": [public_target(row) for row in rows]})
            return
        if path == "/api/tmdb/config":
            self._handle_tmdb_config(False)
            return
        if path == "/api/network/config":
            self._handle_network_config_get()
            return
        if path == "/api/moviepilot/capabilities":
            self._handle_moviepilot_capabilities()
            return
        if path == "/api/moviepilot/discover-sources":
            self._handle_moviepilot_discover_sources()
            return
        if path == "/api/moviepilot/image":
            self._handle_moviepilot_image(parsed.query)
            return
        if path == "/api/cover-studio/config":
            self._handle_cover_studio_config_get()
            return
        if path == "/api/cover-studio/views":
            self._handle_cover_studio_views_get()
            return
        if path == "/api/cover-studio/status":
            self._handle_cover_studio_status_get(parsed.query)
            return
        if path == "/api/drive115/config":
            self._handle_drive115_config_get()
            return
        if path == "/api/drive115/strm/config":
            self._handle_strm115_config_get()
            return
        if path == "/api/drive115/strm/status":
            self._handle_strm115_status_get()
            return
        if path == "/api/drive115/strm/logs":
            self._handle_strm115_logs_get()
            return
        if path == "/api/drive115/qrcode/status":
            self._handle_drive115_qrcode_status(parsed.query)
            return
        if path == "/api/hdhive/config":
            self._handle_hdhive_config_get()
            return
        if path == "/api/hdhive/oauth/start":
            self._handle_hdhive_oauth_start()
            return
        if path == "/api/hdhive/oauth/status":
            self._handle_hdhive_oauth_status(parsed.query)
            return
        if path == "/api/hdhive/oauth/callback":
            self._handle_hdhive_oauth_callback(parsed.query)
            return
        if path == "/api/bot/webhook-url":
            self._handle_bot_webhook_url_get()
            return
        if path == "/api/bot/webhook-status":
            self._handle_bot_webhook_status_get()
            return
        if path == "/api/v1/webhook":
            self._handle_emby_webhook_probe_get(parsed.query)
            return
        if path == "/api/logs":
            self._handle_project_logs_query(parsed.query)
            return
        if path == "/api/logs/download":
            self._handle_project_logs_download()
            return
        if path == "/api/infra/config":
            self._handle_infra_config_get()
            return
        if path == "/api/infra/host/status":
            self._handle_infra_host_status_get(parsed.query)
            return
        if path == "/api/infra/docker/inventory":
            self._handle_infra_docker_inventory_get(parsed.query)
            return
        if path == "/api/infra/docker/stats":
            self._handle_infra_docker_stats_get(parsed.query)
            return
        if path == "/api/infra/container/logs":
            self._handle_infra_container_logs_get(parsed.query)
            return
        if path == "/api/dashboard/host-metrics":
            self._send_json(200, {"ok": True, "status": HOST_METRICS_SERVICE.snapshot()})
            return
        if path == "/api/emby/ping":
            self._handle_emby_ping()
            return
        if path == "/api/dashboard/library-trend":
            self._handle_dashboard_library_trend(parsed.query)
            return
        if path == "/api/infra/docker/check-updates":
            self._handle_infra_docker_check_updates_get(parsed.query)
            return
        if path == "/api/infra/operations":
            self._handle_infra_operations_get(parsed.query)
            return
        if path.startswith("/api/bot/wecom_webhook"):
            self._handle_wecom_verify()
            return
        if path == "/api/ranking/annual":
            self._handle_annual_ranking(parsed.query)
            return
        if path == "/api/playback/history":
            self._handle_playback_history_query(parsed.query)
            return
        if path == "/api/missing/list":
            self._handle_missing_list_query(parsed.query)
            return
        if path == "/api/missing/scan/status":
            self._handle_missing_scan_status()
            return
        if path.startswith("/api/emby"):
            self._proxy_emby()
            return
        if path == "/api/invite/sync-status":
            self._handle_invite_sync_status()
            return
        if path == "/api/invite/list":
            self._handle_invite_list()
            return
        if path.startswith("/api/invite/"):
            self._handle_invite_query(path)
            return
        if INVITE_PAGE_PATH_PATTERN.match(path):
            self._handle_invite_register_page(path, parsed.query)
            return
        super().do_GET()

    def do_HEAD(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path.startswith("/api/strm/115/"):
            self._handle_strm115_playback(parsed.path, parsed.query)
            return
        if not self._enforce_admin_auth(method="HEAD", path=parsed.path):
            return
        super().do_HEAD()

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        if not self._enforce_admin_auth(method="POST", path=path):
            return

        if path == "/api/auth/login":
            self._handle_auth_login()
            return
        if path == "/api/auth/logout":
            self._handle_auth_logout()
            return
        if path == "/api/auth/admin-credentials":
            self._handle_auth_admin_credentials_update()
            return
        if path == "/api/auth/profile":
            self._handle_admin_profile(save=True)
            return

        if path == "/api/bot/config":
            self._handle_bot_config_save()
            return
        if path == "/api/infra/hosts/save":
            self._handle_infra_host_save()
            return
        if path == "/api/infra/hosts/test":
            self._handle_infra_host_test()
            return
        if path == "/api/infra/hosts/delete":
            self._handle_infra_host_delete()
            return
        if path == "/api/infra/projects/save":
            self._handle_infra_project_save()
            return
        if path == "/api/infra/projects/delete":
            self._handle_infra_project_delete()
            return
        if path == "/api/infra/containers/action":
            self._handle_infra_container_action()
            return
        if path == "/api/infra/containers/update":
            self._handle_infra_container_update()
            return
        if path == "/api/infra/containers/restart-policy":
            self._handle_infra_container_restart_policy()
            return
        if path == "/api/infra/containers/auto-update":
            self._handle_infra_container_auto_update()
            return
        if path == "/api/infra/images/pull":
            self._handle_infra_image_pull()
            return
        if path == "/api/infra/compose/action":
            self._handle_infra_compose_action()
            return
        if path == "/api/notifications/config":
            self._handle_notifications_config_save()
            return
        if path == "/api/notifications/test":
            self._handle_notifications_test()
            return
        if path == "/api/notifications/preview":
            self._handle_notifications_preview()
            return
        if path == "/api/ai/models":
            self._handle_ai_config_test(models_only=True)
            return
        if path == "/api/ai/directory/config":
            self._handle_ai_directory(True)
            return
        if path == "/api/ai/agent/start":
            self._handle_ai_agent_task("start")
            return
        if path == "/api/ai/agent/confirm":
            self._handle_ai_agent_task("confirm")
            return
        if path == "/api/ai/agent/cancel":
            self._handle_ai_agent_task("cancel")
            return
        if path == "/api/ai/config":
            self._handle_ai_config_save()
            return
        if path == "/api/moviepilot/config":
            self._handle_moviepilot_config_save()
            return
        if path == "/api/network/connectivity":
            payload = self._read_json_body()
            if payload is None:
                return
            target_id = payload.get("targetId") if isinstance(payload, dict) else None
            row = next((row for row in self._connectivity_targets() if row["id"] == target_id), None)
            if row is None:
                self._send_json(400, {"ok": False, "error": "未知检测目标"})
                return
            self._send_json(200, {"ok": True, "result": connectivity_probe(row)})
            return
        if path == "/api/tmdb/config":
            self._handle_tmdb_config(True)
            return
        if path == "/api/network/config":
            self._handle_network_config_save()
            return
        if path == "/api/network/test":
            self._handle_network_test()
            return
        if path == "/api/moviepilot/test":
            self._handle_moviepilot_config_test()
            return
        if path == "/api/moviepilot/search":
            self._handle_moviepilot_search()
            return
        if path == "/api/discovery/search":
            self._handle_discovery_search()
            return
        if path == "/api/discovery/feed":
            self._handle_discovery_feed()
            return
        if path == "/api/discovery/library":
            self._handle_discovery_library()
            return
        if path == "/api/discovery/detail":
            self._handle_discovery_detail()
            return
        if path == "/api/moviepilot/explore":
            self._handle_moviepilot_explore()
            return
        if path == "/api/moviepilot/detail":
            self._handle_moviepilot_detail()
            return
        if path == "/api/moviepilot/subscribe":
            self._handle_moviepilot_subscribe()
            return
        if path == "/api/moviepilot/tool":
            self._handle_moviepilot_tool()
            return
        if path == "/api/moviepilot/resources/search":
            self._handle_moviepilot_resource_search()
            return
        if path == "/api/moviepilot/resources/download":
            self._handle_moviepilot_resource_download()
            return
        if path == "/api/moviepilot/subscriptions/query":
            self._handle_moviepilot_subscriptions_query()
            return
        if path == "/api/moviepilot/subscriptions/action":
            self._handle_moviepilot_subscriptions_action()
            return
        if path == "/api/moviepilot/downloads/query":
            self._handle_moviepilot_downloads_query()
            return
        if path == "/api/moviepilot/downloads/action":
            self._handle_moviepilot_downloads_action()
            return
        if path == "/api/moviepilot/organize/query":
            self._handle_moviepilot_organize_query()
            return
        if path == "/api/moviepilot/organize/action":
            self._handle_moviepilot_organize_action()
            return
        if path == "/api/moviepilot/workbench/options":
            self._handle_moviepilot_workbench_options()
            return
        if path == "/api/cover-studio/config":
            self._handle_cover_studio_config_save()
            return
        if path == "/api/cover-studio/preview":
            self._handle_cover_studio_preview()
            return
        if path == "/api/cover-studio/apply":
            self._handle_cover_studio_apply()
            return
        if path == "/api/cover-studio/restore":
            self._handle_cover_studio_restore()
            return
        if path == "/api/cover-studio/schedule/run":
            self._handle_cover_studio_schedule_run()
            return
        if path == "/api/ai/test":
            self._handle_ai_config_test()
            return
        if path == "/api/tmdb/test":
            self._handle_tmdb_test()
            return
        if path == "/api/drive115/config":
            self._handle_drive115_config_save()
            return
        if path == "/api/drive115/strm/config":
            self._handle_strm115_config_save()
            return
        if path == "/api/drive115/strm/playback-test":
            self._handle_strm115_playback_test()
            return
        if path == "/api/drive115/strm/entry-check":
            self._handle_strm115_entry_check()
            return
        if path == "/api/drive115/strm/sync":
            self._handle_strm115_sync()
            return
        if path == "/api/drive115/strm/rewrite-links":
            self._handle_strm115_rewrite_links()
            return
        if path == "/api/drive115/strm/cleanup":
            self._handle_strm115_cleanup()
            return
        if path == "/api/drive115/strm/emby-refresh":
            self._handle_strm115_emby_refresh()
            return
        if path == "/api/drive115/test":
            self._handle_drive115_test()
            return
        if path == "/api/drive115/parse":
            self._handle_drive115_parse()
            return
        if path == "/api/drive115/transfer":
            self._handle_drive115_transfer()
            return
        if path == "/api/drive115/qrcode/start":
            self._handle_drive115_qrcode_start()
            return
        if path == "/api/drive115/qrcode/stop":
            self._handle_drive115_qrcode_stop()
            return
        if path == "/api/hdhive/config":
            self._handle_hdhive_config_save()
            return
        if path == "/api/hdhive/test":
            self._handle_hdhive_test()
            return
        if path == "/api/hdhive/oauth/disconnect":
            self._handle_hdhive_disconnect()
            return
        if path == "/api/hdhive/checkin":
            self._handle_hdhive_checkin()
            return
        if path == "/api/hdhive/search":
            self._handle_hdhive_search()
            return
        if path == "/api/hdhive/transfer":
            self._handle_hdhive_transfer()
            return
        if path == "/api/bot/test":
            self._handle_bot_test()
            return
        if path == "/api/logs/client":
            self._handle_project_logs_client()
            return
        if path == "/api/v1/webhook":
            self._handle_emby_webhook(parsed.query)
            return
        if path.startswith("/api/bot/wecom_webhook"):
            self._handle_wecom_event()
            return
        if path.startswith("/api/emby"):
            self._proxy_emby()
            return
        if path == "/api/register":
            self._handle_register_api()
            return
        if path == "/api/missing/scan":
            self._handle_missing_scan()
            return
        if path == "/api/invite/generate":
            self._handle_invite_generate()
            return
        if path == "/api/invite/sync":
            self._handle_invite_sync()
            return
        register_match = INVITE_API_REGISTER_PATTERN.match(path)
        if register_match:
            code = urllib.parse.unquote(register_match.group(1))
            self._handle_invite_register(code)
            return
        self.send_error(405, "Method Not Allowed")

    def do_PUT(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        if not self._enforce_admin_auth(method="PUT", path=path):
            return
        if self.path.startswith("/api/emby"):
            self._proxy_emby()
            return
        self.send_error(405, "Method Not Allowed")

    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        if not self._enforce_admin_auth(method="DELETE", path=parsed.path):
            return
        if parsed.path == "/api/logs":
            self._handle_project_logs_clear()
            return
        if self.path.startswith("/api/emby"):
            self._proxy_emby()
            return
        self.send_error(405, "Method Not Allowed")

    def _client_ip(self) -> str:
        forwarded = str(self.headers.get("X-Forwarded-For") or "").split(",", 1)[0].strip()
        if forwarded:
            return forwarded
        return str(self.client_address[0] if self.client_address else "")

    def _is_https_request(self) -> bool:
        forwarded_proto = str(self.headers.get("X-Forwarded-Proto") or "").strip().lower()
        if forwarded_proto:
            return forwarded_proto == "https"
        return bool(getattr(self.connection, "cipher", None))

    def _is_static_path(self, path: str) -> bool:
        lower = str(path or "").strip().lower()
        if not lower:
            return False
        if lower in {"/", "/index.html"}:
            return True
        if lower.startswith("/assets/"):
            return True
        if lower.startswith("/runtime/"):
            return True
        static_ext = (
            ".css",
            ".js",
            ".png",
            ".jpg",
            ".jpeg",
            ".webp",
            ".svg",
            ".ico",
            ".map",
            ".woff",
            ".woff2",
            ".ttf",
            ".otf",
            ".json",
            ".txt",
        )
        return lower.endswith(static_ext)

    def _is_auth_exempt(self, *, method: str, path: str) -> bool:
        verb = str(method or "GET").upper()
        normalized = str(path or "").strip()
        if not normalized.startswith("/api/"):
            return True

        if normalized in {"/api/auth/me", "/api/auth/login", "/api/auth/logout"}:
            return True
        if verb == "GET" and INVITE_API_GET_PATTERN.match(normalized):
            return True
        if verb == "POST" and (INVITE_API_REGISTER_PATTERN.match(normalized) or normalized == "/api/register"):
            return True
        if normalized == "/api/v1/webhook":
            return True
        if normalized.startswith("/api/bot/wecom_webhook"):
            return True
        return False

    def _enforce_admin_auth(self, *, method: str, path: str) -> bool:
        service = ADMIN_AUTH_SERVICE
        if service is None or not service.enabled:
            return True
        if self._is_auth_exempt(method=method, path=path):
            return True

        authorized, username = service.auth_me(
            cookie_header=str(self.headers.get("Cookie") or ""),
            client_ip=self._client_ip(),
        )
        if authorized:
            return True

        self._log_event(
            level="warning",
            module="auth",
            action="admin_auth_required",
            message="后台接口访问被拦截：未登录或会话过期。",
            user_id=username,
            status=401,
            detail={"method": method, "path": path},
        )
        self._send_json(401, {"ok": False, "error": "unauthorized", "authEnabled": True})
        return False

    def _log_event(
        self,
        *,
        level: str = "info",
        module: str = "system",
        action: str = "",
        message: str = "",
        user_id: str = "",
        status: int | str = "",
        detail: Any = None,
    ) -> None:
        _write_project_event(
            level=level,
            module=module,
            action=action,
            message=message,
            user_id=user_id,
            ip=self._client_ip(),
            request_path=urllib.parse.urlsplit(self.path).path,
            status=status,
            detail=detail,
        )

    def _handle_project_logs_query(self, raw_query: str) -> None:
        params = urllib.parse.parse_qs(raw_query or "")
        level = str((params.get("level") or [""])[0]).strip()
        module = str((params.get("module") or [""])[0]).strip()
        keyword = str((params.get("q") or [""])[0]).strip()
        try:
            limit = int(str((params.get("limit") or ["200"])[0]).strip() or "200")
        except ValueError:
            limit = 200
        events, total = read_project_events(
            PROJECT_EVENT_LOG_FILE,
            level=level,
            module=module,
            keyword=keyword,
            limit=limit,
        )
        self._send_json(200, {"ok": True, "events": events, "total": total, "returned": len(events)})

    def _handle_playback_history_query(self, raw_query: str) -> None:
        params = urllib.parse.parse_qs(raw_query or "")
        try:
            limit = int(str((params.get("limit") or ["300"])[0]).strip() or "300")
        except Exception:
            limit = 300
        try:
            scan_limit = int(str((params.get("scanLimit") or ["2000"])[0]).strip() or "2000")
        except Exception:
            scan_limit = 2000
        keyword = str((params.get("q") or [""])[0]).strip()
        username = str((params.get("user") or [""])[0]).strip()

        with STORE_LOCK:
            store = _read_store_unlocked()
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
        server_url = str(emby_config.get("serverUrl") or "").strip()
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not server_url or not api_key:
            self._log_event(
                level="warning",
                module="playback",
                action="playback_history_api_failed",
                message="读取播放历史失败：Emby 配置缺失。",
                status=400,
                detail={"limit": limit, "scanLimit": scan_limit},
            )
            self._send_json(400, {"ok": False, "error": "请先在系统设置里配置 Emby 地址和 API Key。", "rows": [], "debug": {}})
            return
        if not server_url.lower().endswith("/emby"):
            server_url = f"{server_url.rstrip('/')}/emby"

        service = PlaybackHistoryService(
            fetcher=lambda path: self._emby_request(base_url=server_url, api_key=api_key, path=path, method="GET")
        )
        try:
            result = service.collect(limit=limit, scan_limit=scan_limit, keyword=keyword, username=username)
        except Exception as err:
            self._log_event(
                level="error",
                module="playback",
                action="playback_history_api_failed",
                message="读取播放历史失败：Emby 活动日志请求异常。",
                status=502,
                detail={"error": str(err)[:300], "limit": limit, "scanLimit": scan_limit},
            )
            self._send_json(502, {"ok": False, "error": f"读取播放历史失败：{err}", "rows": [], "debug": {}})
            return

        rows = result.get("rows") if isinstance(result, dict) else []
        debug = result.get("debug") if isinstance(result, dict) else {}
        warning = str(result.get("warning") or "").strip() if isinstance(result, dict) else ""
        self._log_event(
            level="warning" if warning else "info",
            module="playback",
            action="playback_history_api_collected",
            message=warning or "播放历史统一接口已返回结果。",
            status=200,
            detail={
                "rows": len(rows) if isinstance(rows, list) else 0,
                "debug": debug if isinstance(debug, dict) else {},
                "query": {"q": keyword, "user": username, "limit": limit, "scanLimit": scan_limit},
            },
        )
        self._send_json(
            200,
            {
                "ok": True,
                "rows": rows if isinstance(rows, list) else [],
                "debug": debug if isinstance(debug, dict) else {},
                "warning": warning,
            },
        )

    def _handle_missing_scan(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return

        with STORE_LOCK:
            store = _read_store_unlocked()
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
        server_url = str(emby_config.get("serverUrl") or "").strip()
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not server_url or not api_key:
            self._send_json(400, {"ok": False, "error": "请先在系统设置里配置 Emby 地址和 API Key。"})
            return
        if not server_url.lower().endswith("/emby"):
            server_url = f"{server_url.rstrip('/')}/emby"

        tmdb_token = str(
            payload.get("tmdbToken")
            or os.environ.get("APP_TMDB_TOKEN")
            or os.environ.get("TMDB_TOKEN")
            or ""
        ).strip()
        tmdb_language = str(payload.get("tmdbLanguage") or "zh-CN").strip() or "zh-CN"
        tmdb_region = str(payload.get("tmdbRegion") or "CN").strip().upper() or "CN"
        try:
            scan_limit = int(str(payload.get("scanLimit") or "1200").strip() or "1200")
        except Exception:
            scan_limit = 1200

        if not tmdb_token:
            self._send_json(400, {"ok": False, "error": "缺少 TMDB Token，请先在系统设置里填写并保存。"})
            return

        scan_limit = max(20, min(5000, scan_limit))
        series_id = str(payload.get("seriesId") or "").strip()
        if series_id:
            previous = self._read_missing_scan_cache()
            if str((previous.get("debug") or {}).get("calculation") or "") != "shared_strict_ai_result":
                self._send_json(400, {"ok": False, "error": "请先完成一次完整巡检。"})
                return
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", series_id) or not any(
                str(row.get("embySeriesId") or "") == series_id for row in previous.get("rows", [])
            ):
                self._send_json(400, {"ok": False, "error": "该作品已不在待处理结果中，请刷新结果。"})
                return
        started_at = datetime.now().isoformat(timespec="seconds")
        # Claim the shared worker slot atomically: full and single scans must
        # never race when committing the same snapshot.
        with MISSING_SCAN_STATE_LOCK:
            accepted = not MISSING_SCAN_STATE.get("running")
            if accepted:
                MISSING_SCAN_STATE.update(running=True, startedAt=started_at)
        if not accepted:
            self._send_json(202, {"ok": True, "accepted": False, "status": _missing_scan_state_snapshot()})
            return
        _update_missing_scan_state(
            running=True,
            startedAt=started_at,
            finishedAt="",
            error="",
            progress={"phase": "starting", "completed": 0, "total": 0, "currentTitle": ""},
            summary={},
            warnings=[],
            mode="single" if series_id else "full",
            seriesId=series_id,
        )
        self._log_event(
            level="info",
            module="system",
            action="missing_scan_started",
            message="缺集巡检已开始。",
            status=200,
            detail={"scanLimit": scan_limit},
        )
        service = MissingEpisodeService(
            emby_fetcher=lambda path: self._emby_request(base_url=server_url, api_key=api_key, path=path, method="GET"),
            tmdb_token=tmdb_token,
            tmdb_language=tmdb_language,
            tmdb_region=tmdb_region,
            metadata_cache_path=DATA_DIR / "missing_tmdb_cache.sqlite3",
            force_refresh=payload.get("forceRefresh") is True,
            urlopen=_urlopen_global,
        )

        worker = threading.Thread(
            target=self._run_missing_scan_job,
            kwargs={"service": service, "scan_limit": scan_limit, "series_id": series_id},
            name="missing-episode-scan",
            daemon=True,
        )
        worker.start()
        self._send_json(202, {"ok": True, "accepted": True, "status": _missing_scan_state_snapshot()})

    def _run_missing_scan_job(self, *, service: MissingEpisodeService, scan_limit: int, series_id: str = "") -> None:
        def update_progress(progress: dict[str, Any]) -> None:
            _update_missing_scan_state(progress=progress)

        try:
            if series_id:
                update_progress({"phase": "comparing", "completed": 0, "total": 1})
                checked = service.scan_one(series_id)["row"]
                result = merge_missing_recheck(self._read_missing_scan_cache(), checked)
                update_progress({"phase": "completed", "completed": 1, "total": 1, "currentTitle": checked.get("seriesName", "")})
            else:
                result = service.scan(scan_limit=scan_limit, progress_callback=update_progress)
                if (result.get("debug") or {}).get("upstreamError"):
                    raise RuntimeError("读取 Emby 剧集列表失败，上次结果已保留。")
        except urllib.error.HTTPError as err:
            raw_detail = err.read().decode("utf-8", errors="replace")
            detail = {"status": err.code, "error": raw_detail[:300], "scanLimit": scan_limit}
            self._log_event(
                level="error",
                module="system",
                action="missing_scan_failed",
                message="缺集巡检失败：上游请求返回异常。",
                status=502,
                detail=detail,
            )
            _update_missing_scan_state(
                running=False,
                finishedAt=datetime.now().isoformat(timespec="seconds"),
                error="缺集巡检失败：上游请求异常。",
                progress={"phase": "failed"},
                warnings=["缺集巡检失败：上游请求异常。"],
            )
            return
        except Exception as err:
            detail = {"error": str(err)[:300], "scanLimit": scan_limit}
            self._log_event(
                level="error",
                module="system",
                action="missing_scan_failed",
                message="缺集巡检失败：服务异常。",
                status=502,
                detail=detail,
            )
            _update_missing_scan_state(
                running=False,
                finishedAt=datetime.now().isoformat(timespec="seconds"),
                error="核对失败，上次结果已保留。请检查 Emby/TMDB 配置。",
                progress={"phase": "failed"},
                warnings=["缺集巡检失败，请检查 Emby/TMDB 配置。"],
            )
            return

        output = {
            "ok": True,
            "summary": result.get("summary") if isinstance(result, dict) else {},
            "rows": result.get("rows") if isinstance(result, dict) else [],
            "warnings": result.get("warnings") if isinstance(result, dict) else [],
            "debug": result.get("debug") if isinstance(result, dict) else {},
        }
        try:
            MISSING_SCAN_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
            # Keep the previous complete result readable while a new scan is
            # being committed, so a browser refresh never observes a partial
            # JSON file and falls back to the empty state.
            temporary_cache = MISSING_SCAN_CACHE_FILE.with_suffix(".json.tmp")
            temporary_cache.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
            temporary_cache.replace(MISSING_SCAN_CACHE_FILE)
        except Exception as err:
            # A failed commit is not a completed scan: retain the previous
            # snapshot and expose a retryable error.
            self._log_event(
                level="error",
                module="system",
                action="missing_scan_cache_write_failed",
                message="缺集巡检结果缓存保存失败。",
                status=500,
                detail={"error": str(err)[:300]},
            )
            _update_missing_scan_state(running=False, finishedAt=datetime.now().isoformat(timespec="seconds"),
                                       error="结果保存失败，上次结果已保留。", progress={"phase": "failed"})
            return

        summary = output.get("summary") if isinstance(output, dict) else {}
        self._log_event(
            level="info",
            module="system",
            action="missing_scan_completed",
            message="缺集巡检已完成。",
            status=200,
            detail={
                "scannedSeries": summary.get("scannedSeries"),
                "matchedTmdbSeries": summary.get("matchedTmdbSeries"),
                "missingSeries": summary.get("missingSeries"),
                "missingEpisodeCount": summary.get("missingEpisodeCount"),
                "unknownMatchCount": summary.get("unknownMatchCount"),
            },
        )
        _update_missing_scan_state(
            running=False,
            finishedAt=datetime.now().isoformat(timespec="seconds"),
            error="",
            progress={"phase": "completed", "currentTitle": ""},
            summary=summary if isinstance(summary, dict) else {},
            warnings=output.get("warnings") if isinstance(output.get("warnings"), list) else [],
        )

    def _handle_missing_scan_status(self) -> None:
        self._send_json(200, {"ok": True, "status": _missing_scan_state_snapshot()})

    def _handle_missing_list_query(self, raw_query: str) -> None:
        params = urllib.parse.parse_qs(raw_query or "")
        keyword = str((params.get("q") or [""])[0]).strip().lower()
        series_filter = str((params.get("series") or [""])[0]).strip().lower()
        status_filter = str((params.get("status") or [""])[0]).strip().lower()
        season_filter_raw = str((params.get("season") or [""])[0]).strip()
        try:
            limit = int(str((params.get("limit") or ["500"])[0]).strip() or "500")
        except Exception:
            limit = 500
        limit = max(1, min(5000, limit))

        payload = self._read_missing_scan_cache()
        rows = payload.get("rows") if isinstance(payload, dict) else []
        if not isinstance(rows, list):
            rows = []
        debug = payload.get("debug") if isinstance(payload, dict) and isinstance(payload.get("debug"), dict) else {}
        # The old scanner used the registered episode total and could turn
        # future episodes into missing ones. Never render its persisted rows as
        # a current result: a user must run the strict TMDB-aired scan once.
        stale_cache = bool(rows) and str(debug.get("calculation") or "") != "shared_strict_ai_result"
        if stale_cache:
            rows = []
        filtered: list[dict[str, Any]] = []
        season_filter = 0
        if season_filter_raw:
            try:
                season_filter = int(season_filter_raw)
            except Exception:
                season_filter = 0

        for row in rows:
            if not isinstance(row, dict):
                continue
            status = str(row.get("status") or "").strip().lower()
            series_name = str(row.get("seriesName") or "").strip()
            season_rows = row.get("seasonRows") if isinstance(row.get("seasonRows"), list) else []
            season_numbers = {
                int(item.get("seasonNo") or 0)
                for item in season_rows
                if isinstance(item, dict) and str(item.get("seasonNo") or "").strip()
            }
            # Backward-compatible with caches generated by the legacy
            # per-season scanner while the new cache uses one row per series.
            legacy_season_no = int(row.get("seasonNo") or 0)
            if legacy_season_no > 0:
                season_numbers.add(legacy_season_no)
            missing_values = row.get("missingLabels") or row.get("missingEpisodes")
            missing_text = ",".join(str(item) for item in missing_values) if isinstance(missing_values, list) else ""
            future_values = row.get("futureLabels")
            future_text = ",".join(str(item) for item in future_values) if isinstance(future_values, list) else ""
            reason_text = str(row.get("reason") or "").strip()
            if status_filter and status_filter != "all" and status != status_filter:
                continue
            if series_filter and series_filter not in series_name.lower():
                continue
            if season_filter and season_filter not in season_numbers:
                continue
            if keyword:
                haystack = " ".join(
                    [
                        series_name,
                        str(row.get("tmdbId") or ""),
                        str(row.get("embySeriesId") or ""),
                        str(row.get("completeness") or ""),
                        missing_text,
                        future_text,
                        reason_text,
                    ]
                ).lower()
                if keyword not in haystack:
                    continue
            filtered.append(row)

        summary = payload.get("summary") if isinstance(payload, dict) and isinstance(payload.get("summary"), dict) else {}
        warnings = payload.get("warnings") if isinstance(payload, dict) and isinstance(payload.get("warnings"), list) else []
        if stale_cache:
            warnings = ["检测到旧版缺集巡检缓存，已隐藏以避免把未来未播集误报为缺集。请点击“立即巡检”生成严格结果。"] + warnings
        self._send_json(
            200,
            {
                "ok": True,
                "summary": summary,
                "statusCounts": missing_status_counts(rows),
                "rows": filtered[:limit],
                "total": len(filtered),
                "warnings": warnings[:200],
                "debug": debug,
                "stale": stale_cache,
            },
        )

    def _read_missing_scan_cache(self) -> dict[str, Any]:
        if not MISSING_SCAN_CACHE_FILE.exists():
            return {
                "summary": {
                    "scannedSeries": 0,
                    "matchedTmdbSeries": 0,
                    "missingSeries": 0,
                    "missingEpisodeCount": 0,
                    "unknownMatchCount": 0,
                    "scannedAt": "",
                },
                "rows": [],
                "warnings": [],
                "debug": {},
            }
        try:
            payload = json.loads(MISSING_SCAN_CACHE_FILE.read_text(encoding="utf-8"))
        except Exception:
            return {
                "summary": {
                    "scannedSeries": 0,
                    "matchedTmdbSeries": 0,
                    "missingSeries": 0,
                    "missingEpisodeCount": 0,
                    "unknownMatchCount": 0,
                    "scannedAt": "",
                },
                "rows": [],
                "warnings": ["上次缺集巡检缓存损坏，已忽略。"],
                "debug": {},
            }
        if not isinstance(payload, dict):
            return {"summary": {}, "rows": [], "warnings": [], "debug": {}}
        return payload

    def _handle_project_logs_download(self) -> None:
        PROJECT_EVENT_LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
        if PROJECT_EVENT_LOG_FILE.exists():
            content = PROJECT_EVENT_LOG_FILE.read_bytes()
        else:
            content = b""
        filename = f"project-events-{datetime.now().strftime('%Y%m%d-%H%M%S')}.jsonl"
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        if content:
            self.wfile.write(content)

    def _handle_project_logs_clear(self) -> None:
        clear_project_events(PROJECT_EVENT_LOG_FILE)
        self._log_event(
            level="warning",
            module="system",
            action="logs_cleared",
            message="管理员清空了项目日志。",
            status=200,
        )
        self._send_json(200, {"ok": True, "message": "日志已清空"})

    def _handle_project_logs_client(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        level = str(payload.get("level") or "info")
        module = str(payload.get("module") or "system")
        action = str(payload.get("action") or "")
        message = str(payload.get("message") or "")
        user_id = str(payload.get("user_id") or payload.get("userId") or "")
        status = payload.get("status") if payload.get("status") is not None else ""
        detail = payload.get("detail") if isinstance(payload, dict) else {}
        self._log_event(
            level=level,
            module=module,
            action=action,
            message=message,
            user_id=user_id,
            status=status,
            detail=detail,
        )
        self._send_json(200, {"ok": True})

    def _handle_auth_me(self) -> None:
        service = ADMIN_AUTH_SERVICE
        if service is None or not service.enabled:
            self._send_json(200, {"ok": True, "authEnabled": False, "user": {"name": "admin"}})
            return

        authorized, username = service.auth_me(
            cookie_header=str(self.headers.get("Cookie") or ""),
            client_ip=self._client_ip(),
        )
        if authorized:
            self._send_json(200, {"ok": True, "authEnabled": True, "user": {"name": username}})
            return
        self._send_json(401, {"ok": False, "error": "unauthorized", "authEnabled": True})

    def _handle_auth_login(self) -> None:
        service = ADMIN_AUTH_SERVICE
        if service is None:
            self._send_json(500, {"ok": False, "error": "auth service unavailable"})
            return

        payload = self._read_json_body()
        if payload is None:
            return
        username = str(payload.get("username") or "").strip()
        password = str(payload.get("password") or "")
        remember_raw = payload.get("rememberMe")
        if isinstance(remember_raw, bool):
            remember_me = remember_raw
        else:
            remember_me = str(remember_raw or "").strip().lower() in {"1", "true", "yes", "on"}
        result = service.login(
            username=username,
            password=password,
            client_ip=self._client_ip(),
            user_agent=str(self.headers.get("User-Agent") or ""),
            remember_me=remember_me,
        )

        if result.get("ok"):
            sid = str(result.get("sid") or "").strip()
            if not sid:
                self._send_json(500, {"ok": False, "error": "session create failed"})
                return
            cookie_value = service.build_set_cookie(
                sid=sid,
                secure=self._is_https_request(),
                remember_me=bool(result.get("rememberMe")),
            )
            safe_username = str(result.get("username") or username or "admin")
            self._log_event(
                level="info",
                module="auth",
                action="admin_login_success",
                message="管理员登录成功。",
                user_id=safe_username,
                status=200,
                detail={"rememberMe": bool(result.get("rememberMe"))},
            )
            self._send_json(
                200,
                {
                    "ok": True,
                    "authEnabled": service.enabled,
                    "user": {"name": safe_username},
                    "rememberMe": bool(result.get("rememberMe")),
                },
                extra_headers={"Set-Cookie": cookie_value},
            )
            return

        status = int(result.get("status") or 401)
        locked = bool(result.get("locked"))
        error_text = str(result.get("error") or "账号或密码错误。")
        detail = {
            "username": username,
            "retryAfter": result.get("retryAfter"),
            "remaining": result.get("remaining"),
            "locked": locked,
        }
        self._log_event(
            level="warning",
            module="auth",
            action="admin_login_locked" if locked else "admin_login_failed",
            message=error_text,
            user_id=username,
            status=status,
            detail=detail,
        )
        self._send_json(
            status,
            {
                "ok": False,
                "authEnabled": service.enabled,
                "error": error_text,
                "retryAfter": result.get("retryAfter"),
                "remaining": result.get("remaining"),
                "locked": locked,
            },
        )

    def _handle_auth_logout(self) -> None:
        service = ADMIN_AUTH_SERVICE
        if service is None:
            self._send_json(500, {"ok": False, "error": "auth service unavailable"})
            return
        authorized, username = service.auth_me(
            cookie_header=str(self.headers.get("Cookie") or ""),
            client_ip=self._client_ip(),
        )
        service.logout(cookie_header=str(self.headers.get("Cookie") or ""))
        clear_cookie = service.build_clear_cookie(secure=self._is_https_request())
        self._log_event(
            level="info",
            module="auth",
            action="admin_logout",
            message="管理员已退出登录。",
            user_id=username if authorized else "",
            status=200,
        )
        self._send_json(
            200,
            {"ok": True, "authEnabled": bool(service.enabled)},
            extra_headers={"Set-Cookie": clear_cookie},
        )

    def _handle_admin_profile(self, *, save: bool = False) -> None:
        service = ADMIN_AUTH_SERVICE
        editable = bool(service and service.enabled)
        headers = {"Cache-Control": "private, no-store"}
        if save and not editable:
            self.close_connection = True
            self._send_json(403, {"ok": False, "error": "请启用后台登录鉴权后再修改个人资料。"}, extra_headers=headers)
            return
        username = str(service.get_admin_credential_meta().get("username") or "admin") if editable else "admin"
        try:
            if save:
                if self.headers.get_content_type() != "application/json":
                    self.close_connection = True
                    self._send_json(415, {"ok": False, "error": "请发送 JSON 个人资料。"}, extra_headers=headers)
                    return
                payload = self._read_json_body(max_bytes=MAX_PROFILE_BODY)
                if payload is None:
                    return
                profile = ADMIN_PROFILE.save(payload, username=username)
            else:
                profile = ADMIN_PROFILE.read(username=username, editable=editable)
        except ValueError as error:
            self._send_json(400, {"ok": False, "error": str(error)}, extra_headers=headers)
            return
        except OSError:
            self._send_json(500, {"ok": False, "error": "无法读取或保存个人资料，请稍后重试。"}, extra_headers=headers)
            return
        self._send_json(200, {"ok": True, "profile": profile}, extra_headers=headers)

    def _handle_admin_profile_avatar(self) -> None:
        headers = {"Cache-Control": "private, no-store"}
        try:
            avatar = ADMIN_PROFILE.avatar_bytes() if ADMIN_AUTH_SERVICE and ADMIN_AUTH_SERVICE.enabled else None
        except OSError:
            self._send_json(500, {"ok": False, "error": "头像暂时无法读取。"}, extra_headers=headers)
            return
        if avatar is None:
            self._send_json(404, {"ok": False, "error": "当前没有上传的头像。"}, extra_headers=headers)
            return
        self.send_response(200)
        self.send_header("Content-Type", "image/webp")
        self.send_header("Content-Length", str(len(avatar)))
        self.send_header("Cache-Control", headers["Cache-Control"])
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(avatar)

    def _handle_auth_admin_credential_meta(self) -> None:
        service = ADMIN_AUTH_SERVICE
        if service is None:
            self._send_json(500, {"ok": False, "error": "auth service unavailable"})
            return
        meta = service.get_admin_credential_meta()
        self._send_json(
            200,
            {
                "ok": True,
                "authEnabled": bool(meta.get("authEnabled")),
                "username": str(meta.get("username") or ""),
                "managedByEnv": bool(meta.get("managedByEnv")),
                "allowUpdate": bool(meta.get("allowUpdate")),
                "source": str(meta.get("source") or "missing"),
                "envControlledFields": _env_controlled_fields_payload(),
            },
        )

    def _handle_auth_admin_credentials_update(self) -> None:
        service = ADMIN_AUTH_SERVICE
        if service is None:
            self._send_json(500, {"ok": False, "error": "auth service unavailable"})
            return
        payload = self._read_json_body()
        if payload is None:
            return
        current_password = str(payload.get("currentPassword") or "")
        next_username = str(payload.get("nextUsername") or "").strip()
        next_password = str(payload.get("nextPassword") or "")
        if not current_password:
            self._send_json(400, {"ok": False, "error": "请输入当前密码。"})
            return
        if not next_username:
            self._send_json(400, {"ok": False, "error": "请输入新用户名。"})
            return
        if not next_password:
            self._send_json(400, {"ok": False, "error": "请输入新密码。"})
            return

        result = service.update_admin_credentials(
            current_password=current_password,
            next_username=next_username,
            next_password=next_password,
        )
        ok = bool(result.get("ok"))
        status = int(result.get("status") or (200 if ok else 400))
        message = str(result.get("error") or ("管理员凭据已更新。" if ok else "管理员凭据更新失败。"))
        managed_by_env = bool(result.get("managedByEnv"))
        if ok:
            self._log_event(
                level="info",
                module="auth",
                action="admin_credentials_update_success",
                message="管理员凭据已更新，已强制所有会话退出。",
                user_id=str(result.get("username") or ""),
                status=200,
                detail={"forcedLogout": bool(result.get("forcedLogout")), "managedByEnv": managed_by_env},
            )
            clear_cookie = service.build_clear_cookie(secure=self._is_https_request())
            self._send_json(
                200,
                {
                    "ok": True,
                    "message": "管理员凭据已更新，请重新登录。",
                    "forcedLogout": bool(result.get("forcedLogout")),
                    "username": str(result.get("username") or ""),
                },
                extra_headers={"Set-Cookie": clear_cookie},
            )
            return

        self._log_event(
            level="warning" if status < 500 else "error",
            module="auth",
            action="admin_credentials_env_locked" if managed_by_env else "admin_credentials_update_failed",
            message=message,
            status=status,
            detail={"managedByEnv": managed_by_env},
        )
        self._send_json(
            status,
            {
                "ok": False,
                "error": message,
                "managedByEnv": managed_by_env,
                "allowUpdate": False if managed_by_env else None,
            },
        )

    def _handle_wecom_verify(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        params = urllib.parse.parse_qs(parsed.query)
        msg_signature = str((params.get("msg_signature") or [""])[0]).strip()
        timestamp = str((params.get("timestamp") or [""])[0]).strip()
        nonce = str((params.get("nonce") or [""])[0]).strip()
        echostr = str((params.get("echostr") or [""])[0]).strip()
        required_params = ["msg_signature", "timestamp", "nonce", "echostr"]
        has_verify_params = bool(msg_signature and timestamp and nonce and echostr)

        if not has_verify_params:
            self._send_json(
                200,
                {
                    "ok": True,
                    "message": "企业微信回调接口已启动",
                    "path": "/api/bot/wecom_webhook",
                    "need_params": required_params,
                },
            )
            return

        with STORE_LOCK:
            store = _read_store_unlocked()
            bot_config = _apply_bot_env_overrides(store.get("botConfig"))

        callback_token = str(bot_config.get("wechatCallbackToken") or "").strip()
        callback_aes = str(bot_config.get("wechatCallbackAes") or "").strip()
        corp_id = str(bot_config.get("wechatCorpId") or "").strip()
        if not callback_token or not callback_aes:
            self._log_wecom_failure(
                "verify_config_missing",
                "企业微信回调安全配置缺失",
                config=bot_config,
            )
            self._send_json(
                400,
                {
                    "ok": False,
                    "error": "企业微信回调安全配置不完整，请先填写回调 Token 和 EncodingAESKey",
                },
            )
            return

        if not self._wecom_check_signature(
            signature=msg_signature,
            token=callback_token,
            timestamp=timestamp,
            nonce=nonce,
            encrypted=echostr,
        ):
            self._log_wecom_failure(
                "verify_signature_failed",
                "企业微信 URL 验证签名不通过",
                config=bot_config,
            )
            self._send_json(
                403,
                {
                    "ok": False,
                    "error": "企业微信回调验证失败：msg_signature 校验不通过",
                },
            )
            return

        try:
            plain_echostr, receive_id = self._wecom_decrypt_payload(echostr, callback_aes)
        except Exception as err:
            self._log_wecom_failure(
                "verify_decrypt_failed",
                f"企业微信 echostr 解密失败：{err}",
                config=bot_config,
            )
            self._send_json(
                400,
                {
                    "ok": False,
                    "error": f"企业微信回调验证失败：echostr 解密失败（{err}）",
                },
            )
            return

        if corp_id and receive_id and receive_id != corp_id:
            self._log_wecom_failure(
                "verify_receive_id_mismatch",
                "企业微信 receiveid 与 corpId 不一致",
                config=bot_config,
            )
            self._send_json(
                400,
                {
                    "ok": False,
                    "error": "企业微信回调验证失败：receiveid 与 corpId 不匹配",
                },
            )
            return

        self._send_text(200, plain_echostr)

    def _handle_wecom_event(self) -> None:
        content_length = self.headers.get("Content-Length")
        if content_length:
            try:
                length = int(content_length)
            except ValueError:
                length = 0
            if length > 0:
                _ = self.rfile.read(length)

        # 企业微信回调约定返回 success
        self._send_text(200, "success")

    def _wecom_check_signature(
        self,
        *,
        signature: str,
        token: str,
        timestamp: str,
        nonce: str,
        encrypted: str,
    ) -> bool:
        candidates = [str(token or ""), str(timestamp or ""), str(nonce or ""), str(encrypted or "")]
        digest = hashlib.sha1("".join(sorted(candidates)).encode("utf-8")).hexdigest()
        return digest == str(signature or "").strip()

    def _wecom_decrypt_payload(self, encrypted: str, aes_key: str) -> tuple[str, str]:
        if _AES is None:
            raise RuntimeError("服务端缺少 Crypto 库，请安装 pycryptodome")

        key_text = str(aes_key or "").strip()
        if not key_text:
            raise ValueError("EncodingAESKey 为空")
        try:
            key = base64.b64decode(f"{key_text}=", validate=False)
        except Exception as err:
            raise ValueError(f"EncodingAESKey 非法：{err}") from None
        if len(key) != 32:
            raise ValueError("EncodingAESKey 长度不正确，应为 43 位")

        try:
            encrypted_bytes = base64.b64decode(str(encrypted or ""), validate=False)
        except Exception as err:
            raise ValueError(f"echostr Base64 解析失败：{err}") from None
        if not encrypted_bytes:
            raise ValueError("echostr 为空")

        cipher = _AES.new(key, _AES.MODE_CBC, key[:16])
        plain = cipher.decrypt(encrypted_bytes)
        if not plain:
            raise ValueError("echostr 解密后为空")

        pad = plain[-1]
        if pad < 1 or pad > 32:
            raise ValueError("echostr 填充位无效")
        plain = plain[:-pad]
        if len(plain) < 20:
            raise ValueError("echostr 解密结果长度异常")

        msg_len = struct.unpack(">I", plain[16:20])[0]
        body = plain[20 : 20 + msg_len]
        receive_id_raw = plain[20 + msg_len :]
        if len(body) != msg_len:
            raise ValueError("echostr 消息体长度异常")

        text = body.decode("utf-8", errors="replace")
        receive_id = receive_id_raw.decode("utf-8", errors="replace")
        return text, receive_id

    def _mask_secret(self, value: str, *, left: int = 3, right: int = 2) -> str:
        raw = str(value or "").strip()
        if not raw:
            return ""
        if len(raw) <= left + right:
            return "*" * len(raw)
        return f"{raw[:left]}***{raw[-right:]}"

    def _log_wecom_failure(self, code: str, message: str, *, config: dict[str, Any] | None = None) -> None:
        conf = config if isinstance(config, dict) else {}
        safe = {
            "wechatCorpId": self._mask_secret(str(conf.get("wechatCorpId") or "")),
            "wechatCallbackToken": self._mask_secret(str(conf.get("wechatCallbackToken") or "")),
            "wechatCallbackAes": self._mask_secret(str(conf.get("wechatCallbackAes") or ""), left=4, right=4),
            "wechatAgentId": self._mask_secret(str(conf.get("wechatAgentId") or "")),
        }
        self._log_event(
            level="warning",
            module="webhook",
            action=f"wecom_{code}",
            message=message,
            detail=safe,
        )
        print(f"[wecom_webhook] {code}: {message}; config={safe}")

    @staticmethod
    def _infra_query_value(query: str, key: str, default: str = "") -> str:
        values = urllib.parse.parse_qs(query, keep_blank_values=True).get(key) or []
        return str(values[0] if values else default).strip()

    def _infra_response(self, callback) -> None:
        try:
            result = callback()
            payload: dict[str, Any] = {"ok": True}
            if isinstance(result, dict):
                payload.update(result)
            elif result is not None:
                payload["result"] = result
            self._send_json(200, payload)
        except InfraError as err:
            self._send_json(err.status, {"ok": False, "error": str(err), "code": err.code})
        except Exception as err:
            self._send_json(500, {"ok": False, "error": f"基础设施服务异常：{err}", "code": "infra_internal_error"})

    def _handle_infra_config_get(self) -> None:
        self._infra_response(lambda: {"config": _infra_service().public_config()})

    def _handle_infra_host_status_get(self, query: str) -> None:
        host_id = self._infra_query_value(query, "hostId")
        self._infra_response(lambda: {"status": _infra_service().host_status(host_id)})

    def _handle_infra_docker_inventory_get(self, query: str) -> None:
        host_id = self._infra_query_value(query, "hostId")
        self._infra_response(lambda: {"inventory": _infra_service().docker_inventory(host_id)})

    def _handle_infra_docker_stats_get(self, query: str) -> None:
        host_id = self._infra_query_value(query, "hostId")
        self._infra_response(lambda: {"stats": _infra_service().docker_stats(host_id)})

    def _handle_infra_container_logs_get(self, query: str) -> None:
        host_id = self._infra_query_value(query, "hostId")
        container = self._infra_query_value(query, "container")
        try:
            tail = int(self._infra_query_value(query, "tail", "300"))
        except ValueError:
            tail = 300
        self._infra_response(lambda: {"result": _infra_service().container_logs(host_id, container, tail=tail)})

    def _handle_infra_operations_get(self, query: str) -> None:
        try:
            limit = int(self._infra_query_value(query, "limit", "80"))
        except ValueError:
            limit = 80
        self._infra_response(lambda: {"operations": _infra_service().operations.list(limit=limit)})

    def _handle_infra_host_save(self) -> None:
        body = self._read_json_body()
        if body is None:
            return

        def action() -> dict[str, Any]:
            host = _infra_service().save_host(body)
            self._log_event(module="docker", action="infra_host_save", message="已保存远程 Docker 主机连接配置。", status=200, detail={"hostId": host.get("id"), "name": host.get("name")})
            return {"host": host, "config": _infra_service().public_config()}

        self._infra_response(action)

    def _handle_infra_host_test(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        host_id = str(body.get("hostId") or "").strip()
        self._infra_response(lambda: {"result": _infra_service().test_host(host_id)})

    def _handle_infra_host_delete(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        host_id = str(body.get("hostId") or "").strip()

        def action() -> dict[str, Any]:
            _infra_service().delete_host(host_id)
            self._log_event(module="docker", action="infra_host_delete", message="已删除远程 Docker 主机连接配置。", status=200, detail={"hostId": host_id})
            return {"config": _infra_service().public_config()}

        self._infra_response(action)

    def _handle_infra_project_save(self) -> None:
        body = self._read_json_body()
        if body is None:
            return

        def action() -> dict[str, Any]:
            project = _infra_service().save_project(body)
            self._log_event(module="docker", action="infra_project_save", message="已保存 Compose 项目。", status=200, detail={"projectId": project.get("id"), "hostId": project.get("hostId")})
            return {"project": project, "config": _infra_service().public_config()}

        self._infra_response(action)

    def _handle_infra_project_delete(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        project_id = str(body.get("projectId") or "").strip()

        def action() -> dict[str, Any]:
            _infra_service().delete_project(project_id)
            self._log_event(module="docker", action="infra_project_delete", message="已删除 Compose 项目配置。", status=200, detail={"projectId": project_id})
            return {"config": _infra_service().public_config()}

        self._infra_response(action)

    @staticmethod
    def _infra_expected_container_id(body: dict) -> str:
        if "expectedContainerId" not in body:
            return ""
        expected = body["expectedContainerId"]
        if not isinstance(expected, str) or not re.fullmatch(r"[a-f0-9]{64}", expected):
            raise InfraError("容器 ID 格式不正确。", code="invalid_container_id")
        return expected

    def _handle_infra_container_action(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        def action() -> dict[str, Any]:
            expected = self._infra_expected_container_id(body)
            return {"operation": _infra_service().submit_container_action(
                str(body.get("hostId") or "").strip(),
                str(body.get("container") or "").strip(),
                str(body.get("action") or "").strip(),
                **({"expected_container_id": expected} if expected else {}),
            )}

        self._infra_response(action)

    def _handle_emby_ping(self) -> None:
        """媒体库配置页「重新检测」：计时访问 /System/Info，返回延迟与服务器信息。"""
        base_url = str(self.headers.get("X-Emby-Base-Url") or "").strip().rstrip("/")
        api_key = str(self.headers.get("X-Emby-Api-Key") or "").strip()
        if not base_url or not api_key:
            self._send_json(400, {"ok": False, "error": "请先填写服务器地址和 API Key。"})
            return
        started = time.perf_counter()
        try:
            info = self._emby_request(base_url=base_url, api_key=api_key, path="/System/Info")
        except Exception:
            self._send_json(502, {"ok": False, "error": "无法连接媒体服务器，请检查地址与网络。"})
            return
        latency_ms = max(1, round((time.perf_counter() - started) * 1000))
        info = info if isinstance(info, dict) else {}
        self._send_json(200, {
            "ok": True,
            "latencyMs": latency_ms,
            "serverName": str(info.get("ServerName") or ""),
            "version": str(info.get("Version") or ""),
        })

    def _handle_dashboard_library_trend(self, query: str) -> None:
        try:
            base_url = str(self.headers.get("X-Emby-Base-Url") or "").strip().rstrip("/")
            api_key = str(self.headers.get("X-Emby-Api-Key") or "").strip()
            if not base_url or not api_key:
                self._send_json(400, {"ok": False, "error": "请先配置 Emby 连接。"})
                return
            offset = int(self._infra_query_value(query, "offset", "0"))
            day = str(self._infra_query_value(query, "date", "") or "")
            start_index = int(self._infra_query_value(query, "start", "0"))
            if day:
                try:
                    date.fromisoformat(day)
                except ValueError:
                    self._send_json(400, {"ok": False, "error": "请选择有效的入库日期。"})
                    return
            result = LIBRARY_TREND_SERVICE.get(base_url, api_key, offset,
                lambda path: self._emby_request(base_url=base_url, api_key=api_key, path=path),
                force=self._infra_query_value(query, "force", "") in {"1", "true", "yes"},
                day=day, start_index=start_index)
            self._send_json(200, {"ok": True, "day" if day else "trend": result})
        except ValueError:
            self._send_json(400, {"ok": False, "error": "日期或分页参数不正确，请选择最近 30 天的日期。"})
        except Exception:
            self._send_json(502, {"ok": False, "error": "入库趋势读取失败，请检查 Emby 连接后重试。"})

    def _handle_infra_docker_check_updates_get(self, query: str) -> None:
        host_id = self._infra_query_value(query, "hostId")
        force = self._infra_query_value(query, "force") in {"1", "true", "yes"}
        background = self._infra_query_value(query, "background") in {"1", "true", "yes"}
        self._infra_response(lambda: {"updates": (
            _infra_service().image_updates_snapshot(host_id, force=force) if background
            else _infra_service().check_image_updates(host_id, force=force)
        )})

    def _handle_infra_container_update(self) -> None:
        body = self._read_json_body()
        if body is None:
            return

        def action() -> dict[str, Any]:
            host_id = str(body.get("hostId") or "").strip()
            container = str(body.get("container") or "").strip()
            expected = self._infra_expected_container_id(body)
            operation = _infra_service().submit_container_update(
                host_id, container, str(body.get("image") or "").strip(),
                **({"expected_container_id": expected, "require_idle_container": True} if expected else {}),
            )
            self._log_event(module="docker", action="infra_container_update", message=f"已提交容器更新任务：{container}", status=200, detail={"hostId": host_id, "container": container})
            return {"operation": operation}

        self._infra_response(action)

    def _handle_infra_container_restart_policy(self) -> None:
        body = self._read_json_body()
        if body is None:
            return

        def action() -> dict[str, Any]:
            host_id = str(body.get("hostId") or "").strip()
            container = str(body.get("container") or "").strip()
            result = _infra_service().set_restart_policy(host_id, container, str(body.get("policy") or "").strip())
            self._log_event(module="docker", action="infra_restart_policy", message=f"已调整容器重启策略：{container} → {result['restartPolicy']}", status=200, detail={"hostId": host_id, "container": container})
            return {"result": result}

        self._infra_response(action)

    def _handle_infra_container_auto_update(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        self._infra_response(lambda: {"result": _infra_service().set_auto_update(
            str(body.get("hostId") or "").strip(),
            str(body.get("container") or "").strip(),
            bool(body.get("enabled")),
        )})

    def _handle_infra_image_pull(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        self._infra_response(lambda: {"operation": _infra_service().submit_image_pull(str(body.get("hostId") or "").strip(), str(body.get("image") or "").strip())})

    def _handle_infra_compose_action(self) -> None:
        body = self._read_json_body()
        if body is None:
            return
        self._infra_response(lambda: {"operation": _infra_service().submit_compose_action(str(body.get("projectId") or "").strip(), str(body.get("action") or "").strip())})

    def _handle_bot_config_get(self) -> None:
        handle_bot_config_get(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            store_path=_store_path,
            apply_bot_env_overrides=_apply_bot_env_overrides,
            apply_notification_env_overrides=_apply_notification_env_overrides,
            env_controlled_fields_payload=_env_controlled_fields_payload,
        )

    def _handle_bot_config_save(self) -> None:
        handle_bot_config_save(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            validate_bot_config=_validate_bot_config,
            normalize_bot_config=_normalize_bot_config,
            env_managed_bot_fields=_env_managed_bot_fields,
            sync_bot_config_into_notification=_sync_bot_config_into_notification,
            apply_bot_env_overrides=_apply_bot_env_overrides,
            apply_notification_env_overrides=_apply_notification_env_overrides,
            env_controlled_fields_payload=_env_controlled_fields_payload,
            redact_sensitive=redact_sensitive,
            telegram_wakeup=TELEGRAM_COMMAND_SERVICE.wakeup if TELEGRAM_COMMAND_SERVICE is not None else None,
        )

    def _handle_notifications_config_get(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            path = _store_path()
            needs_persist = True
            if path.exists():
                try:
                    raw = json.loads(path.read_text(encoding="utf-8"))
                    needs_persist = not isinstance(raw, dict) or not isinstance(raw.get("notificationConfig"), dict)
                except Exception:
                    needs_persist = True
            if needs_persist:
                _write_store_unlocked(store)
            notification_config = _apply_notification_env_overrides(
                store.get("notificationConfig"),
                legacy_bot_config=store.get("botConfig"),
            )
        self._send_json(
            200,
            {
                "ok": True,
                "notificationConfig": notification_config,
                "botConfig": sync_notification_config_to_bot_config(notification_config, store.get("botConfig")),
                "envControlledFields": _env_controlled_fields_payload(),
                "managedByEnv": _env_controlled_fields_payload(),
            },
        )

    def _handle_notifications_capabilities_get(self) -> None:
        self._send_json(
            200,
            {
                "ok": True,
                "capabilities": notification_capabilities(),
                "defaults": _default_notification_config(),
            },
        )

    def _handle_notifications_playback_users_get(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
        server_url = str(emby_config.get("serverUrl") or "").strip()
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not server_url or not api_key:
            self._send_json(200, {"ok": True, "users": [], "detail": "尚未配置 Emby，暂时无法读取播放用户列表。"})
            return
        try:
            payload = self._emby_request(base_url=server_url, api_key=api_key, path="/Users/Query?Limit=200", method="GET")
            users = _normalize_playback_user_rows(payload)
            if not users:
                payload = self._emby_request(base_url=server_url, api_key=api_key, path="/Users", method="GET")
                users = _normalize_playback_user_rows(payload)
        except urllib.error.HTTPError as err:
            message = f"读取 Emby 用户列表失败（HTTP {err.code}）"
            self._send_json(502, {"error": message})
            return
        except Exception as err:
            self._send_json(502, {"error": f"读取 Emby 用户列表失败：{err}"})
            return
        self._send_json(200, {"ok": True, "users": users, "detail": f"已读取 {len(users)} 个 Emby 用户。"})

    def _handle_notifications_config_save(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw_notification_config = payload.get("notificationConfig")
        if raw_notification_config is None:
            raw_notification_config = payload
        with STORE_LOCK:
            store = _read_store_unlocked()
            current_bot = _normalize_bot_config(store.get("botConfig"))
        notification_config, error = _validate_notification_config(
            raw_notification_config,
            legacy_bot_config=current_bot,
        )
        if error:
            self._send_json(400, {"error": error})
            return
        if notification_config is None:
            self._send_json(400, {"error": "通知配置无效"})
            return
        with STORE_LOCK:
            store = _read_store_unlocked()
            current_notification = _normalize_notification_config(
                store.get("notificationConfig"),
                legacy_bot_config=store.get("botConfig"),
            )
            for field in _notification_env_controlled_fields():
                if field == "channels.telegram.botToken":
                    notification_config["channels"]["telegram"]["botToken"] = current_notification["channels"]["telegram"].get("botToken", "")
                if field == "channels.telegram.chatId":
                    notification_config["channels"]["telegram"]["chatId"] = current_notification["channels"]["telegram"].get("chatId", "")
            store["notificationConfig"] = _normalize_notification_config(
                notification_config,
                legacy_bot_config=store.get("botConfig"),
            )
            store["botConfig"] = sync_notification_config_to_bot_config(
                store["notificationConfig"],
                store.get("botConfig"),
            )
            _write_store_unlocked(store)
            saved_notification_config = _apply_notification_env_overrides(
                store.get("notificationConfig"),
                legacy_bot_config=store.get("botConfig"),
            )
            saved_bot_config = _apply_bot_env_overrides(store.get("botConfig"))
        if TELEGRAM_COMMAND_SERVICE is not None:
            TELEGRAM_COMMAND_SERVICE.wakeup()
        self._log_event(
            level="info",
            module="system",
            action="notification_config_saved",
            message="通知配置已保存。",
            status=200,
            detail={"changedFields": sorted(redact_sensitive(raw_notification_config).keys()) if isinstance(raw_notification_config, dict) else []},
        )
        self._send_json(
            200,
            {
                "ok": True,
                "notificationConfig": saved_notification_config,
                "botConfig": saved_bot_config,
                "envControlledFields": _env_controlled_fields_payload(),
                "managedByEnv": _env_controlled_fields_payload(),
            },
        )

    def _handle_notifications_preview(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        channel = str(payload.get("channel") or "").strip().lower()
        event_key = str(payload.get("eventKey") or "").strip()
        template = str(payload.get("template") or "")
        sample_key = str(payload.get("sampleKey") or "default").strip() or "default"
        payload_overrides = payload.get("payloadOverrides")
        if not isinstance(payload_overrides, dict):
            payload_overrides = None
        try:
            result = build_notification_preview(
                channel=channel,
                event_key=event_key,
                template=template,
                sample_key=sample_key,
                payload_overrides=payload_overrides,
            )
        except ValueError as err:
            self._send_json(400, {"error": str(err)})
            return
        self._send_json(200, {"ok": True, **result})

    def _handle_notifications_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        channel = str(payload.get("channel") or "").strip().lower()
        with STORE_LOCK:
            store = _read_store_unlocked()
            notification_config = _apply_notification_env_overrides(
                store.get("notificationConfig"),
                legacy_bot_config=store.get("botConfig"),
            )
        dispatcher = NotificationDispatchService(telegram_sender=TELEGRAM_SENDER)
        try:
            result = dispatcher.send_test(config=notification_config, channel=channel)
        except ValueError as err:
            self._send_json(400, {"error": str(err)})
            return
        except RuntimeError as err:
            self._send_json(502, {"error": str(err)})
            return
        except Exception as err:
            self._send_json(502, {"error": f"通知测试发送失败：{err}"})
            return
        self._send_json(200, {"ok": True, **result})

    def _handle_ai_config_get(self) -> None:
        handle_ai_config_get(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            store_path=_store_path,
            apply_ai_env_overrides=_apply_ai_env_overrides,
            env_controlled_fields_payload=_env_controlled_fields_payload,
        )

    def _handle_ai_config_save(self) -> None:
        handle_ai_config_save(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            apply_ai_env_overrides=_apply_ai_env_overrides,
            env_managed_ai_fields=_env_managed_ai_fields,
            validate_ai_config=_validate_ai_config,
            normalize_ai_config=_normalize_ai_config,
            env_controlled_fields_payload=_env_controlled_fields_payload,
            redact_sensitive=redact_sensitive,
            telegram_wakeup=TELEGRAM_COMMAND_SERVICE.wakeup if TELEGRAM_COMMAND_SERVICE is not None else None,
        )

    def _handle_ai_directory(self, save: bool) -> None:
        handle_directory_config(self, save=save, lock=STORE_LOCK,
            read_store=_read_store_unlocked, write_store=_write_store_unlocked,
            normalize=_normalize_library_directory_config)

    def _handle_ai_agent_task(self, operation):
        import hashlib
        from backend_modules.ai_diagnostics import request_diagnostics
        # Do not store or return cookies; bind jobs to the current browser session.
        owner = hashlib.sha256((str(self.headers.get("Cookie") or "") + "|" + self._client_ip()).encode()).hexdigest()
        if operation == "get":
            payload = {k:v[0] for k,v in urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query).items()}
        else:
            payload = self._read_json_body()
        if not isinstance(payload, dict):
            self._send_json(400, {"ok": False, "error": "请求格式无效"})
            return
        try:
            if operation != "start":
                if operation == "get" and not payload.get("id"):
                    self._send_json(200, {"ok": True, "tasks": AGENT_JOBS.list(owner)})
                    return
                task = AGENT_JOBS.approve(owner, str(payload.get("id") or "")) if operation == "confirm" else AGENT_JOBS.get(owner, str(payload.get("id") or ""), cancel=operation == "cancel")
                self._send_json(200, {"ok": True, "task": task})
                return
            question = payload.get("question")
            if not isinstance(question, str) or not 1 <= len(question.strip()) <= 2000:
                raise ValueError("任务须为 1–2000 字文本")
            with STORE_LOCK:
                config = _apply_ai_env_overrides(_read_store_unlocked().get("aiConfig", {}))
            # Like the connection lab, a trial does not enable the Telegram assistant.
            config["enabled"] = True
            config, error = _validate_ai_config(config)
            if error: raise ValueError(error)
            service = TELEGRAM_COMMAND_SERVICE
            if service is None: raise ValueError("工具服务尚未就绪")
            from backend_modules.ai_agent_operations import AgentOperations
            from backend_modules.ai_runtime_service import AIRuntimeService
            conversation_id = payload.get("conversationId", "")
            if not isinstance(conversation_id, str) or len(conversation_id) > 64 or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for c in conversation_id):
                raise ValueError("会话标识无效")
            key = "web-agent:" + owner + (":" + conversation_id if conversation_id else "")
            runtime = AIRuntimeService(service, conversation_key=key)
            def finished(outcome):
                self._log_event(level="warning" if outcome.status == "failed" else "info", module="ai", action="web_ai_agent_finished", message="网页 Agent 执行结束。", detail={**request_diagnostics(config), "status": outcome.status, "steps": outcome.steps, "modelRequests": outcome.model_requests})
                if outcome.status != "waiting_confirmation":
                    service._ai_conversations.remember(key, question=question.strip(), answer=outcome.text)
            def run(cancelled, on_step, task_id):
                context = runtime.context_service().build_conversation_context() + "\n" + runtime.context_service().build_active_media_context()
                provider = AIToolProvider(service, conversation_key=key, rich=False)
                self._log_event(level="info", module="ai", action="web_ai_agent_started", message="网页 Agent 开始执行。", detail=request_diagnostics(config))
                return AITaskAgent(registry=provider.build_registry(), config=config, proposal=AgentOperations(service).prepare).run(question.strip(), context=context, cancelled=cancelled, on_step=on_step)
            task_id = AGENT_JOBS.start(owner, run, question=question.strip(), finished=finished, conversation_id=conversation_id)
            self._send_json(202, {"ok": True, "task": {"id": task_id, "status": "running", "steps": [], "text": ""}})
        except KeyError:
            self._send_json(404, {"ok": False, "error": "任务不存在或不属于当前会话"})
        except ValueError as error:
            self._send_json(400, {"ok": False, "error": str(error)})

    def _handle_ai_config_test(self, models_only: bool = False) -> None:
        from backend_modules.ai_diagnostics import request_diagnostics
        from backend_modules.ai_tool_protocol import test_tool_connection
        payload = self._read_json_body()
        if payload is None:
            return
        raw_ai_config = payload.get("aiConfig") if isinstance(payload, dict) else payload
        if not isinstance(raw_ai_config, dict):
            self._send_json(400, {"ok": False, "error": "AI 配置必须是对象"})
            return
        with STORE_LOCK:
            current = _apply_ai_env_overrides(_read_store_unlocked().get("aiConfig"))
        raw_ai_config = merge_ai_draft(current, raw_ai_config)
        # A connection check must not require enabling the Telegram assistant.
        raw_ai_config["enabled"] = True
        if models_only:
            raw_ai_config["model"] = raw_ai_config.get("model") or "model-list"
        ai_config, error = _validate_ai_config(raw_ai_config)
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        if ai_config is None:
            self._send_json(400, {"ok": False, "error": "AI 配置无效"})
            return
        try:
            if models_only:
                self._send_json(200, {"ok": True, "models": list_ai_models(ai_config)})
                return
            started = time.monotonic()
            test_mode = payload.get("testMode") if payload.get("testMode") in {"stream", "tools"} else "text"
            if test_mode != "tools":
                ai_config["streamEnabled"] = test_mode == "stream"
            self._log_event(level="info", module="ai", action="ai_config_test_started", message="AI 连接测试开始。", detail={**request_diagnostics(ai_config), "testMode": test_mode})
            completion = stream_chat_completion if test_mode == "stream" else chat_completion
            answer = test_tool_connection(ai_config) if test_mode == "tools" else completion(
                config=ai_config,
                messages=[
                    {"role": "system", "content": "你是连接测试助手。只回复“连接成功”。"},
                    {"role": "user", "content": "测试连接"},
                ],
                timeout_seconds=20,
            )
            if test_mode == "stream":
                answer = "".join(answer)
            elapsed_ms = int((time.monotonic() - started) * 1000)
        except Exception as err:
            err = RuntimeError(redact_ai_error(err, ai_config))
            self._log_event(
                level="warning",
                module="system",
                action="ai_config_test_failed",
                message="AI 助手连接测试失败。",
                detail={**request_diagnostics(ai_config), "error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return

        self._log_event(
            level="info",
            module="system",
            action="ai_config_test_success",
            message="AI 助手连接测试成功。",
            status=200,
            detail={"model": str(ai_config.get("model") or ""), "elapsedMs": elapsed_ms},
        )
        self._send_json(
            200,
            {"ok": True, "message": "AI 连接测试成功", "sample": self._shorten(answer, limit=80), "elapsedMs": elapsed_ms, "testMode": test_mode, "protocol": ai_config.get("protocol", "chat")},
        )

    def _handle_moviepilot_config_get(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            effective_config = _apply_moviepilot_env_overrides(store.get("moviePilotConfig"))
        self._send_json(
            200,
            {
                "ok": True,
                "moviePilotConfig": public_moviepilot_config(effective_config),
                "envControlledFields": _env_controlled_fields_payload(),
            },
        )

    def _handle_network_config_get(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            config = _apply_network_env_overrides(store.get("networkConfig"))
        self._send_json(200, {
            "ok": True,
            "config": config,
            "envManaged": _env_managed_network_fields(),
        })

    def _connectivity_targets(self):
        with STORE_LOCK:
            store = _read_store_unlocked()
            media = _apply_emby_env_overrides(store.get("embyConfig"))
            notifications = _apply_notification_env_overrides(store.get("notificationConfig"), legacy_bot_config=store.get("botConfig"))
            moviepilot = _apply_moviepilot_env_overrides(store.get("moviePilotConfig"))
        # Public services use the global proxy, then the same environment fallback.
        proxy = _network_proxy_url() or urllib.request.getproxies().get("https", "")
        return connectivity_targets(media, notifications, moviepilot, proxy)

    def _handle_network_config_save(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw_config = payload.get("networkConfig") if isinstance(payload, dict) else payload
        if _env_managed_network_fields():
            self._send_json(400, {"ok": False, "error": "该配置由环境变量控制，请在 .env 或 docker-compose.yml 中修改。"})
            return
        proxy_raw = str((raw_config or {}).get("proxyUrl") or "").strip()
        if proxy_raw and not re.match(r"^https?://", proxy_raw, flags=re.IGNORECASE):
            self._send_json(400, {"ok": False, "error": "仅支持 http:// 或 https:// 代理地址（urllib 原生不支持 socks5）。"})
            return
        config = _normalize_network_config({"proxyUrl": proxy_raw})
        with STORE_LOCK:
            store = _read_store_unlocked()
            store["networkConfig"] = config
            _write_store_unlocked(store)
        self._log_event(
            level="info",
            module="system",
            action="network_config_saved",
            message="全局网络代理配置已保存。" if config["proxyUrl"] else "全局网络代理已关闭。",
            detail={"proxyEnabled": bool(config["proxyUrl"])},
        )
        self._send_json(200, {"ok": True, "config": config, "envManaged": []})

    def _handle_network_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        submitted = str((payload or {}).get("proxyUrl") or "").strip()
        if submitted and not re.match(r"^https?://", submitted, flags=re.IGNORECASE):
            self._send_json(400, {"ok": False, "status": "invalid_proxy", "error": "仅支持 http:// 或 https:// 代理地址。"})
            return
        proxy = submitted or _network_proxy_url()

        with STORE_LOCK:
            store = _read_store_unlocked()
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
        token = str(emby_config.get("tmdbToken") or "").strip()

        # 有 TMDB Token 时测 API，否则测 TMDB 官网连通性；目标都是墙外站点。
        if token:
            request = urllib.request.Request(
                "https://api.themoviedb.org/3/configuration",
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json", "User-Agent": "Vistamirror/1.0"},
            )
            target = "TMDB API"
        else:
            request = urllib.request.Request(
                "https://www.themoviedb.org/robots.txt",
                headers={"User-Agent": "Vistamirror/1.0"},
            )
            target = "TMDB 官网"

        handlers: list[Any] = []
        if proxy:
            handlers.append(urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
        opener = urllib.request.build_opener(*handlers) if handlers else urllib.request.build_opener(urllib.request.ProxyHandler({}))
        started = time.time()
        try:
            with opener.open(request, timeout=12) as response:
                response.read(64 * 1024)
        except urllib.error.HTTPError as err:
            # 能到达目标站（即便 401/404）也算代理链路通
            if err.code in {401, 403, 404}:
                elapsed_ms = int((time.time() - started) * 1000)
                self._send_json(200, {"ok": True, "status": "connected", "message": f"代理链路正常，{target}可达。", "elapsedMs": elapsed_ms, "proxyUsed": bool(proxy)})
                return
            self._send_json(502, {"ok": False, "status": "upstream_error", "error": f"{target} 返回 HTTP {err.code}。"})
            return
        except Exception as err:
            self._send_json(502, {"ok": False, "status": "network_error", "error": f"无法连接 {target}：{type(err).__name__}。请检查代理地址或代理服务状态。"})
            return
        elapsed_ms = int((time.time() - started) * 1000)
        self._send_json(200, {"ok": True, "status": "connected", "message": f"代理链路正常，{target}可达。", "elapsedMs": elapsed_ms, "proxyUsed": bool(proxy)})

    def _handle_moviepilot_config_save(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw_config = payload.get("moviePilotConfig") if isinstance(payload, dict) else payload
        with STORE_LOCK:
            store = _read_store_unlocked()
            current_config = _normalize_moviepilot_config(store.get("moviePilotConfig"))
            saved_config = merge_moviepilot_config_for_save(current_config, raw_config)
            for field in _env_managed_moviepilot_fields():
                saved_config[field] = current_config.get(field)
            effective_config = _apply_moviepilot_env_overrides(saved_config)
            validated_config, error = _validate_moviepilot_config(effective_config)
            if error:
                self._send_json(400, {"ok": False, "error": error})
                return
            store["moviePilotConfig"] = _normalize_moviepilot_config(saved_config)
            _write_store_unlocked(store)

        self._log_event(
            level="info",
            module="system",
            action="moviepilot_config_saved",
            message="MoviePilot 配置已保存。",
            status=200,
            detail={
                "enabled": bool(validated_config.get("enabled")),
                "baseUrl": str(validated_config.get("baseUrl") or ""),
                "envControlledFields": _env_managed_moviepilot_fields(),
            },
        )
        self._send_json(
            200,
            {
                "ok": True,
                "moviePilotConfig": public_moviepilot_config(validated_config),
                "envControlledFields": _env_controlled_fields_payload(),
            },
        )

    def _handle_moviepilot_config_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw_config = payload.get("moviePilotConfig") if isinstance(payload, dict) else payload
        with STORE_LOCK:
            saved_config = _read_store_unlocked().get("moviePilotConfig")
        candidate = merge_moviepilot_config_for_save(saved_config, raw_config)
        effective_config = _apply_moviepilot_env_overrides(candidate)
        effective_config["enabled"] = True
        config, error = _validate_moviepilot_config(effective_config)
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        if not config.get("enabled"):
            self._send_json(400, {"ok": False, "error": "请先启用 MoviePilot 后再测试连接。"})
            return
        try:
            started = time.time()
            result = MoviePilotServiceAdapter(config).capabilities()
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._log_event(
                level="warning",
                module="system",
                action="moviepilot_config_test_failed",
                message="MoviePilot 连接测试失败。",
                status=502,
                detail={"baseUrl": str(config.get("baseUrl") or ""), "error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return

        self._log_event(
            level="info",
            module="system",
            action="moviepilot_config_test_success",
            message="MoviePilot 连接测试成功。",
            status=200,
            detail={
                "baseUrl": str(config.get("baseUrl") or ""),
                "toolCount": int(result.get("toolCount") or 0),
                "readToolCount": int(result.get("readToolCount") or 0),
                "elapsedMs": elapsed_ms,
            },
        )
        self._send_json(
            200,
            {
                "ok": True,
                "message": "MoviePilot 连接成功，已读取 MCP 工具列表。",
                "toolCount": int(result.get("toolCount") or 0),
                "readToolCount": int(result.get("readToolCount") or 0),
                "elapsedMs": elapsed_ms,
            },
        )

    def _moviepilot_effective_config(self) -> tuple[dict[str, Any], str]:
        with STORE_LOCK:
            config = _apply_moviepilot_env_overrides(_read_store_unlocked().get("moviePilotConfig"))
        if not config.get("enabled"):
            return config, "MoviePilot 尚未启用，请先在 AI 配置中完成连接设置。"
        _, error = _validate_moviepilot_config(config)
        return config, error

    def _handle_moviepilot_capabilities(self) -> None:
        config, error = self._moviepilot_effective_config()
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        try:
            capabilities = MoviePilotServiceAdapter(config).capabilities()
        except MoviePilotServiceError as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        tools = capabilities.get("tools") if isinstance(capabilities.get("tools"), list) else []
        self._send_json(200, {"ok": True, "tools": tools, "toolCount": len(tools), "readToolCount": sum(1 for tool in tools if isinstance(tool, dict) and tool.get("readOnly"))})

    def _handle_moviepilot_subscribe(self) -> None:
        """Create a media subscription and optionally trigger its first search."""
        payload = self._read_json_body()
        if payload is None:
            return
        title = str(payload.get("title") or "").strip()
        year = str(payload.get("year") or "").strip()
        media_type = str(payload.get("mediaType") or payload.get("media_type") or "").strip().lower()
        media_type = "tv" if media_type == "anime" else media_type
        immediate = bool(payload.get("immediate"))
        if not title or not year or media_type not in {"movie", "tv"}:
            self._send_json(400, {"ok": False, "error": "订阅需要完整的标题、年份和媒体类型。"})
            return
        tmdb_id = _parse_positive_int(payload.get("tmdbId") or payload.get("tmdb_id"))
        douban_id = str(payload.get("doubanId") or payload.get("douban_id") or "").strip()
        season = _parse_positive_int(payload.get("season"))
        config, error = self._moviepilot_effective_config()
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        arguments: dict[str, Any] = {"title": title, "year": year, "media_type": media_type}
        if tmdb_id is not None:
            arguments["tmdb_id"] = tmdb_id
        elif douban_id:
            arguments["douban_id"] = douban_id
        if media_type == "tv" and season is not None:
            arguments["season"] = season
        try:
            started = time.time()
            adapter = MoviePilotServiceAdapter(config)
            created = adapter.invoke_named_tool("add_subscribe", arguments)
            if not created.get("ok"):
                self._send_json(502, {"ok": False, "error": str(created.get("message") or "MoviePilot 创建订阅失败。")})
                return
            subscribe_id = _extract_moviepilot_subscribe_id(created.get("result"))
            if immediate and subscribe_id is None:
                lookup_args: dict[str, Any] = {"media_type": media_type}
                if tmdb_id is not None:
                    lookup_args["tmdb_id"] = tmdb_id
                elif douban_id:
                    lookup_args["douban_id"] = douban_id
                lookup = adapter.query_named_read_tool("query_subscribes", lookup_args)
                if lookup.get("ok"):
                    subscribe_id = _extract_moviepilot_subscribe_id(lookup.get("result"))
            search_started = False
            search_message = ""
            if immediate and subscribe_id is not None:
                searched = adapter.invoke_named_tool("search_subscribe", {"subscribe_id": subscribe_id, "manual": True})
                search_started = bool(searched.get("ok"))
                if not search_started:
                    search_message = str(searched.get("message") or "立即搜索未启动，订阅仍会按 MoviePilot 调度执行。")
            elif immediate:
                search_message = "订阅已创建，但 MoviePilot 未返回订阅 ID；将按 MoviePilot 调度自动搜索。"
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(
            level="info" if not search_message else "warning",
            module="moviepilot",
            action="moviepilot_subscribe_created",
            message="MoviePilot 订阅已创建。" if not search_started else "MoviePilot 订阅已创建并启动立即搜索。",
            status=200,
            detail={"title": title, "year": year, "mediaType": media_type, "tmdbId": tmdb_id, "season": season, "subscribeId": subscribe_id, "immediate": immediate, "searchStarted": search_started, "elapsedMs": elapsed_ms},
        )
        self._send_json(
            200,
            {
                "ok": True,
                "title": title,
                "season": season,
                "subscribeId": subscribe_id,
                "immediateRequested": immediate,
                "immediateSearchStarted": search_started,
                "message": search_message or ("订阅已创建，已开始搜索可下载资源。" if search_started else "订阅已创建，MoviePilot 将按订阅规则自动搜索。"),
                "elapsedMs": elapsed_ms,
            },
        )

    def _handle_moviepilot_tool(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        name = str(payload.get("tool") or "").strip()
        arguments = payload.get("arguments") if isinstance(payload.get("arguments"), dict) else {}
        if not name:
            self._send_json(400, {"ok": False, "error": "请选择 MoviePilot 功能。"})
            return
        config, error = self._moviepilot_effective_config()
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        try:
            adapter = MoviePilotServiceAdapter(config)
            tool = next((row for row in adapter.discover_tools() if row.get("name") == name), None)
            if not tool:
                self._send_json(404, {"ok": False, "error": "MoviePilot 未暴露该功能，请刷新功能中心。"})
                return
            schema = tool.get("inputSchema") if isinstance(tool.get("inputSchema"), dict) else {}
            properties = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
            required = schema.get("required") if isinstance(schema.get("required"), list) else []
            safe_arguments = {str(key): value for key, value in arguments.items() if str(key) in properties and value not in (None, "")}
            missing = [str(key) for key in required if str(key) not in safe_arguments]
            if missing:
                self._send_json(400, {"ok": False, "error": "请填写必填参数：" + "、".join(missing)})
                return
            started = time.time()
            result = adapter.invoke_named_tool(name, safe_arguments)
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        if not result.get("ok"):
            self._send_json(502, {"ok": False, "error": str(result.get("message") or "MoviePilot 操作失败。")})
            return
        self._log_event(level="info", module="moviepilot", action="moviepilot_tool_invoked", message="MoviePilot 功能已执行。", status=200, detail={"tool": name, "readOnly": bool(result.get("readOnly")), "argumentNames": sorted(safe_arguments.keys()), "elapsedMs": elapsed_ms})
        self._send_json(200, {"ok": True, "tool": name, "readOnly": bool(result.get("readOnly")), "result": MoviePilotServiceAdapter.public_result(result.get("result")), "elapsedMs": elapsed_ms})

    def _handle_moviepilot_resource_search(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        tmdb_id = str(payload.get("tmdbId") or payload.get("tmdb_id") or "").strip()
        media_type = str(payload.get("mediaType") or payload.get("media_type") or "").strip().lower()
        title = str(payload.get("title") or payload.get("mediaTitle") or "").strip()
        year = str(payload.get("year") or "").strip()
        if media_type not in {"movie", "tv", "anime", ""}:
            self._send_json(400, {"ok": False, "error": "资源搜索的媒体类型无效。"})
            return
        if not tmdb_id.isdigit() and not title:
            self._send_json(400, {"ok": False, "error": "资源搜索需要 TMDB ID，或可识别的作品标题。"})
            return
        try:
            page = max(1, int(payload.get("page") or 1))
        except (TypeError, ValueError):
            self._send_json(400, {"ok": False, "error": "资源页码无效。"})
            return
        filters = payload.get("filters") if isinstance(payload.get("filters"), dict) else {}
        resource_sort = str(payload.get("sort") or "original")
        if resource_sort != "original" and resource_sort not in MoviePilotServiceAdapter.RESOURCE_SORTS:
            self._send_json(400, {"ok": False, "error": "资源排序方式无效。"})
            return
        config, error = self._moviepilot_effective_config()
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        try:
            started = time.time()
            adapter = MoviePilotServiceAdapter(config)
            resolved_identity: dict[str, Any] | None = None
            if not tmdb_id.isdigit():
                resolved = adapter.resolve_media_identity(title, year=year, media_type=media_type)
                if not resolved.get("ok"):
                    self._send_json(422, {"ok": False, "error": str(resolved.get("message") or "MoviePilot 未能确认媒体身份。")})
                    return
                resolved_identity = resolved.get("identity") if isinstance(resolved.get("identity"), dict) else None
                tmdb_id = str((resolved_identity or {}).get("tmdbId") or "").strip()
                media_type = str((resolved_identity or {}).get("mediaType") or "").strip().lower()
            if not tmdb_id.isdigit() or media_type not in {"movie", "tv", "anime"}:
                self._send_json(422, {"ok": False, "error": "MoviePilot 未能确认可用于 PT 搜索的 TMDB 媒体身份。"})
                return
            query_type = "tv" if media_type == "anime" else media_type
            refresh = adapter.invoke_named_tool("search_torrents", {"tmdb_id": int(tmdb_id), "media_type": query_type}) if payload.get("refresh") is not False else {"ok": True}
            result_args = {"page": page, "tmdb_id": int(tmdb_id), "media_type": query_type}
            if payload.get("sort"):
                result_args["sort"] = resource_sort
            for source_key, target_key in (("site", "site"), ("season", "season"), ("freeState", "free_state"), ("resolution", "resolution"), ("edition", "edition"), ("videoCode", "video_code"), ("releaseGroup", "release_group"), ("titlePattern", "title_pattern")):
                value = filters.get(source_key)
                if value not in (None, ""):
                    result_args[target_key] = value
            cached = adapter.invoke_named_tool("get_search_results", result_args)
            if not cached.get("ok"):
                self._send_json(502, {"ok": False, "error": str(cached.get("message") or "MoviePilot 未返回资源缓存。"), "searchError": str(refresh.get("message") or "")})
                return
            normalized = MoviePilotServiceAdapter.normalize_torrent_results(cached.get("result"), tmdb_id=tmdb_id)
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        refresh_error = str(refresh.get("message") or "") if not refresh.get("ok") else ""
        if refresh_error and not normalized["items"]:
            self._send_json(502, {"ok": False, "error": refresh_error, "searchError": refresh_error})
            return
        self._log_event(level="info" if not refresh_error else "warning", module="moviepilot", action="moviepilot_resource_search", message="MoviePilot 资源搜索完成。" if not refresh_error else "MoviePilot 资源刷新失败，已返回缓存结果。", status=200, detail={"tmdbId": tmdb_id, "mediaType": query_type, "page": page, "resultCount": len(normalized["items"]), "identityResolved": bool(resolved_identity), "refreshError": refresh_error, "elapsedMs": elapsed_ms})
        self._send_json(200, {"ok": True, "refreshSucceeded": not bool(refresh_error), "searchError": refresh_error, "identity": resolved_identity, "items": normalized["items"], "filters": normalized["filters"], "totalCount": normalized["totalCount"], "page": normalized["page"], "totalPages": normalized["totalPages"], "elapsedMs": elapsed_ms})

    def _handle_moviepilot_resource_download(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        refs = payload.get("references") if isinstance(payload.get("references"), list) else []
        refs = [str(value).strip() for value in refs if str(value).strip()][:50]
        if not refs:
            self._send_json(400, {"ok": False, "error": "请至少选择一个资源。"})
            return
        config, error = self._moviepilot_effective_config()
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        options = {key: payload.get(key) for key in ("downloader", "save_path", "labels") if payload.get(key) not in (None, "")}
        adapter = MoviePilotServiceAdapter(config)
        succeeded: list[str] = []
        failed: list[dict[str, str]] = []
        for reference in refs:
            arguments = {"torrent_url": reference, **options}
            result = adapter.invoke_named_tool("add_download_tasks", arguments)
            if result.get("ok"):
                succeeded.append(reference)
            else:
                failed.append({"reference": reference, "error": str(result.get("message") or "创建下载任务失败。")})
        self._log_event(level="info" if not failed else "warning", module="moviepilot", action="moviepilot_resource_download", message="MoviePilot 下载任务已提交。", status=200, detail={"selectedCount": len(refs), "successCount": len(succeeded), "failedCount": len(failed), "downloader": str(options.get("downloader") or "")})
        self._send_json(200, {"ok": True, "selectedCount": len(refs), "successCount": len(succeeded), "failed": failed})

    def _moviepilot_workbench_adapter(self) -> MoviePilotServiceAdapter | None:
        """Return a configured adapter or send one consistent business error."""
        config, error = self._moviepilot_effective_config()
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return None
        return MoviePilotServiceAdapter(config)

    def _moviepilot_workbench_call(self, adapter: MoviePilotServiceAdapter, tool: str, arguments: dict[str, Any] | None = None, *, emit_error: bool = True) -> dict[str, Any] | None:
        """Call only a named business capability and never expose raw MCP input."""
        result = adapter.invoke_named_tool(tool, arguments or {})
        if result.get("ok"):
            return result
        if emit_error:
            self._send_json(501, {"ok": False, "error": f"当前 MoviePilot 未提供此能力：{tool}。", "tool": tool})
        return None

    def _handle_moviepilot_subscriptions_query(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        page = max(1, int(payload.get("page") or 1))
        status = str(payload.get("status") or "all").lower()
        media_type = str(payload.get("mediaType") or "all").lower()
        if status not in {"all", "r", "s"} or media_type not in {"all", "movie", "tv"}:
            self._send_json(400, {"ok": False, "error": "订阅筛选参数无效。"})
            return
        subscriptions = AppHandler._moviepilot_workbench_call(self, adapter, "query_subscribes", {"status": status.upper() if status != "all" else "all", "media_type": media_type, "page": page})
        if not subscriptions:
            return
        history = AppHandler._moviepilot_workbench_call(self, adapter, "query_subscribe_history", {"media_type": media_type, "page": 1}, emit_error=False)
        self._send_json(200, {
            "ok": True,
            "subscriptions": MoviePilotServiceAdapter.public_result(subscriptions.get("result")),
            "history": MoviePilotServiceAdapter.public_result(history.get("result")) if history else None,
            "page": page,
        })

    def _handle_moviepilot_subscriptions_action(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        action = str(payload.get("action") or "").lower()
        subscribe_id = _parse_positive_int(payload.get("subscribeId"))
        if action not in {"search", "pause", "resume", "delete"} or subscribe_id is None:
            self._send_json(400, {"ok": False, "error": "订阅操作或订阅 ID 无效。"})
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        mapping = {
            "search": ("search_subscribe", {"subscribe_id": subscribe_id, "manual": True}),
            "pause": ("update_subscribe", {"subscribe_id": subscribe_id, "state": "S"}),
            "resume": ("update_subscribe", {"subscribe_id": subscribe_id, "state": "R"}),
            "delete": ("delete_subscribe", {"subscribe_id": subscribe_id}),
        }
        tool, arguments = mapping[action]
        result = AppHandler._moviepilot_workbench_call(self, adapter, tool, arguments)
        if not result:
            return
        self._log_event(level="info", module="moviepilot", action=f"moviepilot_subscription_{action}", message="MoviePilot 订阅操作已执行。", status=200, detail={"subscribeId": subscribe_id, "action": action})
        self._send_json(200, {"ok": True, "action": action, "subscribeId": subscribe_id, "message": "订阅操作已提交。", "result": MoviePilotServiceAdapter.public_result(result.get("result"))})

    def _handle_moviepilot_downloads_query(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        status = str(payload.get("status") or "all").lower()
        if status not in {"all", "downloading", "completed", "paused"}:
            self._send_json(400, {"ok": False, "error": "下载状态筛选无效。"})
            return
        tasks = AppHandler._moviepilot_workbench_call(self, adapter, "query_download_tasks", {"status": status, "include_all_tags": False})
        if not tasks:
            return
        self._send_json(200, {"ok": True, "tasks": MoviePilotServiceAdapter.public_result(tasks.get("result")), "status": status})

    def _handle_moviepilot_downloads_action(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        action = str(payload.get("action") or "").lower()
        task_hash = str(payload.get("hash") or "").strip()
        if action not in {"start", "stop", "delete", "tags"} or not re.fullmatch(r"[A-Za-z0-9_-]{6,160}", task_hash):
            self._send_json(400, {"ok": False, "error": "下载任务操作或任务标识无效。"})
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        downloader = str(payload.get("downloader") or "").strip()
        base = {"hash": task_hash, **({"downloader": downloader} if downloader else {})}
        if action == "delete":
            result = AppHandler._moviepilot_workbench_call(self, adapter, "delete_download_tasks", {**base, "delete_files": bool(payload.get("deleteFiles"))})
        else:
            arguments = dict(base)
            if action in {"start", "stop"}:
                arguments["action"] = action
            else:
                tags = payload.get("tags") if isinstance(payload.get("tags"), list) else []
                arguments["tags"] = [str(tag).strip() for tag in tags if str(tag).strip()][:12]
            result = AppHandler._moviepilot_workbench_call(self, adapter, "update_download_tasks", arguments)
        if not result:
            return
        self._log_event(level="info", module="moviepilot", action=f"moviepilot_download_{action}", message="MoviePilot 下载任务操作已执行。", status=200, detail={"hash": task_hash, "action": action})
        self._send_json(200, {"ok": True, "action": action, "hash": task_hash, "message": "下载任务操作已提交。", "result": MoviePilotServiceAdapter.public_result(result.get("result"))})

    def _handle_moviepilot_organize_query(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        status = str(payload.get("status") or "all").lower()
        if status not in {"all", "success", "failed"}:
            self._send_json(400, {"ok": False, "error": "整理状态筛选无效。"})
            return
        transfers = AppHandler._moviepilot_workbench_call(self, adapter, "query_transfer_history", {"status": status, "page": max(1, int(payload.get("page") or 1))})
        if not transfers:
            return
        latest = AppHandler._moviepilot_workbench_call(self, adapter, "query_library_latest", {"page": 1}, emit_error=False)
        self._send_json(200, {"ok": True, "transfers": MoviePilotServiceAdapter.public_result(transfers.get("result")), "latest": MoviePilotServiceAdapter.public_result(latest.get("result")) if latest else None, "status": status})

    def _handle_moviepilot_organize_action(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        file_path = str(payload.get("filePath") or "").strip()
        media_type = str(payload.get("mediaType") or "").lower()
        if not file_path or media_type not in {"movie", "tv"}:
            self._send_json(400, {"ok": False, "error": "重新整理需要来源文件和媒体类型。"})
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        arguments: dict[str, Any] = {"file_path": file_path, "media_type": media_type, "background": True}
        tmdb_id = _parse_positive_int(payload.get("tmdbId"))
        if tmdb_id is not None:
            arguments["tmdbid"] = tmdb_id
        season = _parse_positive_int(payload.get("season"))
        if season is not None:
            arguments["season"] = season
        result = AppHandler._moviepilot_workbench_call(self, adapter, "transfer_file", arguments)
        if not result:
            return
        self._log_event(level="info", module="moviepilot", action="moviepilot_organize_retry", message="MoviePilot 重新整理已提交。", status=200, detail={"mediaType": media_type, "tmdbId": tmdb_id})
        self._send_json(200, {"ok": True, "message": "已提交 MoviePilot 后台整理。", "result": MoviePilotServiceAdapter.public_result(result.get("result"))})

    def _handle_moviepilot_workbench_options(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        adapter = AppHandler._moviepilot_workbench_adapter(self)
        if not adapter:
            return
        result: dict[str, Any] = {"ok": True, "downloaders": None, "ruleGroups": None, "sites": None}
        for key, tool, arguments in (("downloaders", "query_downloaders", {}), ("ruleGroups", "query_rule_groups", {"include_usage": True}), ("sites", "query_sites", {"status": "all"})):
            response = AppHandler._moviepilot_workbench_call(self, adapter, tool, arguments, emit_error=False)
            if response:
                result[key] = MoviePilotServiceAdapter.public_result(response.get("result"))
        self._send_json(200, result)

    def _handle_moviepilot_search(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        query = str(payload.get("query") or payload.get("keyword") or "").strip()
        if not query:
            self._send_json(400, {"ok": False, "error": "请输入要搜索的影视名称。"})
            return
        with STORE_LOCK:
            config = _apply_moviepilot_env_overrides(_read_store_unlocked().get("moviePilotConfig"))
        if not config.get("enabled"):
            self._send_json(400, {"ok": False, "error": "MoviePilot 尚未启用，请先在 AI 配置中完成连接设置。"})
            return
        _, error = _validate_moviepilot_config(config)
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        try:
            started = time.time()
            result = MoviePilotServiceAdapter(config).query_search_tool(query)
            if not result.get("ok"):
                self._send_json(422, {"ok": False, "error": str(result.get("message") or "MoviePilot 未返回可用搜索结果。")})
                return
            items = MoviePilotServiceAdapter.normalize_search_results(result.get("result"))
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._log_event(
                level="warning",
                module="moviepilot",
                action="moviepilot_search_failed",
                message="MoviePilot 可视化搜索失败。",
                status=502,
                detail={"error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(
            level="info",
            module="moviepilot",
            action="moviepilot_search_completed",
            message="MoviePilot 可视化搜索完成。",
            status=200,
            detail={"query": query, "tool": str(result.get("tool") or ""), "resultCount": len(items), "elapsedMs": elapsed_ms},
        )
        self._send_json(
            200,
            {
                "ok": True,
                "query": query,
                "tool": str(result.get("tool") or ""),
                "items": items,
                "elapsedMs": elapsed_ms,
            },
        )

    def _handle_discovery_search(self) -> None:
        payload = self._read_json_body()
        if not isinstance(payload, dict):
            if payload is not None:
                self._send_json(400, {"ok": False, "error": "请求内容无效。"})
            return
        with STORE_LOCK:
            config = _apply_moviepilot_env_overrides(_read_store_unlocked().get("moviePilotConfig"))
        search = None
        if config.get("enabled") and not _validate_moviepilot_config(config)[1]:
            search = MoviePilotServiceAdapter(config).search_catalog
        try:
            result = unified_discovery_search(payload, moviepilot_search=search, tmdb_fetch=self._hdhive_tmdb_fetcher)
        except (ValueError, TypeError):
            self._send_json(400, {"ok": False, "error": "搜索条件无效，请输入片名、片名加年份或 TMDB 编号。"})
            return
        except RuntimeError as error:
            self._send_json(502, {"ok": False, "error": str(error)})
            return
        self._log_event(level="info", module="moviepilot", action="discovery_search_completed", message="统一作品搜索完成。", status=200, detail={"provider": result["provider"], "resultCount": len(result["items"])})
        self._send_json(200, result)

    def _handle_discovery_feed(self) -> None:
        payload = self._read_json_body()
        if not isinstance(payload, dict):
            if payload is not None: self._send_json(400, {"ok": False, "error": "请求内容无效。"})
            return
        try:
            if payload.get("source", "tmdb") not in {"tmdb", "bangumi", "bangumi_calendar"}:
                raise ValueError("推荐来源无效。")
            if payload.get("source") in {"bangumi", "bangumi_calendar"}:
                path, body = bangumi_request(payload)
                request = urllib.request.Request("https://api.bgm.tv" + path, data=json.dumps(body).encode() if body else None, headers={"User-Agent": "VistaMirror/1.0 (https://github.com/lishiya003/VistaMirror)", "Accept": "application/json", "Content-Type": "application/json"})
                with _urlopen_global(request, timeout=20) as response:
                    data = json.loads(response.read(4 * 1024 * 1024).decode())
                calendar = payload.get("source") == "bangumi_calendar"
                weekday = int((payload.get("filters") or {}).get("weekday") or 0)
                if not 0 <= weekday <= 7:
                    raise ValueError("星期筛选无效。")
                rows = [row for day in data if not weekday or day.get("weekday", {}).get("id") == weekday for row in day.get("items", [])] if calendar else data.get("data", [])
                items = [normalize_bangumi(row) for row in rows if not row.get("nsfw")]
                page = int(payload.get("page") or 1)
                total = len(items) if calendar else int(data.get("total") or 0)
                self._send_json(200, {"ok": True, "items": items, "page": page, "hasMore": not calendar and page * 24 < total, "total": total})
                return
            path, media_type, page, single = tmdb_discovery_path(payload)
            data = self._hdhive_tmdb_fetcher(path)
            if not isinstance(data, dict):
                raise RuntimeError("TMDB 返回了无效数据。")
            rows = [data] if single else data.get("results", [])
            items = [MoviePilotServiceAdapter.normalize_tmdb_media_detail(row, media_type=media_type) for row in rows if isinstance(row, dict)]
            self._send_json(200, {"ok": True, "items": items, "page": page, "hasMore": not single and page < min(500, int(data.get("total_pages") or 0)), "total": 1 if single else data.get("total_results", 0)})
        except (ValueError, TypeError):
            self._send_json(400, {"ok": False, "error": "发现推荐筛选参数无效。"})
        except urllib.error.HTTPError as err:
            self._send_json(502, {"ok": False, "error": f"推荐来源请求失败（HTTP {err.code}），请检查连接配置后重试。"})
        except Exception as err:
            message = "请先在网络与服务中启用并保存 TMDB 凭据。" if "Token" in str(err) else "推荐来源暂时无法连接，请检查网络代理后重试。"
            self._send_json(502, {"ok": False, "error": message})

    def _handle_discovery_detail(self) -> None:
        payload = self._read_json_body()
        if not isinstance(payload, dict):
            if payload is not None: self._send_json(400, {"ok": False, "error": "请求内容无效。"})
            return
        bangumi_id = str(payload.get("bangumiId") or "")
        if bangumi_id:
            if not re.fullmatch(r"[1-9]\d{0,8}", bangumi_id):
                self._send_json(400, {"ok": False, "error": "Bangumi 编号无效。"})
                return
            try:
                request = urllib.request.Request(f"https://api.bgm.tv/v0/subjects/{bangumi_id}", headers={"User-Agent": "VistaMirror/1.0 (https://github.com/lishiya003/VistaMirror)"})
                with _urlopen_global(request, timeout=20) as response:
                    data = json.loads(response.read(4 * 1024 * 1024).decode())
                self._send_json(200, {"ok": True, "detail": normalize_bangumi(data)})
            except Exception:
                self._send_json(502, {"ok": False, "error": "Bangumi 详情暂时无法读取。"})
            return
        media_type = str(payload.get("mediaType") or "")
        tmdb_id = str(payload.get("tmdbId") or "")
        if media_type not in {"movie", "tv"} or not re.fullmatch(r"[1-9]\d{0,8}", tmdb_id):
            self._send_json(400, {"ok": False, "error": "影视身份无效。"})
            return
        try:
            appended = "credits,external_ids,recommendations,similar" + (",aggregate_credits" if media_type == "tv" else "")
            data = self._hdhive_tmdb_fetcher(f"/{media_type}/{tmdb_id}?language=zh-CN&append_to_response={appended}")
            detail = normalize_discovery_detail(data, media_type)
            self._send_json(200, {"ok": True, "detail": detail})
        except Exception:
            self._send_json(502, {"ok": False, "error": "详细资料暂时无法读取，可稍后重试。"})

    def _handle_discovery_library(self) -> None:
        payload = self._read_json_body()
        if not isinstance(payload, dict) or not isinstance(payload.get("items"), list) or len(payload["items"]) > 80:
            self._send_json(400, {"ok": False, "error": "每次最多核对 80 个影视身份。"})
            return
        items = [{"tmdbId": str(item.get("tmdbId") or "")[:12], "mediaType": str(item.get("mediaType") or "")[:10]} for item in payload["items"] if isinstance(item, dict)]
        with STORE_LOCK:
            config = _apply_emby_env_overrides(_read_store_unlocked().get("embyConfig"))
        base = self._resolve_emby_api_base(config)
        key = str(config.get("apiKey") or "")
        fingerprint = hashlib.sha256(f"{base}|{key}".encode()).hexdigest()
        rows, complete = [], False
        if base and key:
            with DISCOVERY_LIBRARY_LOCK:
                cached = DISCOVERY_LIBRARY_CACHE.get(fingerprint)
                if cached and time.monotonic() - cached[0] < 120:
                    rows, complete = cached[1], cached[2]
                else:
                    try:
                        for start in range(0, 10000, 1000):
                            query = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Series", "Fields": "ProviderIds", "StartIndex": start, "Limit": 1000})
                            result = self._emby_request(base_url=base, api_key=key, path=f"/Items?{query}")
                            batch = result.get("Items") if isinstance(result, dict) else None
                            if not isinstance(batch, list):
                                break
                            rows.extend(batch)
                            total = result.get("TotalRecordCount")
                            if (total is not None and len(rows) >= int(total)) or (total is None and len(batch) < 1000):
                                complete = True
                                break
                            if not batch:
                                break
                    except Exception:
                        complete = False
                    DISCOVERY_LIBRARY_CACHE.clear()
                    DISCOVERY_LIBRARY_CACHE[fingerprint] = (time.monotonic(), rows, complete)
        self._send_json(200, {"ok": True, "items": library_status(items, rows, complete), "complete": complete})

    def _handle_moviepilot_explore(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        source = str(payload.get("source") or "tmdb_trending").strip()
        media_type = str(payload.get("mediaType") or "all").strip().lower()
        raw_filters = payload.get("filters") if isinstance(payload.get("filters"), dict) else {}
        try:
            page = max(1, int(payload.get("page") or 1))
        except (TypeError, ValueError):
            self._send_json(400, {"ok": False, "error": "探索页码无效。"})
            return
        allowed_sources = {
            "tmdb_trending", "tmdb_movies", "tmdb_tvs", "douban_hot", "douban_movie_hot",
            "douban_tv_hot", "douban_showing", "douban_movies", "douban_tvs",
            "douban_movie_top250", "douban_tv_weekly_chinese", "douban_tv_weekly_global",
            "douban_tv_animation", "bangumi_calendar", "platform_iqiyi", "platform_tencent",
            "platform_youku", "platform_bilibili",
        }
        if source not in allowed_sources or media_type not in {"all", "movie", "tv"}:
            self._send_json(400, {"ok": False, "error": "探索筛选参数无效。"})
            return
        with STORE_LOCK:
            config = _apply_moviepilot_env_overrides(_read_store_unlocked().get("moviePilotConfig"))
        if not config.get("enabled"):
            self._send_json(400, {"ok": False, "error": "MoviePilot 尚未启用，请先在 AI 配置中完成连接设置。"})
            return
        _, error = _validate_moviepilot_config(config)
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        try:
            started = time.time()
            adapter = MoviePilotServiceAdapter(config)
            platform_sources = {
                "platform_iqiyi": ("爱奇艺", "iQIYI", "IQIYI"),
                "platform_tencent": ("腾讯视频", "腾讯"),
                "platform_youku": ("优酷", "优酷视频", "Youku"),
                "platform_bilibili": ("哔哩哔哩", "Bilibili", "B站"),
            }
            if source == "douban_movies":
                # Mirror MoviePilot's Explore page, rather than its separately
                # cached recommendation stream.  Keep the exact MP sort/tag
                # vocabulary and reject arbitrary query parameters.
                sort = str(raw_filters.get("sort") or "U").strip().upper()
                if sort not in {"U", "T", "S", "R"}:
                    sort = "U"
                raw_tags = raw_filters.get("tags")
                tags = []
                if isinstance(raw_tags, list):
                    tags = [str(tag).strip() for tag in raw_tags if str(tag).strip()]
                elif isinstance(raw_tags, str):
                    tags = [tag.strip() for tag in raw_tags.split(",") if tag.strip()]
                # Limit the count and size so the proxy remains a bounded read.
                tags = tags[:8]
                endpoint = "douban_tvs" if media_type == "tv" else "douban_movies"
                result = adapter.get_discover_feed(endpoint, page=page, parameters={"sort": sort, "tags": ",".join(tags)})
            elif source == "tmdb_trending":
                # The MoviePilot TheMovieDb page is backed by the native
                # /discover/tmdb_* API.  Do not substitute its separate
                # recommendation/trending stream here: that stream mixes
                # media types and ignores these Explore filters.
                if media_type not in {"movie", "tv"}:
                    self._send_json(400, {"ok": False, "error": "TheMovieDb 探索请选择电影或电视剧。"})
                    return
                sort_by = str(raw_filters.get("sortBy") or "popularity.desc").strip()
                if sort_by not in {"popularity.desc", "primary_release_date.desc", "vote_average.desc"}:
                    sort_by = "popularity.desc"
                if media_type == "tv" and sort_by == "primary_release_date.desc":
                    # TMDB TV discover uses first_air_date instead of the
                    # movie-only primary_release_date field.
                    sort_by = "first_air_date.desc"
                genre_name = str(raw_filters.get("genre") or "").strip()
                tmdb_genres = {
                    "动作": "28", "冒险": "12", "动画": "16", "喜剧": "35", "犯罪": "80", "纪录": "99",
                    "剧情": "18", "家庭": "10751", "奇幻": "14", "历史": "36", "恐怖": "27", "音乐": "10402",
                    "悬疑": "9648", "爱情": "10749", "科幻": "878", "惊悚": "53", "战争": "10752", "西部": "37",
                }
                year = str(raw_filters.get("year") or "").strip()
                # MoviePilot forwards release_date as a lower bound to TMDB;
                # use 1 January of the selected year, matching its API semantics.
                release_date = f"{year}-01-01" if re.fullmatch(r"20\d{2}", year) else ""
                endpoint = "tmdb_tvs" if media_type == "tv" else "tmdb_movies"
                result = adapter.get_discover_feed(
                    endpoint,
                    page=page,
                    parameters={
                        "sort_by": sort_by,
                        "with_genres": tmdb_genres.get(genre_name, ""),
                        "release_date": release_date,
                    },
                )
            else:
                result = adapter.get_discovery_source(platform_sources[source], page=page) if source in platform_sources else adapter.get_recommendations(source, media_type=media_type, page=page)
            items = MoviePilotServiceAdapter.normalize_search_results(result.get("result"))
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(level="info", module="moviepilot", action="moviepilot_explore_completed", message="MoviePilot 探索内容读取完成。", status=200, detail={"source": source, "mediaType": media_type, "page": page, "transport": result.get("transport"), "resultCount": len(items), "elapsedMs": elapsed_ms})
        # Recommendation providers normally return 20 rows per page.  Treat a
        # non-empty page as a possible continuation instead of assuming a
        # 30-row page size; the browser stops when the next page is empty or
        # contains no new media identifiers.
        self._send_json(200, {"ok": True, "source": source, "mediaType": media_type, "page": page, "transport": result.get("transport"), "hasMore": bool(items), "items": items, "elapsedMs": elapsed_ms})

    def _handle_moviepilot_discover_sources(self) -> None:
        """Return only public availability flags for optional video-platform plugins."""
        with STORE_LOCK:
            config = _apply_moviepilot_env_overrides(_read_store_unlocked().get("moviePilotConfig"))
        if not config.get("enabled"):
            self._send_json(400, {"ok": False, "error": "MoviePilot 尚未启用，请先完成连接设置。"})
            return
        _, error = _validate_moviepilot_config(config)
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        try:
            rows = MoviePilotServiceAdapter(config)._extract_rows(MoviePilotServiceAdapter(config)._request("GET", "/discover/source"))
        except MoviePilotServiceError as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        names = {str(row.get("name") or "").strip().casefold() for row in rows if isinstance(row, dict)}
        aliases = {
            "iqiyi": ("爱奇艺", "iqiyi"), "tencent": ("腾讯视频", "腾讯"),
            "youku": ("优酷", "优酷视频", "youku"), "bilibili": ("哔哩哔哩", "bilibili", "b站"),
        }
        availability = {key: any(alias.casefold() in names for alias in source_aliases) for key, source_aliases in aliases.items()}
        self._send_json(200, {"ok": True, "sources": availability})

    def _handle_moviepilot_image(self, query: str) -> None:
        """Return a cached TMDB poster thumbnail for MoviePilot result cards.

        The route intentionally accepts only a TMDB image filename and a small
        allowlist of display sizes.  It is not a general purpose URL proxy.
        """
        params = urllib.parse.parse_qs(query)
        image_name = str((params.get("path") or [""])[0]).strip()
        size = str((params.get("size") or ["w342"])[0]).strip().lower()
        source_url = str((params.get("url") or [""])[0]).strip()
        if source_url:
            parsed_source = urllib.parse.urlsplit(source_url)
            host = str(parsed_source.hostname or "").lower()
            allowed_cdn_suffixes = (".qpic.cn", ".hdslb.com", ".iqiyipic.com", ".ykimg.com", ".youku.com", ".doubanio.com", ".bgm.tv", ".bangumi.tv")
            if parsed_source.scheme != "https" or parsed_source.username or parsed_source.password or not any(host.endswith(suffix) for suffix in allowed_cdn_suffixes):
                self._send_json(400, {"ok": False, "error": "海报来源不受支持。"})
                return
            remote_url = source_url
            cache_key = hashlib.sha256(source_url.encode("utf-8")).hexdigest()
        else:
            if size not in {"w185", "w342", "w500"} or not re.fullmatch(r"[A-Za-z0-9_-]{8,128}\.(?:jpe?g|png|webp)", image_name, re.IGNORECASE):
                self._send_json(400, {"ok": False, "error": "海报参数无效。"})
                return
            remote_url = f"https://image.tmdb.org/t/p/{size}/{image_name}"
            cache_key = hashlib.sha256(f"{size}/{image_name}".encode("utf-8")).hexdigest()
        cache_file = MOVIEPILOT_IMAGE_CACHE_DIR / f"{cache_key}.image"
        try:
            if cache_file.is_file() and cache_file.stat().st_size > 0:
                content = cache_file.read_bytes()
            else:
                remote_host = str(urllib.parse.urlsplit(remote_url).hostname or "").lower()
                request_headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36"}
                # 豆瓣图片 CDN 会拒绝没有来源页的服务端请求（HTTP 418）。
                # 只为允许的 doubanio 域补充其公开电影页 Referer，仍由前面的
                # host allowlist 限制，不把本路由变成通用图片代理。
                if remote_host.endswith(".doubanio.com"):
                    request_headers["Referer"] = "https://movie.douban.com/"
                request = urllib.request.Request(remote_url, headers=request_headers)
                with _urlopen_global(request, timeout=12) as response:
                    content_type = str(response.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
                    content_length = int(response.headers.get("Content-Length") or 0)
                    if content_length > 5 * 1024 * 1024:
                        raise MoviePilotServiceError("影视海报响应无效。")
                    content = response.read(5 * 1024 * 1024 + 1)
                    is_image_bytes = content.startswith(b"\xff\xd8\xff") or content.startswith(b"\x89PNG\r\n\x1a\n") or content[:12].endswith(b"WEBP")
                    if not content or len(content) > 5 * 1024 * 1024 or (not content_type.startswith("image/") and not is_image_bytes):
                        raise MoviePilotServiceError("影视海报超过缓存大小限制。")
                MOVIEPILOT_IMAGE_CACHE_DIR.mkdir(parents=True, exist_ok=True)
                temporary = cache_file.with_suffix(".tmp")
                temporary.write_bytes(content)
                temporary.replace(cache_file)
        except (OSError, urllib.error.URLError, MoviePilotServiceError) as err:
            self._send_json(502, {"ok": False, "error": f"影视海报读取失败：{err}"})
            return
        media_type = "image/webp" if content[:12].endswith(b"WEBP") else "image/png" if content.startswith(b"\x89PNG\r\n\x1a\n") else "image/jpeg"
        self.send_response(200)
        self.send_header("Content-Type", media_type)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "private, max-age=86400")
        self.end_headers()
        self.wfile.write(content)

    def _handle_moviepilot_detail(self) -> None:
        """Read a single MoviePilot media record; no resource or subscription calls."""
        payload = self._read_json_body()
        if payload is None:
            return
        tmdb_id = str(payload.get("tmdbId") or payload.get("tmdb_id") or "").strip()
        media_type = str(payload.get("mediaType") or payload.get("media_type") or "").strip().lower()
        if not tmdb_id.isdigit() or media_type not in {"movie", "tv", "anime"}:
            self._send_json(400, {"ok": False, "error": "影视详情参数无效。"})
            return
        with STORE_LOCK:
            config = _apply_moviepilot_env_overrides(_read_store_unlocked().get("moviePilotConfig"))
        if not config.get("enabled"):
            self._send_json(400, {"ok": False, "error": "MoviePilot 尚未启用，请先在 AI 配置中完成连接设置。"})
            return
        _, error = _validate_moviepilot_config(config)
        if error:
            self._send_json(400, {"ok": False, "error": error})
            return
        query_type = "tv" if media_type == "anime" else media_type
        fallback = {"tmdbId": tmdb_id, "mediaType": media_type, "title": str(payload.get("title") or "")}
        try:
            started = time.time()
            adapter = MoviePilotServiceAdapter(config)
            detail_result = adapter.query_named_read_tool("query_media_detail", {"tmdb_id": int(tmdb_id), "media_type": query_type})
            library_result = adapter.query_named_read_tool("query_library_exists", {"tmdb_id": int(tmdb_id), "media_type": query_type})
            detail = MoviePilotServiceAdapter.normalize_media_detail(detail_result.get("result"), fallback)
            tmdb_payload = self._moviepilot_tmdb_detail(tmdb_id, query_type)
            if tmdb_payload:
                tmdb_detail = MoviePilotServiceAdapter.normalize_tmdb_media_detail(tmdb_payload, media_type=query_type)
                detail = MoviePilotServiceAdapter.merge_media_details(detail, tmdb_detail)
            elapsed_ms = int((time.time() - started) * 1000)
        except MoviePilotServiceError as err:
            self._log_event(level="warning", module="moviepilot", action="moviepilot_detail_failed", message="MoviePilot 媒体详情读取失败。", status=502, detail={"error": str(err)})
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(level="info", module="moviepilot", action="moviepilot_detail_completed", message="MoviePilot 媒体详情读取完成。", status=200, detail={"tmdbId": tmdb_id, "mediaType": query_type, "detailTool": detail_result.get("tool"), "libraryTool": library_result.get("tool") if library_result.get("ok") else "", "tmdbEnriched": bool(tmdb_payload), "elapsedMs": elapsed_ms})
        self._send_json(200, {"ok": True, "readOnly": True, "detail": detail, "libraryChecked": bool(library_result.get("ok")), "tmdbEnriched": bool(tmdb_payload), "elapsedMs": elapsed_ms})

    def _moviepilot_tmdb_detail(self, tmdb_id: str, media_type: str) -> dict[str, Any] | None:
        """Fetch configured TMDB metadata for the in-app MoviePilot detail view.

        Metadata enrichment is intentionally best-effort: a transient TMDB
        failure never prevents MoviePilot details or download actions.
        """
        with STORE_LOCK:
            config = _apply_emby_env_overrides(_read_store_unlocked().get("embyConfig"))
        token = str(config.get("tmdbToken") or "").strip()
        if not bool(config.get("tmdbEnabled")) or not token:
            return None
        endpoint = "tv" if media_type == "tv" else "movie"
        params = urllib.parse.urlencode({
            "language": str(config.get("tmdbLanguage") or "zh-CN").strip() or "zh-CN",
            "append_to_response": "credits,external_ids",
        })
        request = urllib.request.Request(
            f"https://api.themoviedb.org/3/{endpoint}/{int(tmdb_id)}?{params}",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(request, timeout=12) as response:
                data = json.loads(response.read().decode("utf-8", errors="replace"))
        except (urllib.error.URLError, urllib.error.HTTPError, ValueError, OSError) as exc:
            self._log_event(level="warning", module="moviepilot", action="moviepilot_tmdb_detail_failed", message="TMDB 详情补全失败，已保留 MoviePilot 数据。", status=502, detail={"tmdbId": tmdb_id, "error": str(exc)[:180]})
            return None
        return data if isinstance(data, dict) else None

    def _build_emby_cover_service(self, config: dict[str, Any]) -> EmbyCoverService:
        return _build_cover_emby_service(config)

    def _handle_cover_studio_config_get(self) -> None:
        handle_cover_studio_config_get(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            normalize_cover_studio_config=_normalize_cover_studio_config,
            cover_studio_service=_cover_studio_service(),
        )

    def _handle_cover_studio_config_save(self) -> None:
        handle_cover_studio_config_save(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            normalize_cover_studio_config=_normalize_cover_studio_config,
        )

    def _handle_cover_studio_views_get(self) -> None:
        handle_cover_studio_views_get(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            apply_emby_env_overrides=_apply_emby_env_overrides,
            normalize_cover_studio_config=_normalize_cover_studio_config,
            build_emby_service=self._build_emby_cover_service,
            cover_studio_service=_cover_studio_service(),
        )

    def _handle_cover_studio_status_get(self, raw_query: str) -> None:
        handle_cover_studio_status_get(
            self,
            query_params=urllib.parse.parse_qs(raw_query or ""),
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            normalize_cover_studio_config=_normalize_cover_studio_config,
            cover_studio_service=_cover_studio_service(),
        )

    def _handle_cover_studio_preview(self) -> None:
        handle_cover_studio_preview(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            apply_emby_env_overrides=_apply_emby_env_overrides,
            normalize_cover_studio_config=_normalize_cover_studio_config,
            build_emby_service=self._build_emby_cover_service,
            cover_studio_service=_cover_studio_service(),
        )

    def _handle_cover_studio_apply(self) -> None:
        handle_cover_studio_apply(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            apply_emby_env_overrides=_apply_emby_env_overrides,
            normalize_cover_studio_config=_normalize_cover_studio_config,
            build_emby_service=self._build_emby_cover_service,
            cover_studio_service=_cover_studio_service(),
        )

    def _handle_cover_studio_restore(self) -> None:
        handle_cover_studio_restore(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            apply_emby_env_overrides=_apply_emby_env_overrides,
            normalize_cover_studio_config=_normalize_cover_studio_config,
            build_emby_service=self._build_emby_cover_service,
            cover_studio_service=_cover_studio_service(),
        )

    def _handle_cover_studio_schedule_run(self) -> None:
        if COVER_STUDIO_SCHEDULER is None:
            self._send_json(503, {"error": "封面计划任务尚未启动。"})
            return
        payload = self._read_json_body()
        if payload is None:
            return
        result = COVER_STUDIO_SCHEDULER.run_once(
            trigger="manual",
            plan_id=str(payload.get("planId") or "").strip(),
            force=bool(payload.get("force")),
        )
        self._send_json(200 if result.get("ok") else 422, result)

    def _handle_login_backdrop(self) -> None:
        payload = _get_login_backdrop_payload()
        if payload.get("error") == "upstream":
            _write_project_event(
                level="warning", module="system", action="login_backdrop_refresh_failed",
                message="登录页 TMDB 海报墙刷新失败，将使用缓存或渐变兜底。",
            )
        self._send_json(200, payload, extra_headers={"Cache-Control": "public, max-age=900"})

    def _handle_login_backdrop_image(self, query: str) -> None:
        params = urllib.parse.parse_qs(query)
        source = str((params.get("src") or ["tmdb"])[0])
        if source == "emby":
            item_id = str((params.get("id") or [""])[0])
            tag = str((params.get("tag") or [""])[0])
            content = _load_login_backdrop_emby_image(item_id, tag)
        else:
            poster_path = str((params.get("p") or [""])[0])
            content = _load_login_backdrop_image(poster_path)
        if content is None:
            self._send_json(404, {"ok": False, "error": "海报图片不可用。"})
            return
        suffix = pathlib.Path(str((params.get("p") or [""])[0])).suffix.lower()
        content_type = "image/png" if suffix == ".png" else ("image/webp" if suffix == ".webp" else "image/jpeg")
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "public, max-age=604800, immutable")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def _handle_tmdb_config(self, save: bool) -> None:
        fields = ("tmdbEnabled", "tmdbToken", "tmdbLanguage", "tmdbRegion")
        payload = self._read_json_body() if save else None
        if save and payload is None:
            return
        locked = []
        if _env_override_value("APP_TMDB_TOKEN") or _env_override_value("TMDB_TOKEN"):
            locked = ["tmdbToken", "tmdbEnabled"]
        with STORE_LOCK:
            store = _read_store_unlocked()
            config = _apply_emby_env_overrides(store.get("embyConfig"))
            if save:
                incoming = payload.get("config") if isinstance(payload, dict) else None
                if not isinstance(incoming, dict):
                    self._send_json(400, {"ok": False, "error": "配置格式错误"})
                    return
                draft = dict(config)
                for field in fields:
                    if field in incoming and field not in locked:
                        draft[field] = bool(incoming[field]) if field == "tmdbEnabled" else str(incoming[field] or "").strip()
                if draft["tmdbEnabled"] and not draft["tmdbToken"]:
                    self._send_json(400, {"ok": False, "error": "启用海报兜底前请填写 Token"})
                    return
                draft["tmdbLanguage"] = draft["tmdbLanguage"] or "zh-CN"
                draft["tmdbRegion"] = (draft["tmdbRegion"] or "CN").upper()
                raw = dict(store.get("embyConfig") or {})
                for field in fields:
                    if field not in locked:
                        raw[field] = draft[field]
                store["embyConfig"] = raw
                _write_store_unlocked(store)
                config = _apply_emby_env_overrides(raw)
        self._send_json(200, {"ok": True, "config": {field: config[field] for field in fields}, "envManaged": locked})

    def _handle_tmdb_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return

        with STORE_LOCK:
            store = _read_store_unlocked()
            saved_config = _apply_emby_env_overrides(store.get("embyConfig"))

        submitted = payload.get("tmdbConfig") if isinstance(payload, dict) else {}
        submitted = submitted if isinstance(submitted, dict) else {}
        token = str(submitted.get("tmdbToken") or saved_config.get("tmdbToken") or "").strip()
        language = str(submitted.get("tmdbLanguage") or saved_config.get("tmdbLanguage") or "zh-CN").strip() or "zh-CN"
        if not token:
            self._send_json(400, {"ok": False, "status": "not_configured", "error": "TMDB Token 尚未保存。"})
            return

        request = urllib.request.Request(
            "https://api.themoviedb.org/3/configuration",
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "Accept-Language": language,
                "User-Agent": "Vistamirror/1.0",
            },
        )
        started = time.time()
        try:
            with _urlopen_global(request, timeout=12) as response:
                result = json.loads(response.read().decode("utf-8", errors="replace"))
            if not isinstance(result, dict) or not isinstance(result.get("images"), dict):
                raise RuntimeError("TMDB 返回了无法识别的响应。")
        except urllib.error.HTTPError as err:
            status = "invalid_token" if err.code in {401, 403} else "upstream_error"
            message = "TMDB Token 无效或无权访问。" if status == "invalid_token" else f"TMDB 返回 HTTP {err.code}。"
            self._log_event(
                level="warning",
                module="system",
                action="tmdb_test_failed",
                message="TMDB 连接测试失败。",
                detail={"status": status, "httpStatus": err.code},
            )
            self._send_json(401 if status == "invalid_token" else 502, {"ok": False, "status": status, "error": message})
            return
        except (urllib.error.URLError, TimeoutError, OSError) as err:
            self._log_event(
                level="warning",
                module="system",
                action="tmdb_test_failed",
                message="TMDB 网络连接失败。",
                detail={"status": "network_error", "errorType": type(err).__name__},
            )
            self._send_json(502, {"ok": False, "status": "network_error", "error": "无法连接 TMDB，请检查网络或代理设置。"})
            return
        except Exception as err:
            self._log_event(
                level="warning",
                module="system",
                action="tmdb_test_failed",
                message="TMDB 连接测试失败。",
                detail={"status": "invalid_response", "errorType": type(err).__name__},
            )
            self._send_json(502, {"ok": False, "status": "invalid_response", "error": str(err)})
            return

        elapsed_ms = int((time.time() - started) * 1000)
        self._log_event(
            level="info",
            module="system",
            action="tmdb_test_success",
            message="TMDB 连接测试成功。",
            status=200,
            detail={"elapsedMs": elapsed_ms},
        )
        self._send_json(200, {"ok": True, "status": "connected", "message": "TMDB 连接正常，Token 已生效。", "elapsedMs": elapsed_ms})

    def _handle_drive115_config_get(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            path = _store_path()
            needs_persist = True
            if path.exists():
                try:
                    raw = json.loads(path.read_text(encoding="utf-8"))
                    needs_persist = not isinstance(raw, dict) or not isinstance(raw.get("drive115Config"), dict)
                except Exception:
                    needs_persist = True
            if needs_persist:
                _write_store_unlocked(store)
            config = _apply_drive115_env_overrides(store.get("drive115Config"))

        self._send_json(
            200,
            {
                "ok": True,
                "drive115Config": admin_drive115_config(config),
                "envControlledFields": _env_controlled_fields_payload(),
                "managedByEnv": _env_controlled_fields_payload(),
            },
        )

    def _handle_drive115_config_save(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw_config = payload.get("drive115Config") if isinstance(payload, dict) else payload
        if not isinstance(raw_config, dict):
            self._send_json(400, {"ok": False, "error": "115 配置必须是对象"})
            return
        with STORE_LOCK:
            store = _read_store_unlocked()
            current = _normalize_drive115_config(store.get("drive115Config"))
            locked = _env_managed_drive115_fields()
            next_config = merge_drive115_config_for_save(current, raw_config)
            for field in locked:
                next_config[field] = current.get(field)
            store["drive115Config"] = _normalize_drive115_config(next_config)
            _write_store_unlocked(store)
            saved = _apply_drive115_env_overrides(store.get("drive115Config"))

        if TELEGRAM_COMMAND_SERVICE is not None:
            TELEGRAM_COMMAND_SERVICE.wakeup()

        self._log_event(
            level="info",
            module="drive115",
            action="drive115_config_saved",
            message="115 网盘配置已保存。",
            status=200,
            detail=redact_drive115_payload({"enabled": raw_config.get("enabled"), "defaultCid": raw_config.get("defaultCid")}),
        )
        self._send_json(
            200,
            {
                "ok": True,
                "drive115Config": admin_drive115_config(saved),
                "envControlledFields": _env_controlled_fields_payload(),
                "managedByEnv": _env_controlled_fields_payload(),
            },
        )

    def _drive115_service_from_store(self, override_config: dict[str, Any] | None = None) -> Drive115Service:
        with STORE_LOCK:
            store = _read_store_unlocked()
            base = _apply_drive115_env_overrides(store.get("drive115Config"))
        if isinstance(override_config, dict):
            merged = dict(base)
            for key, value in override_config.items():
                if key in {"enabled", "cookie", "defaultCid"}:
                    merged[key] = value
            base = _apply_drive115_env_overrides(merged)
        return Drive115Service(base)

    def _strm115_service(self) -> Strm115Service:
        with STRM115_LOCK:
            config = _read_strm115_config_unlocked()
        return Strm115Service(config=config, index_path=STRM115_INDEX_FILE, drive=self._drive115_service_from_store(), event_callback=_write_strm_event)

    def _handle_strm115_config_get(self) -> None:
        with STRM115_LOCK:
            config = _read_strm115_config_unlocked()
        service = Strm115Service(config=config, index_path=STRM115_INDEX_FILE, drive=self._drive115_service_from_store(), event_callback=_write_strm_event)
        self._send_json(200, {"ok": True, "strm115Config": public_strm115_config(config), "status": service.status(), "samples": service.playback_samples()})

    def _handle_strm115_status_get(self) -> None:
        try:
            status = self._strm115_service().status()
            status["running"] = STRM115_SYNC_LOCK.locked()
            if status["running"]:
                with STRM115_PROGRESS_LOCK:
                    status.update(copy.deepcopy(STRM115_LIVE_PROGRESS))
        except Exception as err:
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._send_json(200, {"ok": True, "status": status})

    def _handle_strm115_logs_get(self) -> None:
        params = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        try:
            limit = max(100, min(1000, int(params.get("limit", ["500"])[0])))
        except (TypeError, ValueError):
            limit = 500
        self._send_json(200, {"ok": True, **read_strm_events(PROJECT_EVENT_LOG_FILE, limit)})

    def _handle_strm115_config_save(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw = payload.get("strm115Config") if isinstance(payload, dict) else payload
        if not isinstance(raw, dict):
            self._send_json(400, {"ok": False, "error": "STRM 配置必须是对象。"})
            return
        with STRM115_LOCK:
            saved = merge_strm115_config(_read_strm115_config_unlocked(), raw)
            _write_strm115_config_unlocked(saved)
        self._log_event(
            level="info", module="strm115", action="strm115_config_saved", message="115 STRM 配置已保存。", status=200,
            detail={"enabled": bool(saved.get("enabled")), "sourceCid": saved.get("sourceCid"), "outputDir": saved.get("outputDir")},
        )
        service = Strm115Service(config=saved, index_path=STRM115_INDEX_FILE, drive=self._drive115_service_from_store(), event_callback=_write_strm_event)
        self._send_json(200, {"ok": True, "strm115Config": public_strm115_config(saved), "status": service.status(), "samples": service.playback_samples()})

    def _handle_strm115_entry_check(self) -> None:
        if self._read_json_body() is None:
            return
        with STRM115_LOCK:
            base = str(_read_strm115_config_unlocked().get("publicBaseUrl") or "").rstrip("/")
        if not base.startswith(("http://", "https://")):
            self._send_json(400, {"ok": False, "error": "请先保存有效的播放服务地址。"})
            return
        started = time.monotonic()
        try:
            with urllib.request.urlopen(base + "/System/Info/Public", timeout=8) as response:
                info = json.loads(response.read(65536))
            if not isinstance(info, dict) or not info.get("Version") or not info.get("Id"):
                raise RuntimeError("此入口未返回 Emby 服务信息，请检查端口与反代目标。")
        except Exception as err:
            self._send_json(502, {"ok": False, "error": "播放入口检测失败：" + str(err)[:200]})
            return
        self._send_json(200, {"ok": True, "version": str(info["Version"]), "elapsedMs": round((time.monotonic() - started) * 1000)})

    def _handle_strm115_playback_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        try:
            result = self._strm115_service().test_playback(str(payload.get("fileId") or ""), user_agent=self.headers.get("User-Agent", ""))
        except Exception as err:
            self._log_event(level="error", module="strm115", action="strm115_test_failed", message="播放链路测试失败。", detail={"error": str(err)})
            self._send_json(502, {"ok": False, "error": str(err), "testStage": getattr(err, "test_stage", "config")})
            return
        self._log_event(level="info", module="strm115", action="strm115_test_done", message="播放链路测试通过。", detail={"name": result.get("fileName"), "readBytes": result.get("readBytes"), "elapsedMs": result.get("elapsedMs")})
        self._send_json(200, result)

    def _handle_strm115_sync(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        dry_run = bool(payload.get("dryRun")) if isinstance(payload, dict) else False
        mode = str(payload.get("mode") or "safe_incremental") if isinstance(payload, dict) else "safe_incremental"
        try:
            if not STRM115_SYNC_LOCK.acquire(blocking=False):
                raise RuntimeError("已有 STRM 同步正在执行，请稍后刷新状态。")
            _begin_strm115_operation("正在校验" if mode == "quick_verify" else "正在预览" if dry_run else "正在同步")
            try:
                result = self._strm115_service().sync(dry_run=dry_run, mode=mode)
            finally:
                STRM115_SYNC_LOCK.release()
        except Exception as err:
            self._log_event(level="error", module="strm115", action="strm115_sync_failed", message="115 STRM 同步失败。", detail={"error": str(err), "dryRun": dry_run, "mode": mode})
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(
            level="info" if result.get("ok") else "warning", module="strm115", action="strm115_sync_preview" if dry_run else "strm115_sync",
            message=("115 STRM 预览完成。" if dry_run else "115 STRM 同步完成。" if result.get("summary", {}).get("complete") else "本批同步完成，已保存断点。") if result.get("ok") else "115 STRM 同步部分完成，存在失败文件。", status=200,
            detail=result.get("summary") if isinstance(result.get("summary"), dict) else {},
        )
        result["status"] = self._strm115_service().status()
        self._send_json(200, result)

    def _handle_strm115_rewrite_links(self) -> None:
        if self._read_json_body() is None:
            return
        if not STRM115_SYNC_LOCK.acquire(blocking=False):
            self._send_json(409, {"ok": False, "error": "STRM 同步或维护正在执行，请稍后重试。"})
            return
        _begin_strm115_operation("正在更新播放链接")
        try:
            result = self._strm115_service().rewrite_links()
        except Exception as err:
            self._log_event(level="error", module="strm115", action="strm115_rewrite_failed", message="更新 STRM 地址失败。", detail={"error": str(err)})
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        finally:
            STRM115_SYNC_LOCK.release()
        self._log_event(level="info" if result["ok"] else "warning", module="strm115", action="strm115_rewrite_links", message="已更新现有 STRM 播放地址。" if result["ok"] else "STRM 地址更新部分完成，存在失败文件。", detail=result["summary"])
        # Partial failures remain a structured result so the UI can report counts.
        self._send_json(200, {**result, "ok": True, "complete": result["ok"]})

    def _handle_strm115_cleanup(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        confirm = bool(payload.get("confirm")) if isinstance(payload, dict) else False
        try:
            if not STRM115_SYNC_LOCK.acquire(blocking=False):
                raise RuntimeError("STRM 同步正在执行，暂不能清理文件。")
            _begin_strm115_operation("正在清理文件" if confirm else "正在预览清理")
            try:
                result = self._strm115_service().cleanup_orphans(confirm=confirm)
            finally:
                STRM115_SYNC_LOCK.release()
        except Exception as err:
            self._log_event(level="warning", module="strm115", action="strm115_cleanup_failed", message="115 STRM 孤儿文件清理失败。", detail={"error": str(err), "confirm": confirm})
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(level="info", module="strm115", action="strm115_cleanup" if confirm else "strm115_cleanup_preview", message="115 STRM 孤儿文件已清理。" if confirm else "115 STRM 孤儿文件清理预览完成。", status=200, detail={"count": result.get("count", 0), "removed": result.get("removed", 0), "confirm": confirm})
        result["status"] = self._strm115_service().status()
        self._send_json(200, result)

    def _handle_strm115_playback(self, path: str, query: str, *, public_path: bool = False) -> None:
        raw_file_id = urllib.parse.unquote(path[len("/d/"):] if public_path else path[len("/api/strm/115/"):]).strip()
        file_id = raw_file_id.rsplit(".", 1)[0] if public_path and "." in raw_file_id else raw_file_id
        params = urllib.parse.parse_qs(query, keep_blank_values=False)
        try:
            service = self._strm115_service()
            if public_path and file_id.startswith("s_"):
                record = service.resolve_short_file(file_id)
            else:
                record = service.resolve_file(
                    file_id,
                    expires=str((params.get("exp") or [""])[0]),
                    signature=str((params.get("sig") or [""])[0]),
                )
            file_id = str(record.get("id") or file_id)
            pick_code = str(record.get("pickCode") or "").strip()
            if not pick_code:
                raise RuntimeError("STRM 索引缺少 115 pick_code，请重新同步。")
            location, cache_hit = service.resolve_verified_playback_url(record, user_agent=self.headers.get("User-Agent", ""))
        except PlaybackAccessError as err:
            self._log_event(level="error", module="strm115", action="strm115_playback_read_failed", message="115 视频读取校验失败，未发送播放跳转。", detail={"fileId": file_id, "upstreamStatus": err.upstream_status, "error": str(err)})
            self._send_json(502, {"ok": False, "error": str(err), "testStage": "read"})
            return
        except RuntimeError as err:
            self._log_event(level="error", module="strm115", action="strm115_playback_failed", message="115 STRM 播放解析失败。", detail={"fileId": file_id, "error": str(err)[:240]})
            self._send_json(403, {"ok": False, "error": str(err)})
            return
        except Exception as err:
            self._log_event(level="error", module="strm115", action="strm115_playback_failed", message="115 STRM 播放地址解析失败。", detail={"fileId": file_id, "error": str(err)})
            self._send_json(502, {"ok": False, "error": "115 播放地址解析失败。"})
            return
        self._log_event(
            level="info",
            module="strm115",
            action="strm115_playback_redirect",
            message="115 STRM 播放地址已解析并跳转。",
            status=307,
            detail={"fileId": file_id, "name": str(record.get("name") or ""), "size": record.get("size") or 0, "cacheHit": cache_hit},
        )
        self.send_response(307)
        self.send_header("Location", location)
        self.send_header("Cache-Control", "no-store, no-cache, max-age=0")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _handle_strm115_emby_refresh(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        with STORE_LOCK:
            emby = _apply_emby_env_overrides(_read_store_unlocked().get("embyConfig"))
        base_url = str(emby.get("serverUrl") or "").rstrip("/")
        api_key = str(emby.get("apiKey") or "")
        if not base_url or not api_key:
            self._send_json(400, {"ok": False, "error": "请先配置 Emby 服务器地址和 API Key。"})
            return
        with STRM115_LOCK:
            strm_config = _read_strm115_config_unlocked()
        library_id = str(strm_config.get("embyLibraryId") or "").strip()
        query = urllib.parse.urlencode({"api_key": api_key, **({"LibraryId": library_id} if library_id else {})})
        request = urllib.request.Request(f"{base_url}/Library/Refresh?{query}", data=b"", method="POST", headers={"X-Emby-Token": api_key})
        try:
            with urllib.request.urlopen(request, context=ssl._create_unverified_context(), timeout=30) as response:
                status = int(response.status)
        except urllib.error.HTTPError as err:
            self._send_json(502, {"ok": False, "error": f"Emby 刷库失败：HTTP {err.code}。"})
            return
        except Exception as err:
            self._send_json(502, {"ok": False, "error": f"Emby 刷库失败：{str(err)[:160]}"})
            return
        self._log_event(level="info", module="strm115", action="strm115_emby_refresh", message="已向 Emby 提交媒体库刷新。", status=status, detail={"libraryId": library_id})
        self._send_json(200, {"ok": True, "message": "已向 Emby 提交刷新任务。", "libraryId": library_id})

    def _handle_drive115_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        raw_config = payload.get("drive115Config") if isinstance(payload, dict) else {}
        try:
            result = self._drive115_service_from_store(raw_config if isinstance(raw_config, dict) else {}).test_cookie()
        except Exception as err:
            self._log_event(
                level="warning",
                module="drive115",
                action="drive115_test_failed",
                message="115 Cookie 测试失败。",
                detail={"error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(
            level="info",
            module="drive115",
            action="drive115_test_success",
            message="115 Cookie 测试成功。",
            status=200,
            detail={"userName": result.get("userName") or ""},
        )
        self._send_json(200, result)

    def _handle_drive115_parse(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        share_url = str(payload.get("shareUrl") or payload.get("url") or "").strip()
        receive_code = str(payload.get("receiveCode") or payload.get("password") or "").strip()
        try:
            result = self._drive115_service_from_store().parse_share(share_url=share_url, receive_code=receive_code)
        except Exception as err:
            self._log_event(
                level="warning",
                module="drive115",
                action="drive115_parse_failed",
                message="115 分享链接解析失败。",
                detail={"error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(
            level="info",
            module="drive115",
            action="drive115_parse_success",
            message="115 分享链接解析成功。",
            status=200,
            detail={"shareCode": result.get("shareCode"), "fileCount": result.get("fileCount"), "title": result.get("title")},
        )
        self._send_json(200, result)

    def _handle_drive115_transfer(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        share_code = str(payload.get("shareCode") or "").strip()
        if not share_code:
            share_url = str(payload.get("shareUrl") or payload.get("url") or "").strip()
            share_code = extract_115_share(share_url, str(payload.get("receiveCode") or "")).get("shareCode") or ""
        receive_code = str(payload.get("receiveCode") or "").strip()
        target_cid = str(payload.get("targetCid") or payload.get("cid") or "").strip()
        file_ids = payload.get("fileIds") if isinstance(payload.get("fileIds"), list) else []
        source_files = payload.get("sourceFiles") if isinstance(payload.get("sourceFiles"), list) else []
        try:
            result = self._drive115_service_from_store().transfer_share(
                share_code=share_code,
                receive_code=receive_code,
                target_cid=target_cid,
                file_ids=[str(item) for item in file_ids],
                source_files=[row for row in source_files if isinstance(row, dict)],
            )
        except Exception as err:
            self._log_event(
                level="error",
                module="drive115",
                action="drive115_transfer_failed",
                message="115 分享转存失败。",
                detail={"shareCode": share_code, "targetCid": target_cid, "error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        self._log_event(
            level="info",
            module="drive115",
            action="drive115_transfer_success",
            message="115 分享转存已提交。",
            status=200,
            detail={"shareCode": share_code, "targetCid": result.get("targetCid")},
        )
        self._send_json(200, result)

    def _cleanup_drive115_qrcode_sessions(self) -> None:
        now = time.time()
        with DRIVE115_QRCODE_LOCK:
            expired = [
                key
                for key, value in DRIVE115_QRCODE_SESSIONS.items()
                if now - float(value.get("createdAt") or 0) > 240 or value.get("stopped")
            ]
            for key in expired:
                DRIVE115_QRCODE_SESSIONS.pop(key, None)

    def _handle_drive115_qrcode_start(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        client = str(payload.get("client") or "qandroid").strip() or "qandroid"
        try:
            session = self._drive115_service_from_store().create_qrcode_session(client=client)
        except Exception as err:
            self._log_event(
                level="warning",
                module="drive115",
                action="drive115_qrcode_start_failed",
                message="115 扫码二维码生成失败。",
                detail={"client": client, "error": str(err)},
            )
            self._send_json(502, {"ok": False, "error": str(err)})
            return
        session_id = str(session.get("sessionId") or "").strip()
        with DRIVE115_QRCODE_LOCK:
            DRIVE115_QRCODE_SESSIONS[session_id] = {
                "uid": session.get("uid"),
                "time": session.get("time"),
                "sign": session.get("sign"),
                "client": session.get("client"),
                "clientLabel": session.get("clientLabel"),
                "imageUrl": session.get("imageUrl"),
                "createdAt": time.time(),
                "status": "waiting",
            }
        self._cleanup_drive115_qrcode_sessions()
        self._log_event(
            level="info",
            module="drive115",
            action="drive115_qrcode_started",
            message="115 扫码登录二维码已生成。",
            status=200,
            detail={"client": session.get("client")},
        )
        self._send_json(
            200,
            {
                "ok": True,
                "sessionId": session_id,
                "imageUrl": session.get("imageUrl"),
                "client": session.get("client"),
                "clientLabel": session.get("clientLabel"),
                "expiresIn": session.get("expiresIn") or 180,
                "clients": drive115_qrcode_clients(),
                "message": "二维码已生成，请用 115 App 扫码。",
            },
        )

    def _handle_drive115_qrcode_stop(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        session_id = str(payload.get("sessionId") or "").strip()
        with DRIVE115_QRCODE_LOCK:
            if session_id:
                DRIVE115_QRCODE_SESSIONS.pop(session_id, None)
        self._send_json(200, {"ok": True, "message": "已停止二维码轮询。"})

    def _handle_drive115_qrcode_status(self, query: str) -> None:
        params = urllib.parse.parse_qs(query or "")
        session_id = str((params.get("sessionId") or [""])[0] or "").strip()
        if not session_id:
            self._send_json(400, {"ok": False, "status": "failed", "error": "缺少二维码会话 ID。"})
            return
        with DRIVE115_QRCODE_LOCK:
            session = dict(DRIVE115_QRCODE_SESSIONS.get(session_id) or {})
        if not session:
            self._send_json(404, {"ok": False, "status": "expired", "error": "二维码会话已过期，请重新生成。"})
            return
        if time.time() - float(session.get("createdAt") or 0) > 180:
            with DRIVE115_QRCODE_LOCK:
                DRIVE115_QRCODE_SESSIONS.pop(session_id, None)
            self._send_json(410, {"ok": False, "status": "expired", "error": "二维码已过期，请重新生成。"})
            return
        try:
            service = self._drive115_service_from_store()
            status = service.check_qrcode_status(
                uid=str(session.get("uid") or ""),
                time_value=str(session.get("time") or ""),
                sign=str(session.get("sign") or ""),
            )
            if status.get("status") != "confirmed":
                self._send_json(200, status)
                return
            login_result = service.login_qrcode(
                uid=str(session.get("uid") or ""),
                client=str(session.get("client") or "qandroid"),
            )
            cookie = str(login_result.get("cookie") or "").strip()
            if not cookie:
                raise RuntimeError("115 登录成功但未返回 Cookie。")
            with STORE_LOCK:
                store = _read_store_unlocked()
                current = _normalize_drive115_config(store.get("drive115Config"))
                current["enabled"] = True
                current["cookie"] = cookie
                current["updatedAt"] = datetime.utcnow().isoformat(timespec="seconds") + "Z"
                store["drive115Config"] = current
                _write_store_unlocked(store)
                saved = _apply_drive115_env_overrides(store.get("drive115Config"))
            with DRIVE115_QRCODE_LOCK:
                DRIVE115_QRCODE_SESSIONS.pop(session_id, None)
            if TELEGRAM_COMMAND_SERVICE is not None:
                TELEGRAM_COMMAND_SERVICE.wakeup()
            self._log_event(
                level="info",
                module="drive115",
                action="drive115_qrcode_login_success",
                message="115 扫码登录成功，Cookie 已保存。",
                status=200,
                detail={"client": session.get("client")},
            )
            self._send_json(
                200,
                {
                    "ok": True,
                    "status": "success",
                    "message": "扫码登录成功，Cookie 已自动保存。",
                    "drive115Config": admin_drive115_config(saved),
                },
            )
        except Exception as err:
            self._log_event(
                level="warning",
                module="drive115",
                action="drive115_qrcode_status_failed",
                message="115 扫码状态查询失败。",
                detail={"sessionId": session_id, "error": str(err)},
            )
            self._send_json(502, {"ok": False, "status": "failed", "error": str(err)})

    def _save_hdhive_runtime_config(self, config: dict[str, Any]) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            stored = _normalize_hdhive_config(config)
            for field in _env_managed_hdhive_fields():
                stored[field] = _normalize_hdhive_config(store.get("hdhiveConfig")).get(field)
            store["hdhiveConfig"] = stored
            _write_store_unlocked(store)

    def _hdhive_service_from_store(self) -> HDHiveService:
        with STORE_LOCK:
            store = _read_store_unlocked()
            config = _apply_hdhive_env_overrides(store.get("hdhiveConfig"))
        return HDHiveService(config, save_config=self._save_hdhive_runtime_config)

    def _handle_hdhive_config_get(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            config = _apply_hdhive_env_overrides(store.get("hdhiveConfig"))
        payload = public_hdhive_config(config)
        payload["callbackUri"] = str(config.get("redirectUri") or "").strip() or f"{self._resolve_public_origin()}/api/hdhive/oauth/callback"
        self._send_json(200, {"ok": True, "hdhiveConfig": payload, "envControlledFields": _env_controlled_fields_payload()})

    def _handle_hdhive_config_save(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        incoming = payload.get("hdhiveConfig") if isinstance(payload, dict) else payload
        if not isinstance(incoming, dict):
            self._send_json(400, {"ok": False, "error": "影巢配置必须是对象"})
            return
        with STORE_LOCK:
            store = _read_store_unlocked()
            current = _normalize_hdhive_config(store.get("hdhiveConfig"))
            saved = merge_hdhive_config_for_save(current, incoming)
            broker_changed = (
                str(saved.get("authMode") or "") != str(current.get("authMode") or "")
                or str(saved.get("brokerUrl") or "") != str(current.get("brokerUrl") or "")
            )
            if broker_changed:
                for field in ("installationId", "installationSecret", "oauthSessionId"):
                    saved[field] = ""
                for field in ("oauthSessionExpiresAt",):
                    saved[field] = 0
                saved["user"] = {}
                saved["lastCheckin"] = {}
            if (
                str(saved.get("clientId") or "") != str(current.get("clientId") or "")
                or str(saved.get("appSecret") or "") != str(current.get("appSecret") or "")
                or str(saved.get("redirectUri") or "") != str(current.get("redirectUri") or "")
            ):
                for field in ("accessToken", "refreshToken", "accessExpiresAt", "refreshExpiresAt", "user"):
                    saved[field] = {} if field == "user" else 0 if field.endswith("At") else ""
            for field in _env_managed_hdhive_fields():
                saved[field] = current.get(field)
            store["hdhiveConfig"] = _normalize_hdhive_config(saved)
            _write_store_unlocked(store)
            effective = _apply_hdhive_env_overrides(store["hdhiveConfig"])
        if TELEGRAM_COMMAND_SERVICE is not None:
            TELEGRAM_COMMAND_SERVICE.wakeup()
        if str(effective.get("authMode") or "") == "broker" and effective.get("user"):
            try:
                HDHiveService(effective, save_config=self._save_hdhive_runtime_config).update_broker_preferences()
            except HDHiveError as err:
                self._log_event(level="warning", module="hdhive", action="hdhive_preferences_sync_failed", message="影巢签到设置同步失败。", detail={"code": err.code, "error": str(err)})
        self._log_event(
            level="info",
            module="hdhive",
            action="hdhive_config_saved",
            message="影巢 OpenAPI 配置已保存。",
            status=200,
            detail={"enabled": bool(effective.get("enabled")), "clientIdConfigured": bool(effective.get("clientId"))},
        )
        result = public_hdhive_config(effective)
        result["callbackUri"] = str(effective.get("redirectUri") or "").strip() or f"{self._resolve_public_origin()}/api/hdhive/oauth/callback"
        self._send_json(200, {"ok": True, "hdhiveConfig": result, "envControlledFields": _env_controlled_fields_payload()})

    def _handle_hdhive_test(self) -> None:
        try:
            service = self._hdhive_service_from_store()
            app = service.ping()
            has_authorization = bool(service.config.get("user")) if service.is_broker else bool(service.config.get("accessToken") or service.config.get("refreshToken"))
            user = service.me() if has_authorization else {}
            self._send_json(200, {"ok": True, "status": "connected", "app": app, "user": user})
        except HDHiveError as err:
            self._log_event(level="warning", module="hdhive", action="hdhive_test_failed", message="影巢连接测试失败。", detail={"code": err.code, "error": str(err)})
            self._send_json(err.status if 400 <= err.status < 500 else 502, {"ok": False, "code": err.code, "error": str(err), "retryAfter": err.retry_after})

    def _handle_hdhive_oauth_start(self) -> None:
        try:
            service = self._hdhive_service_from_store()
            if service.is_broker:
                session = service.create_broker_oauth_session()
                self._send_json(200, {"ok": True, "authorizeUrl": session.get("authorizeUrl"), "sessionId": session.get("sessionId"), "expiresAt": session.get("expiresAt"), "mode": "broker"})
                return
            redirect_uri = str(service.config.get("redirectUri") or "").strip() or f"{self._resolve_public_origin()}/api/hdhive/oauth/callback"
            state = secrets.token_urlsafe(32)
            with HDHIVE_OAUTH_LOCK:
                now = time.time()
                HDHIVE_OAUTH_STATES.clear()
                HDHIVE_OAUTH_STATES[state] = {"createdAt": now, "redirectUri": redirect_uri}
            authorize_url = service.build_authorize_url(state=state, redirect_uri=redirect_uri)
            self._send_json(200, {"ok": True, "authorizeUrl": authorize_url, "redirectUri": redirect_uri})
        except HDHiveError as err:
            self._send_json(400, {"ok": False, "code": err.code, "error": str(err)})

    def _handle_hdhive_oauth_status(self, query: str) -> None:
        params = urllib.parse.parse_qs(query)
        session_id = str((params.get("sessionId") or [""])[0]).strip()
        try:
            service = self._hdhive_service_from_store()
            if not service.is_broker:
                self._send_json(200, {"ok": True, "status": "authorized" if service.config.get("accessToken") else "idle", "mode": "direct"})
                return
            result = service.broker_oauth_status(session_id)
            self._send_json(200, {"ok": True, **result, "mode": "broker"})
        except HDHiveError as err:
            self._send_json(err.status if 400 <= err.status < 500 else 502, {"ok": False, "code": err.code, "error": str(err)})

    def _handle_hdhive_oauth_callback(self, query: str) -> None:
        params = urllib.parse.parse_qs(query)
        state = str((params.get("state") or [""])[0]).strip()
        code = str((params.get("code") or [""])[0]).strip()
        error = str((params.get("error_description") or params.get("error") or [""])[0]).strip()
        with HDHIVE_OAUTH_LOCK:
            session = HDHIVE_OAUTH_STATES.pop(state, None) if state else None
        if not session or time.time() - float(session.get("createdAt") or 0) > 600:
            self._send_json(400, {"ok": False, "error": "影巢授权 state 无效或已过期，请重新授权。"})
            return
        if error or not code:
            self._send_json(400, {"ok": False, "error": error or "影巢未返回授权码。"})
            return
        try:
            service = self._hdhive_service_from_store()
            service.exchange_code(code=code, redirect_uri=str(session.get("redirectUri") or ""))
            user = service.me()
            self._log_event(level="info", module="hdhive", action="hdhive_oauth_success", message="影巢账号授权成功。", status=200, detail={"userId": str(user.get("id") or ""), "level": str(user.get("level") or "")})
        except HDHiveError as err:
            self._log_event(level="error", module="hdhive", action="hdhive_oauth_failed", message="影巢账号授权失败。", detail={"code": err.code, "error": str(err)})
            self._send_json(err.status if 400 <= err.status < 500 else 502, {"ok": False, "code": err.code, "error": str(err)})
            return
        self.send_response(302)
        self.send_header("Location", "/?hdhive=authorized")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _handle_hdhive_disconnect(self) -> None:
        try:
            service = self._hdhive_service_from_store()
            service.disconnect()
            self._log_event(level="info", module="hdhive", action="hdhive_disconnected", message="影巢账号授权已解除。", status=200, detail={"mode": "broker" if service.is_broker else "direct"})
            self._send_json(200, {"ok": True, "message": "影巢账号授权已解除。"})
        except HDHiveError as err:
            self._send_json(err.status if 400 <= err.status < 500 else 502, {"ok": False, "code": err.code, "error": str(err)})

    def _handle_hdhive_checkin(self) -> None:
        try:
            service = self._hdhive_service_from_store()
            result = service.checkin()
            user = service.me()
            self._log_event(level="info", module="hdhive", action="hdhive_checkin", message="影巢普通签到已执行。", status=200, detail={"checkedIn": bool(result.get("checked_in")), "points": result.get("points")})
            self._send_json(200, {"ok": True, "result": result, "user": user})
        except HDHiveError as err:
            self._log_event(level="warning", module="hdhive", action="hdhive_checkin_failed", message="影巢签到失败。", detail={"code": err.code, "error": str(err)})
            self._send_json(err.status if 400 <= err.status < 500 else 502, {"ok": False, "code": err.code, "error": str(err)})

    def _hdhive_tmdb_fetcher(self, path: str) -> dict[str, Any] | list[Any] | None:
        with STORE_LOCK:
            config = _apply_emby_env_overrides(_read_store_unlocked().get("embyConfig"))
        token = str(config.get("tmdbToken") or "").strip()
        if not bool(config.get("tmdbEnabled")) or not token:
            raise RuntimeError("请先在系统设置中启用并保存 TMDB Token。")
        request = urllib.request.Request(
            f"https://api.themoviedb.org/3{path}",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            method="GET",
        )
        with _urlopen_global(request, timeout=20) as response:
            return json.loads(response.read().decode("utf-8", errors="replace"))

    def _resolve_hdhive_identity(self, query: str, media_type: str = "", tmdb_id: str = "") -> dict[str, Any]:
        if str(tmdb_id or "").strip():
            normalized_type = "series" if str(media_type).lower() in {"tv", "series"} else "movie"
            return {"title": str(query or "").strip(), "type": normalized_type, "tmdbId": str(tmdb_id).strip(), "year": ""}
        with STORE_LOCK:
            config = _apply_emby_env_overrides(_read_store_unlocked().get("embyConfig"))
        service = MediaIdentityService(
            emby_fetcher=lambda _path: None,
            tmdb_fetcher=self._hdhive_tmdb_fetcher,
            language=str(config.get("tmdbLanguage") or "zh-CN"),
            region=str(config.get("tmdbRegion") or "CN"),
        )
        candidates = service.search_media(str(query or "").strip(), media_type=str(media_type or ""))
        if not candidates:
            raise RuntimeError(f"TMDB 没有找到《{str(query or '').strip()}》。")
        return candidates[0]

    @staticmethod
    def _public_hdhive_resource(row: Any) -> dict[str, Any]:
        source = row if isinstance(row, dict) else {}
        pan_type = str(source.get("pan_type") or source.get("website") or "").strip()
        return {
            "slug": str(source.get("slug") or "").strip(),
            "title": str(source.get("title") or "").strip(),
            "panType": pan_type,
            "shareSize": str(source.get("share_size") or "").strip(),
            "resolution": source.get("video_resolution") or [],
            "source": source.get("source") or [],
            "subtitleLanguage": source.get("subtitle_language") or [],
            "subtitleType": source.get("subtitle_type") or [],
            "unlockPoints": int(source.get("unlock_points") or 0),
            "isUnlocked": bool(source.get("is_unlocked")),
            "publisher": str((source.get("user") or {}).get("username") or "") if isinstance(source.get("user"), dict) else "",
            "is115": "115" in pan_type.lower(),
        }

    def _handle_hdhive_search(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        query = str(payload.get("query") or payload.get("keyword") or "").strip()
        try:
            identity = self._resolve_hdhive_identity(query, str(payload.get("mediaType") or ""), str(payload.get("tmdbId") or ""))
            service = self._hdhive_service_from_store()
            if not service.config.get("enabled"):
                raise HDHiveError("影巢搜索尚未启用。")
            result = service.search_resources(media_type=str(identity.get("type") or ""), tmdb_id=str(identity.get("tmdbId") or ""))
            resources = [self._public_hdhive_resource(row) for row in result.get("items") or []]
            resources = [row for row in resources if row.get("slug")]
            user = service.me()
            self._log_event(level="info", module="hdhive", action="hdhive_search_success", message="影巢资源搜索完成。", status=200, detail={"tmdbId": identity.get("tmdbId"), "mediaType": identity.get("type"), "resultCount": len(resources)})
            self._send_json(200, {"ok": True, "identity": identity, "resources": resources, "meta": result.get("meta") or {}, "user": public_hdhive_config({**service.config, "user": user}).get("user")})
        except (HDHiveError, RuntimeError, urllib.error.URLError, urllib.error.HTTPError) as err:
            code = err.code if isinstance(err, HDHiveError) else ""
            status = err.status if isinstance(err, HDHiveError) else 0
            self._log_event(level="warning", module="hdhive", action="hdhive_search_failed", message="影巢资源搜索失败。", detail={"code": code, "error": str(err)})
            self._send_json(status if 400 <= status < 500 else 502, {"ok": False, "code": code, "error": str(err), "retryAfter": err.retry_after if isinstance(err, HDHiveError) else 0})

    def _handle_hdhive_transfer(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return
        slug = str(payload.get("slug") or "").strip()
        target_cid = str(payload.get("targetCid") or "").strip()
        if not slug:
            self._send_json(400, {"ok": False, "error": "缺少影巢资源 slug。"})
            return
        try:
            service = self._hdhive_service_from_store()
            unlocked = service.unlock(slug)
            full_url = str(unlocked.get("full_url") or unlocked.get("url") or "").strip()
            access_code = str(unlocked.get("access_code") or "").strip()
            share = extract_115_share(full_url, access_code)
            if not share.get("shareCode"):
                raise RuntimeError("该影巢资源不是可识别的 115 分享链接，无法转存。")
            parsed = self._drive115_service_from_store().parse_share(share_url=full_url, receive_code=access_code)
            parsed_files = parsed.get("files") if isinstance(parsed.get("files"), list) else []
            transfer = self._drive115_service_from_store().transfer_share(
                share_code=str(parsed.get("shareCode") or share.get("shareCode") or ""),
                receive_code=str(parsed.get("receiveCode") or access_code),
                target_cid=target_cid,
                file_ids=[str(row.get("id") or "").strip() for row in parsed_files if isinstance(row, dict) and str(row.get("id") or "").strip()],
                source_files=parsed_files,
            )
            self._log_event(level="info", module="hdhive", action="hdhive_transfer_success", message="影巢资源已解锁并提交 115 转存。", status=200, detail={"slug": slug, "targetCid": transfer.get("targetCid"), "alreadyOwned": bool(unlocked.get("already_owned"))})
            transfer_status = str(transfer.get("status") or "submitted")
            message = "目标目录已存在相同资源。" if transfer_status == "exists" else "影巢资源已解锁并提交 115 转存。"
            self._send_json(200, {"ok": True, "message": message, "status": transfer_status, "targetCid": transfer.get("targetCid"), "alreadyOwned": bool(unlocked.get("already_owned"))})
        except (HDHiveError, RuntimeError) as err:
            code = err.code if isinstance(err, HDHiveError) else ""
            status = err.status if isinstance(err, HDHiveError) else 0
            self._log_event(level="error", module="hdhive", action="hdhive_transfer_failed", message="影巢资源解锁或 115 转存失败。", detail={"slug": slug, "code": code, "error": str(err)})
            self._send_json(status if 400 <= status < 500 else 502, {"ok": False, "code": code, "error": str(err), "retryAfter": err.retry_after if isinstance(err, HDHiveError) else 0})

    def _first_forwarded_value(self, header_name: str) -> str:
        raw = str(self.headers.get(header_name) or "").strip()
        if not raw:
            return ""
        return raw.split(",")[0].strip()

    def _resolve_manual_public_origin(self) -> tuple[str, str]:
        for env_name in PUBLIC_BASE_ENV_NAMES:
            raw = str(os.environ.get(env_name) or "").strip()
            origin = _parse_origin_from_url(raw)
            if origin:
                return origin, env_name
        return "", ""

    def _resolve_public_origin(self) -> str:
        manual_origin, _ = self._resolve_manual_public_origin()
        if manual_origin:
            return manual_origin

        forwarded_proto = self._first_forwarded_value("X-Forwarded-Proto").lower()
        scheme = forwarded_proto if forwarded_proto in {"http", "https"} else "http"

        candidates: list[str] = []

        forwarded_host = self._first_forwarded_value("X-Forwarded-Host")
        host = forwarded_host or self._first_forwarded_value("Host")
        if host:
            if host.lower().startswith("http://") or host.lower().startswith("https://"):
                origin_from_host = _parse_origin_from_url(host)
                if origin_from_host:
                    candidates.append(origin_from_host)
            else:
                host_netloc = urllib.parse.urlsplit(f"//{host}").netloc if host else ""
                if host_netloc:
                    candidates.append(f"{scheme}://{host_netloc}".rstrip("/"))

        origin_header = _parse_origin_from_url(self._first_forwarded_value("Origin"))
        if origin_header:
            candidates.append(origin_header)

        referer_origin = _parse_origin_from_url(self._first_forwarded_value("Referer"))
        if referer_origin:
            candidates.append(referer_origin)

        candidates.extend(_guess_public_origins_from_store())

        server_host = str(getattr(self.server, "server_name", "") or "").strip() or "127.0.0.1"
        server_port = int(getattr(self.server, "server_port", 8080) or 8080)
        if server_host in {"0.0.0.0", "::"}:
            server_host = "127.0.0.1"
        candidates.append(f"{scheme}://{server_host}:{server_port}")

        for candidate in candidates:
            if not _is_local_or_private_host(_extract_host_from_origin(candidate)):
                return candidate.rstrip("/")

        return (candidates[0] if candidates else "http://127.0.0.1:8080").rstrip("/")

    def _handle_bot_webhook_url_get(self) -> None:
        token = str(os.environ.get("BOT_WEBHOOK_TOKEN") or DEFAULT_WEBHOOK_TOKEN).strip() or DEFAULT_WEBHOOK_TOKEN
        base_url = self._resolve_public_origin()
        _, env_name = self._resolve_manual_public_origin()
        encoded_token = urllib.parse.quote(token, safe="")
        webhook_url = f"{base_url}/api/v1/webhook?token={encoded_token}"
        source = f"env:{env_name}" if env_name else "auto-detected"
        self._send_json(200, {"ok": True, "webhookUrl": webhook_url, "source": source, "preferredEnv": PUBLIC_BASE_ENV_NAMES[0]})

    def _handle_bot_webhook_status_get(self) -> None:
        payload = {"ok": True}
        payload.update(_build_webhook_status_payload())
        self._send_json(200, payload)

    def _handle_emby_webhook_probe_get(self, raw_query: str) -> None:
        params = urllib.parse.parse_qs(raw_query or "")
        token = str((params.get("token") or [""])[0]).strip()
        expected = str(os.environ.get("BOT_WEBHOOK_TOKEN") or DEFAULT_WEBHOOK_TOKEN).strip() or DEFAULT_WEBHOOK_TOKEN
        if token != expected:
            self._send_json(
                403,
                {
                    "ok": False,
                    "error": "Webhook token 无效",
                    "expectedPath": "/api/v1/webhook?token=***",
                },
            )
            return
        self._send_json(
            200,
            {
                "ok": True,
                "message": "VistaMirror Emby webhook endpoint is ready.",
                "acceptedMethods": ["GET", "POST"],
                "acceptedContentTypes": [
                    "application/json",
                    "application/x-www-form-urlencoded",
                    "multipart/form-data",
                ],
                "samplePayload": {
                    "Event": "PlaybackStart",
                    "ItemId": "123456",
                    "UserName": "demo",
                    "NotificationType": "PlaybackStart",
                },
            },
        )

    def _record_webhook_status(self, *, event_type: str, result: str, detail: str = "") -> None:
        _set_last_webhook_processed(event_type=event_type, result=result, detail=detail)
        level = "error" if "error" in result or result in {"token_invalid", "invalid_payload"} else "info"
        if result.endswith("_disabled") or result.endswith("_skipped") or result in {"telegram_not_configured", "unsupported_event"}:
            level = "warning"
        self._log_event(
            level=level,
            module="webhook",
            action=str(result or "processed"),
            message=f"Webhook {event_type or 'unknown'}：{detail or result}",
            status=200 if level != "error" else "",
            detail={"eventType": event_type, "result": result, "detail": detail},
        )

    def _mark_webhook_received(self, event_type: str = "") -> None:
        _mark_webhook_received(event_type)

    def _build_telegram_opener(self) -> urllib.request.OpenerDirector:
        # deprecated: keep for compatibility
        return urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _telegram_api_request(self, *, token: str, method: str, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            return TELEGRAM_SENDER.api_request(token=token, method=method, payload=payload)
        except Exception as err:
            raise RuntimeError(str(err)) from None

    def _send_telegram_text(self, *, token: str, chat_id: str, text: str) -> None:
        TELEGRAM_SENDER.send_text(token=token, chat_id=str(chat_id), text=str(text))

    def _send_telegram_photo(
        self,
        *,
        token: str,
        chat_id: str,
        photo_url: str,
        caption: str,
        button_text: str = "",
        button_url: str = "",
    ) -> None:
        TELEGRAM_SENDER.send_photo(
            token=token,
            chat_id=str(chat_id),
            photo_url=str(photo_url).strip(),
            caption=str(caption or ""),
            button_text=str(button_text or ""),
            button_url=str(button_url or ""),
        )

    def _get_payload_str(self, payload: dict[str, Any], *path: str) -> str:
        current: Any = payload
        for key in path:
            if not isinstance(current, dict):
                return ""
            current = current.get(key)
        if current is None:
            return ""
        return str(current).strip()

    def _classify_webhook_type(self, payload: dict[str, Any]) -> tuple[str, str]:
        event_name = ""
        event_sources: list[str] = []
        event_marker_keys = (
            ("Event",),
            ("event",),
            ("NotificationType",),
            ("notificationType",),
            ("MessageType",),
            ("messageType",),
            ("EventId",),
            ("eventId",),
            ("Action",),
            ("action",),
            ("PlaybackState",),
            ("playbackState",),
            ("Message",),
            ("message",),
        )
        for keys in (
            ("Event",),
            ("event",),
            ("NotificationType",),
            ("notificationType",),
            ("Type",),
            ("type",),
            ("Name",),
            ("name",),
        ):
            value = self._get_payload_str(payload, *keys)
            if value:
                event_sources.append(value.lower())
                if not event_name and keys in event_marker_keys:
                    event_name = value
        if not event_sources:
            for keys in event_marker_keys:
                value = self._get_payload_str(payload, *keys)
                if value:
                    event_sources.append(value.lower())
                    if not event_name:
                        event_name = value

        combined = " ".join(event_sources)
        if any(keyword in combined for keyword in PLAYBACK_EVENT_KEYWORDS):
            return "playback", event_name
        if any(keyword in combined for keyword in LIBRARY_EVENT_KEYWORDS):
            return "library", event_name
        return "other", event_name

    def _to_seconds_from_ticks(self, raw: Any) -> int:
        try:
            ticks = int(raw or 0)
        except (TypeError, ValueError):
            return 0
        if ticks <= 0:
            return 0
        return ticks // 10000000

    def _format_hms(self, total_seconds: int) -> str:
        safe = max(0, int(total_seconds or 0))
        hours = safe // 3600
        minutes = (safe % 3600) // 60
        seconds = safe % 60
        if hours > 0:
            return f"{hours:02d}:{minutes:02d}:{seconds:02d}"
        return f"{minutes:02d}:{seconds:02d}"

    def _format_hms_full(self, total_seconds: int) -> str:
        safe = max(0, int(total_seconds or 0))
        hours = safe // 3600
        minutes = (safe % 3600) // 60
        seconds = safe % 60
        return f"{hours:02d}:{minutes:02d}:{seconds:02d}"

    def _safe_float(self, raw: Any) -> float | None:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return None
        if value != value:
            return None
        return value

    def _shorten(self, text: str, *, limit: int = 160) -> str:
        clean = str(text or "").strip()
        if not clean:
            return ""
        if len(clean) <= limit:
            return clean
        return clean[: max(8, limit - 1)].rstrip() + "…"

    def _pick_first_value(self, payload: dict[str, Any], paths: list[tuple[str, ...]]) -> str:
        for keys in paths:
            candidate = self._get_payload_str(payload, *keys)
            if candidate:
                return candidate
        return ""

    def _pick_first_int(self, payload: dict[str, Any], paths: list[tuple[str, ...]]) -> int | None:
        for keys in paths:
            candidate = self._get_payload_str(payload, *keys)
            if candidate in (None, ""):
                continue
            try:
                return int(candidate)
            except (TypeError, ValueError):
                continue
        return None

    def _normalize_remote_ip(self, raw: str) -> str:
        value = str(raw or "").strip()
        if not value:
            return ""
        if value.startswith("[") and "]:" in value:
            return value[1 : value.find("]")]
        if value.count(":") == 1 and "." in value:
            host, _, _ = value.partition(":")
            return host.strip()
        return value

    def _infer_geo_suffix(self, payload: dict[str, Any]) -> str:
        geo = self._pick_first_value(
            payload,
            [
                ("Geo",),
                ("geo",),
                ("IpLocation",),
                ("ipLocation",),
                ("Location",),
                ("location",),
                ("Area",),
                ("area",),
                ("Address",),
                ("address",),
            ],
        )
        return re.sub(r"\s+", " ", str(geo or "").strip())

    def _compose_ip_display(self, payload: dict[str, Any]) -> str:
        ip_raw = self._pick_first_value(
            payload,
            [("RemoteEndPoint",), ("remoteEndPoint",), ("IpAddress",), ("ipAddress",), ("Session", "RemoteEndPoint"), ("session", "remoteEndPoint")],
        )
        ip_only = self._normalize_remote_ip(ip_raw)
        if not ip_only:
            return ""
        geo_suffix = self._infer_geo_suffix(payload)
        if geo_suffix and geo_suffix not in ip_only:
            return f"{ip_only} {geo_suffix}"
        return ip_only

    def _format_episode_tag(self, payload: dict[str, Any], item_detail: dict[str, Any]) -> str:
        season = self._pick_first_int(
            payload,
            [
                ("ParentIndexNumber",),
                ("parentIndexNumber",),
                ("NowPlayingItem", "ParentIndexNumber"),
                ("nowPlayingItem", "parentIndexNumber"),
                ("Item", "ParentIndexNumber"),
                ("item", "parentIndexNumber"),
            ],
        )
        if season is None:
            try:
                season = int(item_detail.get("ParentIndexNumber"))
            except (TypeError, ValueError):
                season = None

        episode = self._pick_first_int(
            payload,
            [
                ("IndexNumber",),
                ("indexNumber",),
                ("NowPlayingItem", "IndexNumber"),
                ("nowPlayingItem", "indexNumber"),
                ("Item", "IndexNumber"),
                ("item", "indexNumber"),
            ],
        )
        if episode is None:
            try:
                episode = int(item_detail.get("IndexNumber"))
            except (TypeError, ValueError):
                episode = None

        if season and episode:
            return f"S{season:02d}E{episode:02d}"
        if season:
            return f"S{season:02d}"
        if episode:
            return f"E{episode:02d}"
        return ""

    def _event_display_time(self, payload: dict[str, Any]) -> str:
        raw = self._pick_first_value(payload, [("Date",), ("date",), ("EventTime",), ("eventTime",), ("Timestamp",), ("timestamp",)])
        if raw:
            text = str(raw).strip()
            try:
                parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
                return parsed.astimezone().strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                pass
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    def _detect_playback_action(self, payload: dict[str, Any], event_name: str) -> str:
        return detect_playback_action(payload, event_name)

    def _extract_item_id(self, payload: dict[str, Any]) -> str:
        return self._pick_first_value(
            payload,
            [
                ("NowPlayingItem", "Id"),
                ("nowPlayingItem", "id"),
                ("Session", "NowPlayingItem", "Id"),
                ("session", "nowPlayingItem", "id"),
                ("Item", "Id"),
                ("item", "id"),
                ("ItemId",),
                ("itemId",),
            ],
        )

    def _extract_session_id(self, payload: dict[str, Any]) -> str:
        return self._pick_first_value(
            payload,
            [
                ("SessionId",),
                ("sessionId",),
                ("Session", "Id"),
                ("session", "id"),
            ],
        )

    def _resolve_emby_api_base(self, emby_config: dict[str, Any]) -> str:
        public_web = str(os.environ.get("EMBY_PUBLIC_WEB_URL") or "").strip().rstrip("/")
        if public_web:
            if public_web.lower().endswith("/emby"):
                return public_web
            return f"{public_web}/emby"

        server_url = str(emby_config.get("serverUrl") or "").strip().rstrip("/")
        if not server_url:
            return ""
        if server_url.lower().endswith("/emby"):
            return server_url
        return f"{server_url}/emby"

    def _resolve_emby_web_base(self, emby_config: dict[str, Any]) -> str:
        public_web = str(os.environ.get("EMBY_PUBLIC_WEB_URL") or "").strip().rstrip("/")
        if public_web:
            return public_web
        server_url = str(emby_config.get("serverUrl") or "").strip().rstrip("/")
        if server_url.lower().endswith("/emby"):
            return server_url[:-5].rstrip("/")
        return server_url

    def _fetch_emby_item_detail(self, *, emby_config: dict[str, Any], item_id: str) -> dict[str, Any]:
        safe_item_id = str(item_id or "").strip()
        if not safe_item_id:
            return {}
        api_base = self._resolve_emby_api_base(emby_config)
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not api_base or not api_key:
            return {}

        fields = ",".join(
            [
                "Overview",
                "CommunityRating",
                "Type",
                "RunTimeTicks",
                "Genres",
                "SeriesName",
                "SeriesId",
                "SeasonId",
                "ParentId",
                "ParentIndexNumber",
                "IndexNumber",
                "ProductionYear",
                "PremiereDate",
                "DateCreated",
                "People",
                "Studios",
                "MediaSources",
                "MediaStreams",
                "ChildCount",
                "RecursiveItemCount",
                "PrimaryImageItemId",
                "ImageTags",
                "SeriesPrimaryImageTag",
                "ParentPrimaryImageTag",
                "Container",
                "Path",
            ]
        )
        encoded_item_id = urllib.parse.quote(safe_item_id, safe="")
        query = urllib.parse.urlencode({"Fields": fields})
        path = f"/Items/{encoded_item_id}?{query}"
        try:
            detail = self._emby_request(base_url=api_base, api_key=api_key, path=path, method="GET")
        except Exception:
            return {}
        return detail if isinstance(detail, dict) else {}

    def _fetch_emby_session_detail(self, *, emby_config: dict[str, Any], session_id: str) -> dict[str, Any]:
        safe_session_id = str(session_id or "").strip()
        if not safe_session_id:
            return {}
        api_base = self._resolve_emby_api_base(emby_config)
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not api_base or not api_key:
            return {}
        try:
            result = self._emby_request(base_url=api_base, api_key=api_key, path="/Sessions", method="GET")
        except Exception:
            return {}
        rows = result if isinstance(result, list) else []
        for row in rows:
            if not isinstance(row, dict):
                continue
            if str(row.get("Id") or "").strip() == safe_session_id:
                return row
        return {}

    def _build_emby_item_urls(self, *, emby_config: dict[str, Any], item_id: str) -> tuple[str, str]:
        safe_item_id = str(item_id or "").strip()
        if not safe_item_id:
            return "", ""
        api_base = self._resolve_emby_api_base(emby_config)
        web_base = self._resolve_emby_web_base(emby_config)
        api_key = str(emby_config.get("apiKey") or "").strip()

        poster_url = ""
        if api_base:
            encoded_item_id = urllib.parse.quote(safe_item_id, safe="")
            params = {"maxWidth": "1100", "quality": "90"}
            if api_key:
                params["api_key"] = api_key
            poster_url = f"{api_base}/Items/{encoded_item_id}/Images/Primary?{urllib.parse.urlencode(params)}"

        detail_url = ""
        if web_base:
            encoded_item_id = urllib.parse.quote(safe_item_id, safe="")
            detail_url = f"{web_base}/web/index.html#!/item?id={encoded_item_id}"

        return poster_url, detail_url

    def _build_emby_primary_image_url_for_config(self, *, emby_config: dict[str, Any], item_id: str, image_tag: str = "") -> str:
        safe_item_id = str(item_id or "").strip()
        if not safe_item_id:
            return ""
        api_base = self._resolve_emby_api_base(emby_config)
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not api_base:
            return ""
        params = {"maxWidth": "1100", "quality": "90"}
        if api_key:
            params["api_key"] = api_key
        safe_tag = str(image_tag or "").strip()
        if safe_tag:
            params["tag"] = safe_tag
        return f"{api_base.rstrip('/')}/Items/{urllib.parse.quote(safe_item_id, safe='')}/Images/Primary?{urllib.parse.urlencode(params)}"

    def _handle_annual_ranking(self, query: str) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))

        api_base = self._resolve_emby_api_base(emby_config)
        api_key = str(emby_config.get("apiKey") or "").strip()
        if not api_base or not api_key:
            self._send_json(400, {"ok": False, "error": "未配置 Emby 连接", "code": "emby_config_missing"})
            return

        options = self._parse_annual_ranking_query(query)
        cache_key = self._build_annual_ranking_cache_key(emby_config=emby_config, options=options)
        if not options["forceRefresh"]:
            cached = _annual_cache_get(cache_key)
            if cached:
                self._send_json(200, cached)
                return

        try:
            payload = self._build_annual_ranking_payload(
                api_base=api_base,
                api_key=api_key,
                options=options,
            )
        except urllib.error.HTTPError as err:
            detail = err.read().decode("utf-8", errors="replace")[:300]
            self._send_json(
                502,
                {
                    "ok": False,
                    "error": "读取 Emby 排行榜数据失败",
                    "code": "emby_ranking_failed",
                    "status": err.code,
                    "detail": detail,
                },
            )
            return
        except Exception as err:
            self._send_json(
                502,
                {
                    "ok": False,
                    "error": "生成排行榜失败",
                    "code": "ranking_build_failed",
                    "detail": str(err)[:300],
                },
            )
            return

        _annual_cache_set(cache_key, payload, int(options["ttlSeconds"]))
        self._send_json(200, payload)

    def _parse_annual_ranking_query(self, query: str) -> dict[str, Any]:
        params = urllib.parse.parse_qs(query or "", keep_blank_values=True)

        def first(name: str, default: str = "") -> str:
            rows = params.get(name)
            return str(rows[0] if rows else default).strip()

        category = first("category", "global")
        if category not in {"global", "movie", "series"}:
            category = "global"
        sort_by = first("sortBy", "playCount")
        if sort_by not in {"playCount", "duration"}:
            sort_by = "playCount"
        scope = first("scope", "all") or "all"
        period = first("period", "all")
        if period not in {"all", "7d", "30d", "year"}:
            period = "all"
        try:
            limit = int(first("limit", "50") or "50")
        except Exception:
            limit = 50
        limit = max(1, min(80, limit))
        try:
            ttl_seconds = int(first("ttlSeconds", str(ANNUAL_RANKING_CACHE_TTL_SECONDS)) or ANNUAL_RANKING_CACHE_TTL_SECONDS)
        except Exception:
            ttl_seconds = ANNUAL_RANKING_CACHE_TTL_SECONDS
        ttl_seconds = max(60, min(300, ttl_seconds))
        force_refresh = first("refresh") in {"1", "true", "yes"} or first("force") in {"1", "true", "yes"}
        return {
            "category": category,
            "sortBy": sort_by,
            "scope": scope,
            "limit": limit,
            "ttlSeconds": ttl_seconds,
            "forceRefresh": force_refresh,
            "period": period,
        }

    def _build_annual_ranking_cache_key(self, *, emby_config: dict[str, Any], options: dict[str, Any]) -> str:
        server_url = str(emby_config.get("serverUrl") or "").strip().rstrip("/").lower()
        raw = json.dumps(
            {
                "version": 6,
                "server": server_url,
                "period": options.get("period", "all"),
                "category": options.get("category"),
                "sortBy": options.get("sortBy"),
                "scope": options.get("scope"),
                "limit": options.get("limit"),
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _build_annual_ranking_payload(self, *, api_base: str, api_key: str, options: dict[str, Any]) -> dict[str, Any]:
        logs = self._fetch_annual_activity_logs(api_base=api_base, api_key=api_key, max_count=2000, chunk=200)
        debug = self._annual_init_debug(logs)
        events = self._normalize_annual_playback_events(logs, debug=debug)
        recognized_count = len(events)
        scope_options = self._build_annual_scope_options(events)
        events, coverage = select_window(events, logs, options.get("period", "all"))
        self._annual_resolve_event_item_ids_by_title(api_base=api_base, api_key=api_key, events=events, debug=debug)
        requested_scope = str(options.get("scope") or "all")
        if not any(option.get("value") == requested_scope for option in scope_options):
            requested_scope = "all"
        scoped_events = self._filter_annual_events_by_scope(events, requested_scope)
        item_details = self._fetch_annual_item_details_for_events(api_base=api_base, api_key=api_key, events=scoped_events)
        item_detail_failed = 0
        for event in scoped_events:
            item_id = str(event.get("itemId") or "").strip()
            if item_id and not item_details.get(item_id):
                item_detail_failed += 1
        debug["skipReasons"]["item_detail_failed"] = int(debug["skipReasons"].get("item_detail_failed") or 0) + item_detail_failed
        items = self._aggregate_annual_items(
            api_base=api_base,
            api_key=api_key,
            events=scoped_events,
            item_details=item_details,
        )
        category = str(options.get("category") or "global")
        if category == "movie":
            items = [item for item in items if item.get("type") == "movie"]
        elif category == "series":
            items = [item for item in items if item.get("type") == "series"]

        if options.get("sortBy") == "duration":
            items.sort(key=lambda item: (float(item.get("duration") or 0), int(item.get("playCount") or 0)), reverse=True)
        else:
            items.sort(key=lambda item: (int(item.get("playCount") or 0), float(item.get("duration") or 0)), reverse=True)

        limit = int(options.get("limit") or 50)
        generated_at = _now_iso()
        ttl_seconds = int(options.get("ttlSeconds") or ANNUAL_RANKING_CACHE_TTL_SECONDS)
        matched_count = len(events)
        raw_count = len(logs)
        warning = ""
        if raw_count > 0 and recognized_count == 0:
            warning = "已获取到 Emby 活动日志，但没有识别到播放事件，请检查日志语言、关键词规则、时间范围或 ItemId 字段。"
        debug["rawLogCount"] = raw_count
        debug["matchedEventCount"] = matched_count
        return {
            "ok": True,
            "cached": False,
            "cacheStore": "fresh",
            "ttlSeconds": ttl_seconds,
            "generatedAt": generated_at,
            "expiresAt": datetime.fromtimestamp(time.time() + ttl_seconds).isoformat(timespec="seconds"),
            "source": "backend",
            "category": category,
            "sortBy": str(options.get("sortBy") or "playCount"),
            "scope": requested_scope,
            "rawLogCount": raw_count,
            "matchedEventCount": matched_count,
            "viewCount": max(0, len(scope_options) - 1),
            "scopeOptions": scope_options,
            "items": items[:limit],
            "period": options.get("period", "all"),
            "coverage": coverage,
            "summary": {
                "itemCount": len(items),
                "playCount": sum(int(item.get("playCount") or 0) for item in items),
                "durationMinutes": sum(float(item.get("duration") or 0) for item in items),
                "estimatedPlayCount": sum(int(item.get("estimatedPlayCount") or 0) for item in items),
            },
            "warning": warning,
            "debug": debug,
        }

    def _fetch_annual_activity_logs(
        self,
        *,
        api_base: str,
        api_key: str,
        max_count: int = 2000,
        chunk: int = 200,
    ) -> list[dict[str, Any]]:
        def normalize_page(result: Any) -> list[dict[str, Any]]:
            rows = result.get("Items") if isinstance(result, dict) else result
            return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []

        first_result = self._emby_request(
            base_url=api_base,
            api_key=api_key,
            path=f"/System/ActivityLog/Entries?Limit={chunk}&StartIndex=0",
            method="GET",
        )
        first_items = normalize_page(first_result)
        total = len(first_items)
        if isinstance(first_result, dict):
            total = int(first_result.get("TotalRecordCount") or total or 0)
        total = min(max(0, total), max_count)
        if not first_items or len(first_items) >= total:
            return first_items[:max_count]

        starts = list(range(len(first_items), total, chunk))
        pages: list[list[dict[str, Any]]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
            future_map = {
                executor.submit(
                    self._emby_request,
                    base_url=api_base,
                    api_key=api_key,
                    path=f"/System/ActivityLog/Entries?Limit={chunk}&StartIndex={start}",
                    method="GET",
                ): start
                for start in starts
            }
            for future in concurrent.futures.as_completed(future_map):
                try:
                    pages.append(normalize_page(future.result()))
                except Exception:
                    pages.append([])
        return [*first_items, *[item for page in pages for item in page]][:max_count]

    def _annual_init_debug(self, logs: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "rawLogCount": len(logs),
            "matchedEventCount": 0,
            "skippedCount": 0,
            "skipReasons": {
                "no_play_keyword": 0,
                "date_parse_failed": 0,
                "out_of_range": 0,
                "no_item_id": 0,
                "title_extract_failed": 0,
                "item_detail_failed": 0,
            },
            "sampleRawLogs": [],
            "sampleMatchedEvents": [],
            "sampleSkippedLogs": [],
        }

    def _annual_debug_push(self, rows: list[dict[str, Any]], row: dict[str, Any], limit: int = 10) -> None:
        if len(rows) < limit:
            rows.append(row)

    def _annual_debug_log_core(self, log: dict[str, Any]) -> dict[str, Any]:
        item = log.get("Item") if isinstance(log.get("Item"), dict) else {}
        user = log.get("User") if isinstance(log.get("User"), dict) else {}
        return {
            "Name": str(log.get("Name") or ""),
            "Overview": str(log.get("Overview") or ""),
            "ShortOverview": str(log.get("ShortOverview") or ""),
            "Type": str(log.get("Type") or ""),
            "Event": str(log.get("Event") or log.get("EventName") or ""),
            "ItemId": str(log.get("ItemId") or item.get("Id") or ""),
            "UserId": str(log.get("UserId") or user.get("Id") or ""),
            "UserName": str(log.get("UserName") or user.get("Name") or ""),
            "Date": str(log.get("Date") or log.get("StartDate") or log.get("DateCreated") or ""),
        }

    def _annual_note_skip(self, debug: dict[str, Any], log: dict[str, Any], reason: str, note: str = "") -> None:
        skip_reasons = debug.get("skipReasons", {})
        skip_reasons[reason] = int(skip_reasons.get(reason) or 0) + 1
        debug["skipReasons"] = skip_reasons
        debug["skippedCount"] = int(debug.get("skippedCount") or 0) + 1
        self._annual_debug_push(
            debug["sampleSkippedLogs"],
            {
                "reason": reason,
                "note": note,
                "log": self._annual_debug_log_core(log),
            },
        )

    def _annual_extract_item_id(self, log: dict[str, Any]) -> str:
        item = log.get("Item") if isinstance(log.get("Item"), dict) else {}
        for key in ("ItemId", "MediaSourceId", "Id"):
            value = str(log.get(key) or "").strip()
            if value and key != "Id":
                return value
        for key in ("Id", "ItemId", "SeriesId", "ParentId"):
            value = str(item.get(key) or "").strip()
            if value:
                return value
        text = self._annual_log_text(log)
        match = re.search(r"(?:itemid|item id|mediaid|media id)\s*[:=]\s*([a-zA-Z0-9_-]{8,})", text, flags=re.IGNORECASE)
        return str(match.group(1) if match else "").strip()

    def _annual_is_probable_playback_log(self, log: dict[str, Any], text: str, action: str) -> bool:
        event_text = " ".join(
            [
                str(log.get("Event") or ""),
                str(log.get("EventName") or ""),
                str(log.get("Type") or ""),
            ]
        ).lower()
        if any(
            token in event_text
            for token in (
                "playbackstart",
                "playbackstopped",
                "playbackprogress",
                "userstartedplaying",
                "userstoppedplaying",
                "sessionstart",
                "sessionend",
            )
        ):
            return True
        if action in {"start", "stop", "progress"}:
            return True
        lower = str(text or "").lower()
        keywords = (
            "播放",
            "开始播放",
            "正在播放",
            "已播放",
            "观看",
            "播放了",
            "play",
            "played",
            "playing",
            "playback",
            "stream",
            "watched",
            "userstartedplaying",
            "userstoppedplaying",
        )
        return any(keyword in lower for keyword in keywords)

    def _normalize_annual_playback_events(self, logs: list[dict[str, Any]], debug: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        debug_payload = debug if isinstance(debug, dict) else self._annual_init_debug(logs)
        events: list[dict[str, Any]] = []
        dedupe: set[str] = set()
        now_ts = time.time()
        min_valid_ts = datetime(2000, 1, 1).timestamp()
        for log in logs:
            self._annual_debug_push(debug_payload["sampleRawLogs"], self._annual_debug_log_core(log))
            text = self._annual_log_text(log)
            action = self._annual_infer_playback_action(
                text,
                event_text=" ".join((str(log.get("Event") or ""), str(log.get("EventName") or ""), str(log.get("Type") or ""))),
            )
            if action == "pause":
                self._annual_note_skip(debug_payload, log, "no_play_keyword", "pause event skipped")
                continue
            if not self._annual_is_probable_playback_log(log, text, action):
                self._annual_note_skip(debug_payload, log, "no_play_keyword", "no playback keyword/action")
                continue

            title = self._annual_extract_media_title(log)
            item_id = self._annual_extract_item_id(log)
            if not title and not item_id:
                self._annual_note_skip(debug_payload, log, "title_extract_failed", "missing title and itemId")
                continue
            if not title:
                title = "未命名内容"
            played_at = str(log.get("Date") or log.get("StartDate") or log.get("DateCreated") or "").strip()
            played_ts = self._annual_datetime_ts(played_at)
            unknown_time = False
            if played_ts <= 0:
                unknown_time = True
                debug_payload["skipReasons"]["date_parse_failed"] = int(debug_payload["skipReasons"].get("date_parse_failed") or 0) + 1
            elif played_ts < min_valid_ts or played_ts > now_ts + 3 * 24 * 60 * 60:
                self._annual_note_skip(debug_payload, log, "out_of_range", f"playedTs={played_ts}")
                continue
            user = log.get("User") if isinstance(log.get("User"), dict) else {}
            user_name = str(
                log.get("UserName")
                or log.get("ByUserName")
                or log.get("Client")
                or log.get("DeviceName")
                or user.get("Name")
                or self._annual_parse_user_from_text(text)
                or "未知用户"
            ).strip()
            dedupe_bucket = int(played_ts // 60) if played_ts > 0 else (played_at[:16] or "unknown_time")
            dedupe_key = f"{item_id or self._annual_lookup_key(title)}|{user_name.lower()}|{dedupe_bucket}"
            if dedupe_key in dedupe:
                continue
            dedupe.add(dedupe_key)
            event = {
                "title": self._annual_normalize_media_title(title),
                "userName": user_name,
                "itemId": item_id,
                "playedAt": played_at,
                "playedTs": played_ts,
                "unknownTime": unknown_time,
                "durationMin": self._annual_parse_duration_minutes(log, text),
                "type": self._annual_type_from_log(log, title),
            }
            if not item_id:
                debug_payload["skipReasons"]["no_item_id"] = int(debug_payload["skipReasons"].get("no_item_id") or 0) + 1
            self._annual_debug_push(
                debug_payload["sampleMatchedEvents"],
                {
                    "title": event["title"],
                    "userName": event["userName"],
                    "itemId": event["itemId"],
                    "playedAt": event["playedAt"],
                    "unknownTime": event["unknownTime"],
                    "type": event["type"],
                },
            )
            events.append(event)
        debug_payload["matchedEventCount"] = len(events)
        return events

    def _annual_log_text(self, log: dict[str, Any]) -> str:
        return " ".join(
            str(log.get(key) or "")
            for key in (
                "Name",
                "ShortOverview",
                "Overview",
                "Message",
                "Description",
                "Type",
                "Event",
                "EventName",
            )
        ).strip()

    def _annual_extract_media_title(self, log: dict[str, Any]) -> str:
        item = log.get("Item") if isinstance(log.get("Item"), dict) else {}
        direct = (
            log.get("ItemName")
            or log.get("MediaName")
            or log.get("MediaTitle")
            or item.get("Name")
            or item.get("SeriesName")
            or ""
        )
        if str(direct or "").strip():
            return str(direct).strip()

        text = self._annual_log_text(log).replace("：", ":")
        for pattern in (
            r"《([^》]+)》",
            r'"([^"]+)"',
            r"(?:用户|user)\s*[\w\u4e00-\u9fa5.-]+\s*(?:开始播放|正在播放|已播放|播放了|观看)\s+(.+)$",
            r"[\w\u4e00-\u9fa5.-]+\s*(?:开始播放|正在播放|已播放|播放了|观看)\s+(.+)$",
            r"(?:开始播放|已开始播放|正在播放|已停止播放|停止播放|播放|观看)\s+(.+)$",
            r"(?:user\s+[\w.-]+\s+is\s+playing)\s+(.+)$",
            r"(?:user\s+[\w.-]+\s+started\s+playing)\s+(.+)$",
            r"[\w.-]+\s+played\s+(.+)$",
            r"(?:started playing|is playing|playing|played|watched)\s+(.+)$",
        ):
            match = re.search(pattern, text, flags=re.IGNORECASE)
            if match and match.group(1):
                return self._annual_cleanup_title(match.group(1))
        name = str(log.get("Name") or "").strip()
        return self._annual_cleanup_title(name)

    def _annual_cleanup_title(self, title: str) -> str:
        text = str(title or "").strip().strip("《》“”\"'")
        text = re.sub(r"\s+(?:on|via|from)\s+.+$", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s+在\s+.+?上.*$", "", text)
        return text.strip()

    def _annual_normalize_media_title(self, title: str) -> str:
        text = self._annual_cleanup_title(title)
        for pattern in (
            r"\s*[-–—]\s*S\d+\s*,?\s*E(?:P)?\d+\b.*$",
            r"\s*[-–—]\s*S\d+\s*E\d+\b.*$",
            r"\s*[-–—]\s*第\s*\d+\s*季\s*第\s*\d+\s*集.*$",
            r"\s*[-–—]\s*第\s*\d+\s*集.*$",
        ):
            text = re.sub(pattern, "", text, flags=re.IGNORECASE).strip()
        return text or "未命名内容"

    def _annual_lookup_key(self, title: str) -> str:
        return re.sub(r"\s+", " ", str(title or "").lower().replace("《", "").replace("》", "").strip())

    def _annual_infer_playback_action(self, text: str, event_text: str = "") -> str:
        content = f"{str(text or '').lower()} {str(event_text or '').lower()}".strip()
        if re.search(r"(暂停播放|播放暂停|paused)", content, flags=re.IGNORECASE):
            return "pause"
        if re.search(
            r"(停止播放|已停止播放|结束播放|播放结束|stopped|ended|finished|session ended|playbackstopped|userstoppedplaying)",
            content,
            flags=re.IGNORECASE,
        ):
            return "stop"
        if re.search(r"(playbackprogress|progress|播放进度|播放中|播放了)", content, flags=re.IGNORECASE):
            return "progress"
        if re.search(
            r"(开始播放|已开始播放|继续播放|恢复播放|start(?:ed)?|resum(?:e|ed)|playing|playbackstart|userstartedplaying)",
            content,
            flags=re.IGNORECASE,
        ):
            return "start"
        return "other"

    def _annual_parse_user_from_text(self, text: str) -> str:
        for pattern in (
            r"(?P<user>[\w\u4e00-\u9fa5.-]+)\s+在\s+[^，。,.\s]+\s+上(?:开始|停止|继续)?播放",
            r"用户\s*(?P<user>[\w\u4e00-\u9fa5.-]+).{0,12}(?:设备|客户端)",
        ):
            match = re.search(pattern, text, flags=re.IGNORECASE)
            if match:
                return str(match.group("user") or "").strip()
        return ""

    def _annual_datetime_ts(self, value: str) -> float:
        raw = str(value or "").strip()
        if not raw:
            return 0.0
        if raw.isdigit():
            try:
                value_int = int(raw)
                if value_int > 10_000_000_000:
                    return float(value_int / 1000.0)
                return float(value_int)
            except Exception:
                return 0.0
        try:
            normalized = raw.replace("Z", "+00:00")
            normalized = re.sub(r"\.(\d{6})\d+(?=(?:[+-]\d{2}:\d{2})$)", r".\1", normalized)
            normalized = re.sub(r"\.(\d{6})\d+$", r".\1", normalized)
            return datetime.fromisoformat(normalized).timestamp()
        except Exception:
            return 0.0

    def _annual_parse_duration_minutes(self, log: dict[str, Any], text: str) -> int:
        for key in ("PlaybackPositionTicks", "PositionTicks", "StopPositionTicks", "LastPositionTicks", "RunTimeTicks"):
            minutes = self._annual_runtime_minutes(log.get(key))
            if minutes:
                return minutes
        lower = str(text or "").lower().replace("：", ":")
        hms_match = re.search(r"\b(\d{1,2}):(\d{2}):(\d{2})\b", lower)
        if hms_match:
            seconds = int(hms_match.group(1)) * 3600 + int(hms_match.group(2)) * 60 + int(hms_match.group(3))
            return max(1, round(seconds / 60))
        mmss_match = re.search(r"(?:时长|持续|耗时|duration|elapsed|played|watch(?:ed|ing)?|播放|观看)[^0-9]{0,12}(\d{1,2}):(\d{2})", lower)
        if mmss_match:
            seconds = int(mmss_match.group(1)) * 60 + int(mmss_match.group(2))
            return max(1, round(seconds / 60))
        hour_match = re.search(r"(\d+)\s*(?:小时|hour|hours|hr|hrs)", lower)
        minute_match = re.search(r"(\d+)\s*(?:分钟|分|min(?:ute)?s?)", lower)
        second_match = re.search(r"(\d+)\s*(?:秒|sec(?:ond)?s?)", lower)
        seconds = int(hour_match.group(1)) * 3600 if hour_match else 0
        seconds += int(minute_match.group(1)) * 60 if minute_match else 0
        seconds += int(second_match.group(1)) if second_match else 0
        return max(1, round(seconds / 60)) if seconds > 0 else 0

    def _annual_runtime_minutes(self, ticks: Any) -> int:
        try:
            value = float(ticks or 0)
        except Exception:
            return 0
        if value <= 0:
            return 0
        return max(1, round(value / 10000000 / 60))

    def _annual_type_from_log(self, log: dict[str, Any], title: str) -> str:
        raw = str(log.get("ItemType") or (log.get("Item") or {}).get("Type") or log.get("Type") or "").lower()
        return self._annual_normalize_type(raw, title)

    def _annual_normalize_type(self, value: str, title: str = "") -> str:
        raw = str(value or "").lower()
        if "movie" in raw:
            return "movie"
        if "series" in raw or "episode" in raw or "season" in raw:
            return "series"
        hint = str(title or "").lower()
        if re.search(r"s\d+\s*[,.-]?\s*e?p?\d+|第\s*\d+\s*集|season|第\s*\d+\s*季", hint):
            return "series"
        return "other"

    def _build_annual_scope_options(self, events: list[dict[str, Any]]) -> list[dict[str, str]]:
        counts: dict[str, int] = {}
        for event in events:
            name = str(event.get("userName") or "").strip()
            if name:
                counts[name] = counts.get(name, 0) + 1
        users = sorted(counts, key=lambda name: (-counts[name], name.lower()))
        return [{"value": "all", "label": "全服"}, *[{"value": f"user:{urllib.parse.quote(name)}", "label": name} for name in users]]

    def _filter_annual_events_by_scope(self, events: list[dict[str, Any]], scope: str) -> list[dict[str, Any]]:
        value = str(scope or "")
        if not value.startswith("user:"):
            return events
        try:
            user_name = urllib.parse.unquote(value[5:]).strip().lower()
        except Exception:
            user_name = ""
        if not user_name:
            return events
        return [event for event in events if str(event.get("userName") or "").strip().lower() == user_name]

    def _annual_pick_best_search_item(self, search_title: str, rows: list[dict[str, Any]]) -> dict[str, Any] | None:
        if not rows:
            return None
        key = self._annual_lookup_key(search_title)
        normalized = [row for row in rows if isinstance(row, dict)]
        exact = [row for row in normalized if self._annual_lookup_key(str(row.get("Name") or "")) == key]
        if exact:
            normalized = exact
        preferred: list[dict[str, Any]] = []
        for row in normalized:
            row_type = str(row.get("Type") or "").lower()
            score = 0
            if row_type == "series":
                score += 4
            elif row_type == "movie":
                score += 3
            elif row_type == "season":
                score += 2
            elif row_type == "episode":
                score += 1
            image_tags = row.get("ImageTags") if isinstance(row.get("ImageTags"), dict) else {}
            if str(image_tags.get("Primary") or "").strip():
                score += 2
            if str(row.get("PrimaryImageItemId") or "").strip():
                score += 1
            row["_searchScore"] = score
            preferred.append(row)
        preferred.sort(key=lambda row: (int(row.get("_searchScore") or 0), len(str(row.get("Name") or ""))), reverse=True)
        return preferred[0] if preferred else None

    def _annual_search_item_by_title(self, *, api_base: str, api_key: str, title: str) -> dict[str, Any] | None:
        safe_title = str(title or "").strip()
        if not safe_title:
            return None
        query = urllib.parse.urlencode(
            {
                "Recursive": "true",
                "SearchTerm": safe_title,
                "IncludeItemTypes": "Series,Movie,Season,Episode",
                "Fields": "Name,SeriesName,SeriesId,SeasonId,ParentId,Type,ImageTags,PrimaryImageItemId,ProductionYear,PremiereDate",
                "Limit": "12",
            }
        )
        try:
            result = self._emby_request(base_url=api_base, api_key=api_key, path=f"/Items?{query}", method="GET")
        except Exception:
            return None
        rows = result.get("Items") if isinstance(result, dict) else result
        if not isinstance(rows, list):
            return None
        return self._annual_pick_best_search_item(safe_title, [row for row in rows if isinstance(row, dict)])

    def _annual_resolve_event_item_ids_by_title(
        self,
        *,
        api_base: str,
        api_key: str,
        events: list[dict[str, Any]],
        debug: dict[str, Any],
    ) -> None:
        unresolved: dict[str, str] = {}
        for event in events:
            if str(event.get("itemId") or "").strip():
                continue
            title = str(event.get("title") or "").strip()
            if not title or title == "未命名内容":
                continue
            key = self._annual_lookup_key(title)
            if key and key not in unresolved:
                unresolved[key] = title
        if not unresolved:
            return

        resolved_map: dict[str, dict[str, Any] | None] = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
            future_map = {
                executor.submit(self._annual_search_item_by_title, api_base=api_base, api_key=api_key, title=title): key
                for key, title in unresolved.items()
            }
            for future in concurrent.futures.as_completed(future_map):
                key = future_map[future]
                try:
                    resolved_map[key] = future.result()
                except Exception:
                    resolved_map[key] = None

        for event in events:
            if str(event.get("itemId") or "").strip():
                continue
            key = self._annual_lookup_key(str(event.get("title") or ""))
            detail = resolved_map.get(key) if key else None
            if not isinstance(detail, dict):
                continue
            resolved_id = str(detail.get("Id") or detail.get("SeriesId") or detail.get("ParentId") or "").strip()
            if not resolved_id:
                continue
            event["itemId"] = resolved_id
            detail_type = str(detail.get("Type") or "").strip().lower()
            if detail_type:
                event["type"] = self._annual_normalize_type(detail_type, str(event.get("title") or ""))
            sample = {
                "title": str(event.get("title") or ""),
                "userName": str(event.get("userName") or ""),
                "itemId": resolved_id,
                "playedAt": str(event.get("playedAt") or ""),
                "unknownTime": bool(event.get("unknownTime")),
                "type": str(event.get("type") or "other"),
                "resolvedBy": "title_search",
            }
            self._annual_debug_push(debug["sampleMatchedEvents"], sample)

    def _fetch_annual_item_details_for_events(
        self,
        *,
        api_base: str,
        api_key: str,
        events: list[dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        ids = sorted({str(event.get("itemId") or "").strip() for event in events if str(event.get("itemId") or "").strip()})
        details = self._fetch_annual_items_by_ids(api_base=api_base, api_key=api_key, item_ids=ids)
        for _ in range(2):
            related_ids: set[str] = set()
            for detail in list(details.values()):
                related_ids.update(self._annual_related_item_ids(detail))
            missing = sorted(item_id for item_id in related_ids if item_id and item_id not in details)
            if not missing:
                break
            details.update(self._fetch_annual_items_by_ids(api_base=api_base, api_key=api_key, item_ids=missing))
        return details

    def _fetch_annual_items_by_ids(self, *, api_base: str, api_key: str, item_ids: list[str]) -> dict[str, dict[str, Any]]:
        ids = [str(item_id or "").strip() for item_id in item_ids if str(item_id or "").strip()]
        if not ids:
            return {}
        fields = ",".join(
            [
                "Name",
                "SortName",
                "Overview",
                "ProductionYear",
                "PremiereDate",
                "ImageTags",
                "PrimaryImageItemId",
                "Type",
                "RunTimeTicks",
                "SeriesName",
                "SeriesId",
                "SeasonId",
                "ParentId",
                "IndexNumber",
                "ParentIndexNumber",
                "UserData",
                "ProviderIds",
            ]
        )

        def fetch_chunk(chunk_ids: list[str]) -> list[dict[str, Any]]:
            query = urllib.parse.urlencode(
                {
                    "Ids": ",".join(chunk_ids),
                    "Fields": fields,
                    "Limit": str(len(chunk_ids)),
                    "Recursive": "true",
                }
            )
            try:
                result = self._emby_request(base_url=api_base, api_key=api_key, path=f"/Items?{query}", method="GET")
            except Exception:
                rows: list[dict[str, Any]] = []
                for item_id in chunk_ids:
                    try:
                        detail = self._emby_request(
                            base_url=api_base,
                            api_key=api_key,
                            path=f"/Items/{urllib.parse.quote(item_id, safe='')}?{urllib.parse.urlencode({'Fields': fields})}",
                            method="GET",
                        )
                    except Exception:
                        detail = None
                    if isinstance(detail, dict):
                        rows.append(detail)
                return rows
            items = result.get("Items") if isinstance(result, dict) else result
            return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []

        chunks = [ids[index : index + 100] for index in range(0, len(ids), 100)]
        details: dict[str, dict[str, Any]] = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
            for rows in executor.map(fetch_chunk, chunks):
                for item in rows:
                    item_id = str(item.get("Id") or "").strip()
                    if item_id:
                        details[item_id] = item
        return details

    def _annual_related_item_ids(self, detail: dict[str, Any]) -> set[str]:
        ids: set[str] = set()
        for key in ("SeriesId", "SeasonId", "ParentId", "PrimaryImageItemId"):
            value = str(detail.get(key) or "").strip()
            if value:
                ids.add(value)
        return ids

    def _aggregate_annual_items(
        self,
        *,
        api_base: str,
        api_key: str,
        events: list[dict[str, Any]],
        item_details: dict[str, dict[str, Any]],
    ) -> list[dict[str, Any]]:
        rows: dict[str, dict[str, Any]] = {}
        for event in events:
            detail = item_details.get(str(event.get("itemId") or "").strip(), {})
            aggregate = self._annual_resolve_aggregate(
                event,
                detail,
                item_details,
                api_base=api_base,
                api_key=api_key,
            )
            key = str(aggregate.get("key") or "").strip()
            if not key:
                continue
            current = rows.get(key)
            if current is None:
                current = {
                    "id": str(aggregate.get("id") or key),
                    "itemId": str(aggregate.get("id") or ""),
                    "name": str(aggregate.get("name") or "未命名内容"),
                    "title": str(aggregate.get("name") or "未命名内容"),
                    "type": str(aggregate.get("type") or "other"),
                    "year": aggregate.get("year") or None,
                    "overview": str(aggregate.get("overview") or ""),
                    "tmdbId": str(aggregate.get("tmdbId") or ""),
                    "imageTag": str(aggregate.get("imageTag") or ""),
                    "imageUrl": str(aggregate.get("imageUrl") or ""),
                    "imageSource": aggregate.get("imageSource", ""),
                    "imageItemId": aggregate.get("imageItemId", ""),
                    "imageCandidateCount": aggregate.get("imageCandidateCount", 0),
                    "playCount": 0,
                    "duration": 0,
                    "totalDurationMinutes": 0,
                    "estimatedPlayCount": 0,
                    "lastPlayed": "",
                    "_analysis": new_analysis(),
                }
            current["playCount"] = int(current.get("playCount") or 0) + 1
            fallback_minutes = self._annual_runtime_minutes(detail.get("RunTimeTicks")) if detail else 0
            minutes = int(event.get("durationMin") or 0) or fallback_minutes
            if not int(event.get("durationMin") or 0) and fallback_minutes:
                current["estimatedPlayCount"] += 1
            current["duration"] = int(current.get("duration") or 0) + max(0, minutes)
            record_analysis(current["_analysis"], event, minutes, not int(event.get("durationMin") or 0) and bool(fallback_minutes))
            current["totalDurationMinutes"] = current["duration"]
            if self._annual_datetime_ts(str(event.get("playedAt") or "")) >= self._annual_datetime_ts(str(current.get("lastPlayed") or "")):
                current["lastPlayed"] = str(event.get("playedAt") or "")
            rows[key] = current
        for row in rows.values():
            row["analysis"] = public_analysis(row.pop("_analysis"))
        return list(rows.values())

    def _annual_resolve_aggregate(
        self,
        event: dict[str, Any],
        detail: dict[str, Any],
        item_details: dict[str, dict[str, Any]],
        api_base: str,
        api_key: str,
    ) -> dict[str, Any]:
        event_title = self._annual_normalize_media_title(str(event.get("title") or ""))
        raw_type = str(detail.get("Type") or "").lower()
        event_type = str(event.get("type") or "other")
        aggregate_type = self._annual_normalize_type(raw_type or event_type, event_title)
        aggregate_id = str(detail.get("Id") or event.get("itemId") or "").strip()
        aggregate_detail = detail

        if raw_type == "episode":
            aggregate_id = str(detail.get("SeriesId") or detail.get("PrimaryImageItemId") or detail.get("ParentId") or aggregate_id).strip()
            aggregate_type = "series"
            aggregate_detail = item_details.get(aggregate_id, detail)
        elif raw_type == "season":
            aggregate_id = str(detail.get("SeriesId") or detail.get("ParentId") or aggregate_id).strip()
            aggregate_type = "series"
            aggregate_detail = item_details.get(aggregate_id, detail)
        elif raw_type == "series":
            aggregate_type = "series"
        elif raw_type == "movie":
            aggregate_type = "movie"

        name = str(
            aggregate_detail.get("Name")
            or detail.get("SeriesName")
            or detail.get("Name")
            or event_title
            or "未命名内容"
        ).strip()
        year = self._annual_item_year(aggregate_detail) or self._annual_item_year(detail)
        overview = str(aggregate_detail.get("Overview") or detail.get("Overview") or "").strip()
        image_candidates = self._annual_primary_image_candidates(aggregate_detail, detail, aggregate_id)
        selected_image = image_candidates[0] if image_candidates else {}
        image_item_id, image_tag = selected_image.get("itemId", ""), selected_image.get("tag", "")
        image_url = self._annual_primary_image_url(
            api_base=api_base,
            api_key=api_key,
            item_id=image_item_id,
            image_tag=image_tag,
        )
        key = f"{aggregate_type}:{aggregate_id}" if aggregate_id else f"title:{aggregate_type}:{self._annual_lookup_key(name)}"
        return {
            "key": key,
            "id": aggregate_id or key,
            "name": self._annual_normalize_media_title(name),
            "type": aggregate_type,
            "year": year,
            "overview": overview,
            "tmdbId": str((aggregate_detail.get("ProviderIds") or {}).get("Tmdb") or ""),
            "imageTag": image_tag,
            "imageUrl": image_url,
            "imageSource": selected_image.get("source", ""),
            "imageItemId": image_item_id,
            "imageCandidateCount": len(image_candidates),
        }

    def _annual_primary_image_candidates(self, aggregate_detail, fallback_detail, aggregate_id):
        # Rankings and playback notifications share the same primary-poster order.
        is_episode = str(fallback_detail.get("Type") or "").lower() == "episode"
        detail = fallback_detail if is_episode else aggregate_detail
        detail = dict(detail or {})
        detail.setdefault("Id", aggregate_id)
        series = aggregate_detail if str(aggregate_detail.get("Type") or "").lower() == "series" else {}
        return build_playback_image_candidates(
            payload={}, item_detail=detail, series_detail=series,
            item_id=str(detail.get("Id") or aggregate_id), pick_first_value=self._pick_first_value,
        )

    def _annual_primary_image_url(self, *, api_base: str, api_key: str, item_id: str, image_tag: str = "", max_width: int = 420) -> str:
        safe_item_id = str(item_id or "").strip()
        if not api_base or not safe_item_id:
            return ""
        params = {"maxWidth": str(max(120, int(max_width or 420))), "quality": "88"}
        if api_key:
            params["api_key"] = api_key
        if image_tag:
            params["tag"] = image_tag
        return f"{api_base.rstrip('/')}/Items/{urllib.parse.quote(safe_item_id, safe='')}/Images/Primary?{urllib.parse.urlencode(params)}"

    def _annual_item_year(self, detail: dict[str, Any]) -> int | None:
        try:
            production_year = int(detail.get("ProductionYear") or 0)
            if production_year > 0:
                return production_year
        except Exception:
            pass
        premiere = str(detail.get("PremiereDate") or "")
        match = re.match(r"^(\d{4})", premiere)
        if match:
            return int(match.group(1))
        return None

    def _should_dedupe_webhook(self, key: str, *, window_seconds: int = 15) -> bool:
        safe_key = str(key or "").strip()
        if not safe_key:
            return False
        now = time.time()
        with LAST_WEBHOOK_LOCK:
            expired = [k for k, ts in RECENT_WEBHOOK_EVENTS.items() if now - float(ts) > max(window_seconds * 4, 45)]
            for k in expired:
                RECENT_WEBHOOK_EVENTS.pop(k, None)
            previous = RECENT_WEBHOOK_EVENTS.get(safe_key)
            if previous is not None and now - float(previous) < window_seconds:
                return True
            RECENT_WEBHOOK_EVENTS[safe_key] = now
        return False

    def _build_playback_payload(
        self,
        payload: dict[str, Any],
        *,
        action: str,
        event_name: str,
        emby_config: dict[str, Any],
        bot_config: dict[str, Any],
        watch_seconds: float | None = None,
    ) -> dict[str, str]:
        return PlaybackNotificationEventFactory(
            fetch_session_detail=self._fetch_emby_session_detail,
            extract_item_id=self._extract_item_id,
            fetch_item_detail=self._fetch_emby_item_detail,
            pick_first_value=self._pick_first_value,
            safe_float=self._safe_float,
            build_item_urls=self._build_emby_item_urls,
            format_hms=self._format_hms,
            shorten_caption=lambda text: self._shorten(text, limit=1000),
            shorten_overview=lambda text: self._shorten(text, limit=220),
        ).build(
            payload,
            action=action,
            event_name=event_name,
            emby_config=emby_config,
            bot_config=bot_config,
            session_id=self._extract_session_id(payload),
            watch_seconds=watch_seconds,
        )

    def _resolve_playback_notification_image_assets(
        self,
        *,
        emby_config: dict[str, Any],
        item_id: str,
        event_key: str,
        image_candidates: list[dict[str, Any]],
    ) -> dict[str, Any]:
        safe_item_id = str(item_id or "").strip()
        safe_event_key = str(event_key or "").strip()
        normalized_candidates = [row for row in image_candidates if isinstance(row, dict) and str(row.get("itemId") or "").strip()]
        # The shared helper already orders episode and movie posters correctly.
        candidate_queue = normalized_candidates
        selected_candidate: dict[str, str] = {}
        poster_url = ""
        photo_payload: dict[str, Any] = {}
        mode = "text_only"

        for raw_candidate in candidate_queue:
            candidate = raw_candidate if isinstance(raw_candidate, dict) else {}
            candidate_item_id = str(candidate.get("itemId") or "").strip()
            candidate_tag = str(candidate.get("tag") or "").strip()
            candidate_source = str(candidate.get("source") or "").strip()
            if not candidate_item_id:
                continue
            candidate_url = self._build_emby_primary_image_url_for_config(
                emby_config=emby_config,
                item_id=candidate_item_id,
                image_tag=candidate_tag,
            )
            if candidate_url and not poster_url:
                poster_url = candidate_url
                selected_candidate = {
                    "itemId": candidate_item_id,
                    "tag": candidate_tag,
                    "source": candidate_source,
                }
                mode = "photo_url"
            try:
                photo_bytes = self._fetch_emby_primary_image_for_config(
                    emby_config=emby_config,
                    item_id=candidate_item_id,
                    image_tag=candidate_tag,
                )
                if not photo_bytes:
                    continue
                photo_payload = {
                    "photoBytes": photo_bytes,
                    "filename": f"{candidate_item_id}.jpg",
                    "contentType": "image/jpeg",
                }
                poster_url = candidate_url or poster_url
                selected_candidate = {
                    "itemId": candidate_item_id,
                    "tag": candidate_tag,
                    "source": candidate_source,
                }
                mode = "photo_bytes"
                break
            except Exception as err:
                self._log_event(
                    level="warning",
                    module="webhook",
                    action="playback_notification_photo_fallback",
                    message="播放通知海报读取失败，将继续尝试其他图片或回退为 URL/文本。",
                    detail={
                        "eventKey": safe_event_key,
                        "itemId": safe_item_id,
                        "imageItemId": candidate_item_id,
                        "imageTag": candidate_tag,
                        "imageSource": candidate_source,
                        "error": str(err),
                    },
                )

        if not photo_payload and default_poster_bytes():
            photo_payload = {"photoBytes": default_poster_bytes(), "filename": "vistamirror-default.png", "contentType": "image/png"}
            poster_url = ""
            selected_candidate = {"itemId": "", "tag": "", "source": "default_poster"}
            mode = "photo_bytes"
        return {
            "posterUrl": poster_url,
            "photoPayload": photo_payload,
            "selectedCandidate": selected_candidate,
            "mode": mode,
            "candidateCount": len(normalized_candidates),
        }

    def _fetch_emby_primary_image_for_config(self, *, emby_config: dict[str, Any], item_id: str, image_tag: str = "") -> bytes:
        api_base = self._resolve_emby_api_base(emby_config)
        api_key = str(emby_config.get("apiKey") or "").strip()
        safe_item_id = str(item_id or "").strip()
        if not api_base or not api_key or not safe_item_id:
            return b""
        query = urllib.parse.urlencode({"maxWidth": "1000", "quality": "90"})
        safe_tag = str(image_tag or "").strip()
        if safe_tag:
            query = urllib.parse.urlencode({"maxWidth": "1000", "quality": "90", "tag": safe_tag})
        path = f"/Items/{urllib.parse.quote(safe_item_id, safe='')}/Images/Primary?{query}"
        request = urllib.request.Request(
            f"{api_base.rstrip('/')}{path}",
            method="GET",
            headers={"X-Emby-Token": api_key},
        )
        ssl_ctx = ssl._create_unverified_context()
        with urllib.request.urlopen(request, context=ssl_ctx, timeout=20) as response:
            return response.read()

    def _library_event_source_text(self, payload: dict[str, Any], event_name: str) -> str:
        values = [str(event_name or "").strip()]
        for keys in (
            ("Event",),
            ("event",),
            ("NotificationType",),
            ("notificationType",),
            ("Type",),
            ("type",),
            ("Name",),
            ("name",),
            ("MessageType",),
            ("messageType",),
            ("EventId",),
            ("eventId",),
            ("Action",),
            ("action",),
        ):
            value = self._get_payload_str(payload, *keys)
            if value:
                values.append(value)
        return " ".join(values).lower()

    def _is_library_item_added_event(self, payload: dict[str, Any], event_name: str) -> bool:
        source = self._library_event_source_text(payload, event_name)
        if not source:
            return False
        if any(token in source for token in ("scanfinished", "scancompleted", "scan finished", "scan completed", "扫描完成")):
            return False
        return any(token in source for token in ("itemadded", "newitem", "newitems", "library.new", "新增", "入库"))

    def _build_library_payload(
        self,
        payload: dict[str, Any],
        *,
        event_name: str,
        emby_config: dict[str, Any],
    ) -> dict[str, str]:
        item_id = self._extract_item_id(payload)
        item_detail = self._fetch_emby_item_detail(emby_config=emby_config, item_id=item_id)
        joined = dict(payload)
        if item_detail:
            joined.update(item_detail)

        title = self._library_title(joined)
        year = self._library_year(joined)
        item_type = str(joined.get("Type") or "").strip().lower()
        genres = self._library_genres(joined)
        category = genres or self._library_type_label(item_type)
        content_type = self._library_content_type_text(item_type, genres)
        rating = self._library_rating(joined)
        created_at = self._library_datetime(joined.get("DateCreated") or joined.get("PremiereDate"))
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        episode_info = self._library_episode_info(joined)
        people = self._library_people(joined)
        studios = self._library_studios(joined)
        media_summary = self._library_media_summary(joined)
        size_text = self._library_file_size(joined)
        overview = self._shorten(str(joined.get("Overview") or "暂无简介").replace("\n", " "), limit=360)

        lines = [
            f"🎬 {title}（{year}）" if year else f"🎬 {title}",
            "=== 基本信息 ===",
            f"🕒 整理时间 | {now}",
            "📺 内容状态 | 整理完成",
        ]
        if episode_info:
            lines.append(f"🎞 剧集信息 | {episode_info}")
        lines.extend(
            [
                f"🎭 内容分类 | {category or '未分类'}",
                "=== 媒体信息 ===",
                f"🏷 内容类型 | {content_type}",
            ]
        )
        if rating:
            lines.append(f"⭐ 用户评分 | {rating}")
        if created_at:
            lines.append(f"📅 数据入库 | {created_at}")
        if people:
            lines.extend(["=== 创作信息 ===", f"👥 主演阵容 | {people}"])
        lines.append("=== 资源详情 ===")
        if studios:
            lines.append(f"👥 发布小组 | {studios}")
        if media_summary:
            lines.append(f"🧾 资源规格 | {media_summary}")
        if size_text:
            lines.append(f"📦 文件大小 | {size_text}")
        lines.extend(["=== 内容简介 ===", f"📜 {overview}"])

        caption = "\n".join(lines)
        if len(caption) > 1000:
            caption = self._shorten(caption, limit=1000)
        poster_url, detail_url = self._build_emby_item_urls(emby_config=emby_config, item_id=item_id)
        return {
            "caption": caption,
            "posterUrl": poster_url,
            "detailUrl": detail_url,
            "itemId": item_id,
            "eventName": str(event_name or "").strip(),
        }

    def _library_title(self, detail: dict[str, Any]) -> str:
        item_type = str(detail.get("Type") or "").strip().lower()
        if item_type == "episode":
            return str(detail.get("SeriesName") or detail.get("Name") or "未命名内容").strip()
        return str(detail.get("Name") or detail.get("ItemName") or detail.get("SeriesName") or "未命名内容").strip()

    @staticmethod
    def _library_year(detail: dict[str, Any]) -> str:
        year = detail.get("ProductionYear")
        if isinstance(year, int) and year > 0:
            return str(year)
        premiere = str(detail.get("PremiereDate") or "").strip()
        if re.match(r"^\d{4}", premiere):
            return premiere[:4]
        return ""

    @staticmethod
    def _library_datetime(raw: Any) -> str:
        value = str(raw or "").strip()
        if not value:
            return ""
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone().strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            return value[:19].replace("T", " ")

    @staticmethod
    def _library_type_label(item_type: str) -> str:
        mapping = {
            "movie": "电影",
            "series": "电视剧",
            "season": "季",
            "episode": "剧集",
            "audio": "音频",
        }
        return mapping.get(str(item_type or "").lower(), "媒体")

    def _library_content_type_text(self, item_type: str, genres: str) -> str:
        base = self._library_type_label(item_type)
        if genres and genres != base:
            return f"{base} · {genres}"
        return base

    @staticmethod
    def _library_genres(detail: dict[str, Any]) -> str:
        genres = detail.get("Genres") if isinstance(detail.get("Genres"), list) else []
        rows = [str(row).strip() for row in genres if str(row).strip()]
        return " / ".join(rows[:3])

    @staticmethod
    def _library_rating(detail: dict[str, Any]) -> str:
        try:
            rating = float(detail.get("CommunityRating") or 0)
        except (TypeError, ValueError):
            return ""
        if rating <= 0:
            return ""
        return f"{rating:.1f}".rstrip("0").rstrip(".")

    @staticmethod
    def _library_episode_info(detail: dict[str, Any]) -> str:
        item_type = str(detail.get("Type") or "").strip().lower()
        season = AppHandler._library_int(detail.get("ParentIndexNumber"))
        episode = AppHandler._library_int(detail.get("IndexNumber"))
        if item_type == "episode":
            season_text = f"S{season:02d}" if season is not None else "SXX"
            episode_text = f"E{episode:02d}" if episode is not None else "EXX"
            return f"{season_text} {episode_text}"
        if item_type in {"season", "series"}:
            count = AppHandler._library_int(detail.get("ChildCount")) or AppHandler._library_int(detail.get("RecursiveItemCount"))
            if count and count > 0:
                season_text = f"S{season:02d}" if season is not None else "SXX"
                return f"{season_text} E01-E{count:02d}"
        return ""

    @staticmethod
    def _library_int(raw: Any) -> int | None:
        try:
            value = int(float(raw))
        except (TypeError, ValueError):
            return None
        return value if value >= 0 else None

    @staticmethod
    def _library_people(detail: dict[str, Any]) -> str:
        people = detail.get("People") if isinstance(detail.get("People"), list) else []
        rows: list[str] = []
        for person in people:
            if not isinstance(person, dict):
                continue
            name = str(person.get("Name") or "").strip()
            if name:
                rows.append(name)
        return "、".join(rows[:5])

    @staticmethod
    def _library_studios(detail: dict[str, Any]) -> str:
        studios = detail.get("Studios") if isinstance(detail.get("Studios"), list) else []
        rows: list[str] = []
        for studio in studios:
            if isinstance(studio, dict):
                name = str(studio.get("Name") or "").strip()
            else:
                name = str(studio or "").strip()
            if name:
                rows.append(name)
        return "、".join(rows[:3])

    @staticmethod
    def _library_media_summary(detail: dict[str, Any]) -> str:
        sources = detail.get("MediaSources") if isinstance(detail.get("MediaSources"), list) else []
        source = sources[0] if sources and isinstance(sources[0], dict) else {}
        streams = source.get("MediaStreams") if isinstance(source.get("MediaStreams"), list) else detail.get("MediaStreams")
        streams = streams if isinstance(streams, list) else []
        container = str(source.get("Container") or detail.get("Container") or "").strip().upper()
        video = next((row for row in streams if isinstance(row, dict) and str(row.get("Type") or "").lower() == "video"), {})
        audio = next((row for row in streams if isinstance(row, dict) and str(row.get("Type") or "").lower() == "audio"), {})
        width = video.get("Width") if isinstance(video, dict) else None
        height = video.get("Height") if isinstance(video, dict) else None
        resolution = ""
        if isinstance(height, int) and height > 0:
            resolution = f"{height}p"
        elif isinstance(width, int) and width >= 3000:
            resolution = "4K"
        video_codec = str(video.get("Codec") or "").strip().upper() if isinstance(video, dict) else ""
        audio_codec = str(audio.get("Codec") or "").strip().upper() if isinstance(audio, dict) else ""
        rows = [value for value in (container, resolution, video_codec, audio_codec) if value]
        return " · ".join(rows[:4])

    @staticmethod
    def _library_file_size(detail: dict[str, Any]) -> str:
        sources = detail.get("MediaSources") if isinstance(detail.get("MediaSources"), list) else []
        source = sources[0] if sources and isinstance(sources[0], dict) else {}
        raw_size = source.get("Size") or detail.get("Size")
        try:
            size = int(raw_size or 0)
        except (TypeError, ValueError):
            return ""
        if size <= 0:
            return ""
        units = ["B", "KB", "MB", "GB", "TB"]
        value = float(size)
        unit = units[0]
        for unit in units:
            if value < 1024 or unit == units[-1]:
                break
            value /= 1024
        return f"{value:.2f}{unit}".rstrip("0").rstrip(".") if unit == "B" else f"{value:.2f}{unit}"

    def _build_webhook_message(self, payload: dict[str, Any], *, event_type: str, event_name: str) -> str:
        if event_type == "playback":
            title = "播放状态通知"
        elif event_type == "library":
            title = "新资源入库通知"
        else:
            title = "系统事件通知"

        item_name = ""
        for keys in (
            ("ItemName",),
            ("Name",),
            ("itemName",),
            ("Item", "Name"),
            ("item", "name"),
            ("SeriesName",),
            ("Item", "SeriesName"),
        ):
            candidate = self._get_payload_str(payload, *keys)
            if candidate:
                item_name = candidate
                break

        user_name = ""
        for keys in (
            ("UserName",),
            ("userName",),
            ("User", "Name"),
            ("user", "name"),
            ("Session", "UserName"),
            ("session", "userName"),
        ):
            candidate = self._get_payload_str(payload, *keys)
            if candidate:
                user_name = candidate
                break

        server_name = ""
        for keys in (("ServerName",), ("serverName",), ("Server", "Name"), ("server", "name")):
            candidate = self._get_payload_str(payload, *keys)
            if candidate:
                server_name = candidate
                break

        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        lines = ["VistaMirror 通知", f"类型：{title}"]
        if event_name:
            lines.append(f"事件：{event_name}")
        if item_name:
            lines.append(f"内容：{item_name}")
        if user_name:
            lines.append(f"用户：{user_name}")
        if server_name:
            lines.append(f"服务器：{server_name}")
        lines.append(f"时间：{now}")
        return "\n".join(lines)

    def _handle_bot_test(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return

        channel = str(payload.get("channel") or "").strip().lower() or "telegram"
        with STORE_LOCK:
            store = _read_store_unlocked()
            notification_config = _apply_notification_env_overrides(
                store.get("notificationConfig"),
                legacy_bot_config=store.get("botConfig"),
            )

        try:
            result = NotificationDispatchService(telegram_sender=TELEGRAM_SENDER).send_test(
                config=notification_config,
                channel=channel,
            )
        except ValueError as err:
            self._send_json(400, {"error": str(err)})
            return
        except RuntimeError as err:
            self._send_json(502, {"error": str(err)})
            return
        except Exception as err:
            self._send_json(502, {"error": f"通知测试发送失败：{err}"})
            return

        self._send_json(
            200,
            {
                "ok": True,
                "channel": channel,
                "detail": result.get("detail") or "测试通知发送成功",
            },
        )

    def _handle_emby_webhook(self, raw_query: str) -> None:
        self._mark_webhook_received()
        params = urllib.parse.parse_qs(raw_query or "")
        token = str((params.get("token") or [""])[0]).strip()
        expected = str(os.environ.get("BOT_WEBHOOK_TOKEN") or DEFAULT_WEBHOOK_TOKEN).strip() or DEFAULT_WEBHOOK_TOKEN
        if token != expected:
            self._record_webhook_status(event_type="unknown", result="token_invalid", detail="Webhook token 无效")
            self._send_json(403, {"error": "Webhook token 无效"})
            return

        payload = self._read_object_body()
        if payload is None:
            self._record_webhook_status(event_type="unknown", result="invalid_payload", detail="Webhook 请求体无效")
            return

        with STORE_LOCK:
            store = _read_store_unlocked()
            notification_config = _apply_notification_env_overrides(
                store.get("notificationConfig"),
                legacy_bot_config=store.get("botConfig"),
            )
            bot_config = sync_notification_config_to_bot_config(notification_config, store.get("botConfig"))
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))

        if not notification_config.get("enabled", True):
            self._record_webhook_status(event_type="unknown", result="core_disabled", detail="总开关已关闭")
            self._send_json(200, {"ok": True, "skipped": "core_disabled"})
            return

        event_type, event_name = self._classify_webhook_type(payload)
        if event_type == "playback":
            self._mark_webhook_received("playback")
        if event_type == "library" and not any_route_enabled(notification_config, ("library.single", "library.grouped")):
            self._record_webhook_status(event_type=event_type, result="library_disabled", detail="入库通知开关已关闭")
            self._send_json(200, {"ok": True, "skipped": "library_disabled"})
            return
        if event_type == "other":
            self._record_webhook_status(event_type=event_type, result="unsupported_event", detail="未识别事件类型")
            self._send_json(200, {"ok": True, "skipped": "unsupported_event"})
            return

        if event_type == "playback":
            action = self._detect_playback_action(payload, event_name)
            if action not in {"start", "pause", "resume", "stop"}:
                self._record_webhook_status(event_type=event_type, result="playback_event_filtered", detail="仅开始/暂停/恢复/停止播放会推送")
                self._send_json(200, {"ok": True, "skipped": "playback_event_filtered"})
                return

            event_key = f"playback.{action}"
            session_id = self._extract_session_id(payload)
            item_id = self._extract_item_id(payload)
            user_name = self._pick_first_value(payload, [("UserName",), ("userName",), ("User", "Name"), ("user", "name"), ("Session", "UserName"), ("session", "userName")])
            user_id = self._pick_first_value(
                payload,
                [("UserId",), ("userId",), ("User", "Id"), ("user", "id"), ("Session", "UserId"), ("session", "userId")],
            )
            scope_allowed, scope_detail = _playback_user_scope_matches(
                notification_config,
                user_name=user_name,
                user_id=user_id,
            )
            if not scope_allowed:
                self._record_webhook_status(event_type=event_type, result="playback_user_filtered", detail=scope_detail)
                self._send_json(200, {"ok": True, "skipped": "playback_user_filtered"})
                return
            media_name = maybe_extract_media_name(payload)
            dedupe_key = build_dedupe_key(username=user_name, item_id=item_id, media_name=media_name, action=action)
            tracking_session_id = session_id or self._pick_first_value(payload, [("PlaySessionId",), ("PlaybackInfo", "PlaySessionId")])
            if tracking_session_id:
                dedupe_key += f":{tracking_session_id}"
            # Observe every lifecycle transition before notification dedupe: a
            # second real pause shortly after resume must still stop the clock.
            watch_seconds = PLAYBACK_WATCH_TRACKER.record(
                action=action, session_id=tracking_session_id, item_id=item_id,
                user=user_id or user_name, payload=payload,
            )
            dedupe_window = int(bot_config.get("eventDedupSeconds") or 10)
            if self._should_dedupe_webhook(dedupe_key, window_seconds=max(1, dedupe_window)):
                self._record_webhook_status(event_type=event_type, result="duplicate_skipped", detail="重复事件已去重")
                self._send_json(200, {"ok": True, "skipped": "duplicate_skipped"})
                return

            # Track paused time even when pause/resume notification routes are off.
            if not any_route_enabled(notification_config, (event_key,)):
                self._record_webhook_status(event_type=event_type, result="playback_event_disabled", detail=f"{action} 事件已关闭")
                self._send_json(200, {"ok": True, "skipped": "playback_event_disabled"})
                return

            ip_for_log = build_ip_display(
                payload,
                show_ip=bool(bot_config.get("showIp", True)),
                show_geo=bool(bot_config.get("showIpGeo", True)),
            )
            device_name = self._pick_first_value(
                payload,
                [("DeviceName",), ("deviceName",), ("Session", "DeviceName"), ("session", "deviceName"), ("Client",), ("client")],
            )
            append_playback_event(
                PLAYBACK_EVENT_LOG_FILE,
                username=user_name,
                media_name=media_name,
                event_type=action,
                device=device_name,
                ip=ip_for_log,
                raw_payload=payload if isinstance(payload, dict) else {},
            )

            card = self._build_playback_payload(
                payload,
                action=action,
                event_name=event_name,
                emby_config=emby_config,
                bot_config=bot_config,
                watch_seconds=watch_seconds,
            )
            caption = card.get("caption") or "播放状态通知"
            detail_url = str(card.get("detailUrl") or "").strip()
            image_candidates = card.get("imageCandidates") if isinstance(card.get("imageCandidates"), list) else []
            image_asset = self._resolve_playback_notification_image_assets(
                emby_config=emby_config,
                item_id=str(card.get("itemId") or "").strip(),
                event_key=event_key,
                image_candidates=image_candidates,
            )
            poster_url = str(image_asset.get("posterUrl") or "").strip()
            photo_payload = image_asset.get("photoPayload") if isinstance(image_asset.get("photoPayload"), dict) else {}
            selected_candidate = image_asset.get("selectedCandidate") if isinstance(image_asset.get("selectedCandidate"), dict) else {}
            notification_user = str((card.get("templatePayload") or {}).get("user_name") or user_name).strip()
            if notification_user == "未知用户":
                notification_user = ""
            reply_markup = build_playback_buttons(
                web_base=self._resolve_emby_web_base(emby_config), detail_url=detail_url,
                history_url=f"{self._resolve_public_origin()}/?" + urllib.parse.urlencode({"view": "logs", "user": notification_user}),
            )
            dispatcher = NotificationDispatchService(telegram_sender=TELEGRAM_SENDER)
            try:
                dispatch_result = dispatcher.dispatch(
                    config=notification_config,
                    event={
                        "eventKey": event_key,
                        "payload": card.get("templatePayload") if isinstance(card.get("templatePayload"), dict) else {"headline": caption},
                        "channelContext": {
                            "telegram": {
                                **photo_payload,
                                "defaultPhotoBytes": default_poster_bytes(),
                                "preservePhoto": True,
                                "photoUrl": poster_url,
                                "replyMarkup": reply_markup,
                            }
                        },
                        "source": "webhook",
                        "traceId": dedupe_key,
                    },
                )
            except ValueError as err:
                self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
                self._send_json(400, {"error": str(err)})
                return
            except RuntimeError as err:
                self._record_webhook_status(event_type=event_type, result="dispatch_error", detail=str(err))
                self._send_json(502, {"error": str(err)})
                return
            except Exception as err:
                self._record_webhook_status(event_type=event_type, result="dispatch_error", detail=str(err))
                self._send_json(502, {"error": f"通知发送失败：{err}"})
                return

            if not bool(dispatch_result.get("sentCount")):
                self._log_event(
                    level="info",
                    module="webhook",
                    action="playback_notification_image_selected",
                    message="播放通知未成功发送，已记录本次海报候选解析结果。",
                    detail={
                        "eventKey": event_key,
                        "itemId": str(card.get("itemId") or "").strip(),
                        "selectedImageItemId": str(selected_candidate.get("itemId") or "").strip(),
                        "selectedImageTag": str(selected_candidate.get("tag") or "").strip(),
                        "selectedImageSource": str(selected_candidate.get("source") or "").strip(),
                        "candidateCount": int(image_asset.get("candidateCount") or 0),
                        "mode": str(image_asset.get("mode") or "text_only"),
                    },
                )
                skipped = [row for row in dispatch_result.get("results", []) if isinstance(row, dict) and row.get("status") == "skipped"]
                first_reason = str(skipped[0].get("reason") or "not_configured") if skipped else "not_configured"
                self._record_webhook_status(event_type=event_type, result=first_reason, detail="播放事件未发送到任何通道")
                self._send_json(200, {"ok": True, "skipped": first_reason, "eventType": event_type, "action": action})
                return
            action_text = action
            sent_channels = [str(row.get("channel") or "") for row in dispatch_result.get("results", []) if isinstance(row, dict) and row.get("status") == "sent"]
            sent_result = next((row for row in dispatch_result.get("results", []) if isinstance(row, dict) and row.get("status") == "sent"), {})
            dispatch_mode = str(sent_result.get("mode") or "").strip()
            normalized_mode = "text_only"
            if dispatch_mode in {"photo_file", "photo_default"}:
                normalized_mode = "photo_bytes"
                if dispatch_mode == "photo_default":
                    selected_candidate = {"itemId": "", "tag": "", "source": "default_poster"}
            elif dispatch_mode == "photo_url":
                normalized_mode = "photo_url"
            elif dispatch_mode in {"text", "text_fallback"}:
                normalized_mode = "text_only"
            self._log_event(
                level="info",
                module="webhook",
                action="playback_notification_image_selected",
                message="播放通知海报候选已确定。",
                detail={
                    "eventKey": event_key,
                    "itemId": str(card.get("itemId") or "").strip(),
                    "selectedImageItemId": str(selected_candidate.get("itemId") or "").strip(),
                    "selectedImageTag": str(selected_candidate.get("tag") or "").strip(),
                    "selectedImageSource": str(selected_candidate.get("source") or "").strip(),
                    "candidateCount": int(image_asset.get("candidateCount") or 0),
                    "mode": normalized_mode,
                },
            )
            self._record_webhook_status(event_type=event_type, result="sent", detail=f"通知推送成功（{action_text} -> {','.join(sent_channels)}）")
            self._send_json(200, {"ok": True, "sent": True, "eventType": event_type, "action": action, "channels": sent_channels})
            return

        if event_type == "library":
            item_id = self._extract_item_id(payload)
            if not item_id:
                self._record_webhook_status(event_type=event_type, result="library_item_missing", detail="入库事件未包含具体资源 ID，已跳过")
                self._send_json(200, {"ok": True, "skipped": "library_item_missing"})
                return
            if not self._is_library_item_added_event(payload, event_name):
                self._record_webhook_status(event_type=event_type, result="library_event_filtered", detail="非新增入库资源事件，已跳过")
                self._send_json(200, {"ok": True, "skipped": "library_event_filtered"})
                return

            dedupe_window = int(bot_config.get("eventDedupSeconds") or 10)
            dedupe_key = f"library|{item_id}|{event_name or 'item_added'}"
            if self._should_dedupe_webhook(dedupe_key, window_seconds=max(1, dedupe_window)):
                self._record_webhook_status(event_type=event_type, result="duplicate_skipped", detail="重复入库事件已去重")
                self._send_json(200, {"ok": True, "skipped": "duplicate_skipped"})
                return

            try:
                if TELEGRAM_COMMAND_SERVICE is None:
                    raise RuntimeError("Telegram 入库通知服务尚未启动")
                notify_result = TELEGRAM_COMMAND_SERVICE.notify_library_item(
                    item_id=item_id,
                    payload=payload,
                    source="webhook",
                )
                result_status = str(notify_result.get("status") or "unknown")
                if not bool(notify_result.get("ok")):
                    raise RuntimeError(f"入库通知处理失败：{result_status}")
            except ValueError as err:
                self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
                self._send_json(400, {"error": str(err)})
                return
            except RuntimeError as err:
                self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
                self._send_json(502, {"error": str(err)})
                return
            except Exception as err:
                self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
                self._send_json(502, {"error": f"Telegram 发送失败：{err}"})
                return

            if result_status == "sent":
                self._record_webhook_status(event_type=event_type, result="sent", detail="Telegram 新入库海报通知已发送")
            elif result_status == "duplicate":
                self._record_webhook_status(event_type=event_type, result="duplicate_skipped", detail="该入库资源已经通知，已跳过")
            elif result_status == "filtered":
                self._record_webhook_status(event_type=event_type, result="library_event_filtered", detail="仅通知电影和单集资源")
            else:
                self._record_webhook_status(event_type=event_type, result=result_status, detail="入库事件已处理")
            self._send_json(
                200,
                {
                    "ok": True,
                    "sent": result_status == "sent",
                    "eventType": event_type,
                    "itemId": item_id,
                    "result": result_status,
                },
            )
            return

        message = self._build_webhook_message(payload, event_type=event_type, event_name=event_name)
        try:
            self._send_telegram_text(token=token_value, chat_id=chat_id, text=message)
        except ValueError as err:
            self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
            self._send_json(400, {"error": str(err)})
            return
        except RuntimeError as err:
            self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
            self._send_json(502, {"error": str(err)})
            return
        except Exception as err:
            self._record_webhook_status(event_type=event_type, result="telegram_error", detail=str(err))
            self._send_json(502, {"error": f"Telegram 发送失败：{err}"})
            return

        self._record_webhook_status(event_type=event_type, result="sent", detail="Telegram 推送成功")
        self._send_json(200, {"ok": True, "sent": True, "eventType": event_type})

    def _serve_invite_page(self) -> None:
        self._serve_static_file("register.html", "text/html; charset=utf-8")

    def _handle_invite_register_page(self, path: str, raw_query: str) -> None:
        invite_code = ""
        path_match = INVITE_CODE_PAGE_PATTERN.match(path)
        if path_match:
            invite_code = urllib.parse.unquote(path_match.group(1)).strip()
        elif path in {"/invite", "/invite/"}:
            query_params = urllib.parse.parse_qs(raw_query or "")
            invite_code = str((query_params.get("code") or [""])[0]).strip()
        else:
            self.send_error(404, "File not found")
            return

        if not invite_code:
            self._send_invite_page_error(
                400,
                "邀请链接无效",
                "链接中缺少邀请码，请检查链接是否完整。",
            )
            return

        with STORE_LOCK:
            store = _read_store_unlocked()
            _, invite = self._find_invite_by_code(store.get("invites", []), invite_code)

        if not invite:
            self._send_invite_page_error(
                404,
                "邀请码不存在",
                f"未找到邀请码：{invite_code}",
            )
            return

        status = _effective_invite_status(invite)
        if status == "used":
            used_username = str(invite.get("usedUsername") or "").strip()
            detail = "该邀请码已被使用。"
            if used_username:
                detail = f"该邀请码已被用户 {used_username} 使用。"
            self._send_invite_page_error(400, "邀请码已使用", detail)
            return
        if status == "expired":
            self._send_invite_page_error(
                400,
                "邀请码已过期",
                "该邀请码已过期，请联系管理员获取新的邀请码。",
            )
            return
        if status != "active":
            self._send_invite_page_error(
                400,
                "邀请码不可用",
                "该邀请码当前不可用，请联系管理员。",
            )
            return

        self._serve_invite_page()

    def _send_invite_page_error(self, status: int, title: str, detail: str) -> None:
        title_text = html.escape(title)
        detail_text = html.escape(detail)
        page = f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{title_text}</title>
  <style>
    :root {{
      --bg: #f4f1fb;
      --card: #ffffff;
      --line: #e7ddfa;
      --text: #1f1740;
      --muted: #6f668e;
      --primary: #722ed1;
      --shadow: 0 24px 52px rgba(68, 24, 122, 0.14);
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      min-height: 100vh;
      display: grid;
      place-items: center;
      font-family: "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
      background:
        radial-gradient(circle at 12% 8%, rgba(114, 46, 209, 0.16) 0, transparent 42%),
        radial-gradient(circle at 90% 92%, rgba(156, 112, 228, 0.14) 0, transparent 44%),
        linear-gradient(180deg, #f8f5ff 0%, var(--bg) 100%);
      color: var(--text);
      padding: 16px;
    }}
    .card {{
      width: min(620px, 100%);
      border-radius: 28px;
      border: 1px solid var(--line);
      background: var(--card);
      padding: 26px 24px;
      box-shadow: var(--shadow);
    }}
    .brand {{
      margin: 0 0 10px;
      color: var(--primary);
      font-size: 13px;
      font-weight: 700;
    }}
    h1 {{
      margin: 0 0 12px;
      font-size: 34px;
      line-height: 1.15;
      letter-spacing: 0.01em;
    }}
    p {{
      margin: 0;
      color: var(--muted);
      line-height: 1.7;
      font-size: 16px;
    }}
  </style>
</head>
<body>
  <main class="card">
    <p class="brand">VistaMirror</p>
    <h1>{title_text}</h1>
    <p>{detail_text}</p>
  </main>
</body>
</html>
"""
        payload = page.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _serve_static_file(self, filename: str, content_type: str) -> None:
        base_dir = pathlib.Path(self.directory or ".")
        file_path = (base_dir / filename).resolve()
        if not file_path.exists() or not file_path.is_file():
            self.send_error(404, "Not Found")
            return

        payload = file_path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _read_json_body(self, *, max_bytes: int | None = None) -> dict[str, Any] | None:
        content_length = self.headers.get("Content-Length")
        try:
            length = int(content_length or "0")
        except ValueError:
            self._send_json(400, {"error": "Invalid Content-Length"})
            return None

        if length <= 0:
            self._send_json(400, {"error": "Request body is required"})
            return None

        if max_bytes is not None and length > max_bytes:
            self.close_connection = True
            self._send_json(413, {"ok": False, "error": "头像文件不能超过 2 MB。"})
            return None

        raw_body = self.rfile.read(length)
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except Exception:
            self._send_json(400, {"error": "Invalid JSON body"})
            return None

        if not isinstance(payload, dict):
            self._send_json(400, {"error": "JSON body must be an object"})
            return None
        return payload

    def _read_object_body(self) -> dict[str, Any] | None:
        content_length = self.headers.get("Content-Length")
        try:
            length = int(content_length or "0")
        except ValueError:
            self._send_json(400, {"error": "Invalid Content-Length"})
            return None

        if length <= 0:
            self._send_json(400, {"error": "Request body is required"})
            return None

        raw_body = self.rfile.read(length)
        content_type = str(self.headers.get("Content-Type") or "").strip()
        mime_type, params = cgi.parse_header(content_type)
        mime_type = mime_type.lower().strip()

        if mime_type == "application/json" or not mime_type:
            try:
                payload = json.loads(raw_body.decode("utf-8"))
            except Exception:
                self._send_json(400, {"error": "Invalid JSON body"})
                return None
            if not isinstance(payload, dict):
                self._send_json(400, {"error": "JSON body must be an object"})
                return None
            return payload

        if mime_type == "application/x-www-form-urlencoded":
            parsed = urllib.parse.parse_qs(raw_body.decode("utf-8", errors="replace"), keep_blank_values=True)
            return self._coerce_form_payload(parsed)

        if mime_type == "multipart/form-data":
            boundary = params.get("boundary")
            if not boundary:
                self._send_json(400, {"error": "Multipart boundary is required"})
                return None
            parsed = cgi.parse_multipart(io.BytesIO(raw_body), {"boundary": boundary.encode("utf-8"), "CONTENT-LENGTH": str(length)})
            return self._coerce_form_payload(parsed)

        self._send_json(400, {"error": f"Unsupported Content-Type: {mime_type or 'unknown'}"})
        return None

    def _coerce_form_payload(self, parsed: dict[str, list[Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, values in (parsed or {}).items():
            safe_key = str(key or "").strip()
            if not safe_key:
                continue
            normalized_values = values if isinstance(values, list) else [values]
            first = normalized_values[0] if normalized_values else ""
            if isinstance(first, bytes):
                first = first.decode("utf-8", errors="replace")
            if isinstance(first, str):
                text = first.strip()
                if safe_key.lower() in {"data", "payload", "body"} and text.startswith("{") and text.endswith("}"):
                    try:
                        payload = json.loads(text)
                    except Exception:
                        payload = None
                    if isinstance(payload, dict):
                        return payload
                result[safe_key] = text
                continue
            result[safe_key] = first
        return result

    def _find_invite_by_code(self, invites: list[dict[str, Any]], code: str) -> tuple[int, dict[str, Any]] | tuple[None, None]:
        normalized = _normalize_invite_code(code)
        for index, invite in enumerate(invites):
            if _normalize_invite_code(str(invite.get("code") or "")) == normalized:
                return index, invite
        return None, None

    def _invite_duration(self, invite: dict[str, Any]) -> int | None:
        initial_days = _parse_positive_int(invite.get("initialDays"))
        if initial_days is not None:
            return initial_days
        return _parse_positive_int(invite.get("duration"))

    def _invite_to_public(self, invite: dict[str, Any], *, with_status_text: bool = False) -> dict[str, Any]:
        status = _effective_invite_status(invite)
        duration = self._invite_duration(invite)
        status_text = "已用" if status == "used" else "空闲"
        row = {
            "id": invite.get("id") or "",
            "code": invite.get("code") or "",
            "label": invite.get("label") or "",
            "username": invite.get("username") or "",
            "plan": invite.get("plan") or "",
            "initialDays": duration,
            "duration": duration,
            "expiresAt": invite.get("expiresAt") or "",
            "status": status_text if with_status_text else status,
            "statusCode": status,
            "createdAt": invite.get("createdAt") or "",
            "usedAt": invite.get("usedAt") or "",
            "createdUserId": invite.get("createdUserId") or "",
            "usedUsername": invite.get("usedUsername") or "",
        }
        return row

    def _handle_invite_generate(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return

        quantity = _parse_positive_int(payload.get("quantity")) or 1
        quantity = max(1, min(quantity, 50))
        label = str(payload.get("label") or "").strip()
        username = str(payload.get("username") or "").strip()
        plan = str(payload.get("plan") or "").strip()
        days = _resolve_invite_days(payload)
        expires_at_raw = str(payload.get("expiresAt") or "").strip()
        expires_at = expires_at_raw if _parse_expiry(expires_at_raw) else ""

        generated: list[dict[str, Any]] = []
        with STORE_LOCK:
            store = _read_store_unlocked()
            invites = store.get("invites", [])
            if not isinstance(invites, list):
                invites = []

            existing_codes = {
                _normalize_invite_code(str(item.get("code") or ""))
                for item in invites
                if isinstance(item, dict) and str(item.get("code") or "").strip()
            }

            for _ in range(quantity):
                code = _generate_invite_code(existing_codes)
                existing_codes.add(code)
                created_at = _now_iso()
                resolved_expiry = expires_at
                if not resolved_expiry and days is not None:
                    resolved_expiry = (date.today() + timedelta(days=days)).isoformat()

                invite = {
                    "id": secrets.token_hex(8),
                    "code": code,
                    "label": label,
                    "username": username,
                    "plan": plan,
                    "initialDays": days,
                    "duration": days,
                    "expiresAt": resolved_expiry,
                    "status": "空闲",
                    "createdAt": created_at,
                    "usedAt": "",
                    "createdUserId": "",
                    "usedUsername": "",
                }
                invites.append(invite)
                generated.append(self._invite_to_public(invite))

            store["invites"] = invites
            _write_store_unlocked(store)
            rows = [self._invite_to_public(item) for item in invites]

        self._log_event(
            level="info",
            module="invite",
            action="invite_created",
            message=f"已创建 {len(generated)} 个邀请码。",
            status=200,
            detail={
                "quantity": len(generated),
                "codes": [item.get("code") for item in generated],
                "duration": days,
                "expiresAt": expires_at,
            },
        )
        rows.sort(key=lambda item: str(item.get("createdAt") or ""), reverse=True)
        self._send_json(
            200,
            {
                "ok": True,
                "synced": True,
                "generatedCount": len(generated),
                "generated": generated,
                "storedInviteCount": len(rows),
                "invites": rows,
            },
        )

    def _handle_invite_sync_status(self) -> None:
        handle_invite_sync_status(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            apply_emby_env_overrides=_apply_emby_env_overrides,
            normalize_library_directory_config=_normalize_library_directory_config,
            env_controlled_fields_payload=_env_controlled_fields_payload,
            invite_to_public=lambda invite: self._invite_to_public(invite),
            now_iso=_now_iso,
        )

    def _handle_invite_sync(self) -> None:
        handle_invite_sync(
            self,
            store_lock=STORE_LOCK,
            read_store=_read_store_unlocked,
            write_store=_write_store_unlocked,
            sanitize_invite_record=_sanitize_invite_record,
            normalize_library_directory_config=_normalize_library_directory_config,
            merge_emby_config_for_save=_merge_emby_config_for_save,
            env_managed_emby_fields=_env_managed_emby_fields,
            merge_invites=_merge_invites,
            apply_emby_env_overrides=_apply_emby_env_overrides,
            env_controlled_fields_payload=_env_controlled_fields_payload,
        )

    def _handle_invite_query(self, path: str) -> None:
        match = INVITE_API_GET_PATTERN.match(path)
        if not match:
            self._send_json(404, {"error": "Invite endpoint not found"})
            return

        code = urllib.parse.unquote(match.group(1))
        with STORE_LOCK:
            store = _read_store_unlocked()
            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
            _, invite = self._find_invite_by_code(store.get("invites", []), code)
        server_hint = _public_emby_server_hint(emby_config)

        if not invite:
            self._send_json(
                200,
                {
                    "ok": True,
                    "code": code,
                    "status": "invalid",
                    "valid": False,
                    "invite": None,
                    "serverHint": server_hint,
                },
            )
            return

        status = _effective_invite_status(invite)
        invite_row = self._invite_to_public(invite)
        self._send_json(
            200,
            {
                "ok": True,
                "code": invite.get("code") or code,
                "status": status,
                "valid": status == "active",
                "invite": invite_row,
                "serverHint": server_hint,
            },
        )

    def _handle_invite_list(self) -> None:
        with STORE_LOCK:
            store = _read_store_unlocked()
            invites = store.get("invites", [])

        rows: list[dict[str, Any]] = []
        for invite in invites:
            if not isinstance(invite, dict):
                continue
            rows.append(self._invite_to_public(invite))

        rows.sort(key=lambda item: str(item.get("createdAt") or ""), reverse=True)
        self._send_json(200, {"ok": True, "invites": rows})

    def _emby_request(
        self,
        *,
        base_url: str,
        api_key: str,
        path: str,
        method: str = "GET",
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any] | str | None:
        body: bytes | None = None
        headers: dict[str, str] = {"X-Emby-Token": api_key}
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"

        request = urllib.request.Request(
            f"{base_url.rstrip('/')}{path}",
            data=body,
            method=method,
            headers=headers,
        )
        ssl_ctx = ssl._create_unverified_context()
        try:
            with urllib.request.urlopen(request, context=ssl_ctx, timeout=30) as response:
                content = response.read()
                if not content:
                    return None
                content_type = response.headers.get("Content-Type", "")
                if "application/json" in content_type:
                    return json.loads(content.decode("utf-8"))
                return content.decode("utf-8", errors="replace")
        except urllib.error.HTTPError:
            raise
        except Exception as err:
            if self._should_retry_emby_with_curl(base_url=base_url, err=err):
                return self._emby_request_via_curl(
                    base_url=base_url,
                    api_key=api_key,
                    path=path,
                    method=method,
                    payload=payload,
                )
            raise

    def _should_retry_emby_with_curl(self, *, base_url: str, err: Exception) -> bool:
        if not str(base_url or "").lower().startswith("https://"):
            return False
        text = f"{type(err).__name__}: {err}".lower()
        markers = (
            "eof occurred in violation of protocol",
            "unexpected eof while reading",
            "ssleoferror",
            "tlsv1 alert",
            "ssl:",
            "handshake",
            "wrong version number",
        )
        return any(marker in text for marker in markers)

    def _emby_request_via_curl(
        self,
        *,
        base_url: str,
        api_key: str,
        path: str,
        method: str = "GET",
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any] | str | None:
        target_url = f"{base_url.rstrip('/')}{path}"
        cmd: list[str] = [
            "curl",
            "-k",
            "-sS",
            "--max-time",
            "30",
            "-X",
            str(method or "GET").upper(),
            target_url,
            "-H",
            f"X-Emby-Token: {api_key}",
            "-H",
            "Accept: application/json",
            "-w",
            "\n__HTTP_STATUS__:%{http_code}",
        ]
        if payload is not None:
            cmd.extend(
                [
                    "-H",
                    "Content-Type: application/json; charset=utf-8",
                    "--data",
                    json.dumps(payload, ensure_ascii=False),
                ]
            )

        result = subprocess.run(cmd, capture_output=True, text=False)
        stderr_text = (result.stderr or b"").decode("utf-8", errors="replace").strip()
        if result.returncode != 0:
            raise RuntimeError(f"curl emby request failed (exit {result.returncode}): {stderr_text[:300]}")

        raw_output = result.stdout or b""
        marker = b"\n__HTTP_STATUS__:"
        marker_index = raw_output.rfind(marker)
        if marker_index < 0:
            raise RuntimeError("curl emby request failed: missing HTTP status marker")
        body = raw_output[:marker_index]
        status_raw = raw_output[marker_index + len(marker) :].strip().splitlines()
        status_text = status_raw[0].decode("utf-8", errors="replace").strip() if status_raw else "0"
        try:
            status_code = int(status_text)
        except Exception:
            status_code = 0

        if status_code >= 400:
            raise urllib.error.HTTPError(
                target_url,
                status_code,
                f"HTTP {status_code}",
                hdrs=None,
                fp=io.BytesIO(body),
            )

        if not body:
            return None
        body_text = body.decode("utf-8", errors="replace")
        stripped = body_text.lstrip()
        if stripped.startswith("{") or stripped.startswith("["):
            try:
                return json.loads(body_text)
            except Exception:
                pass
        return body_text

    def _proxy_emby_via_curl(
        self,
        *,
        target: str,
        method: str,
        headers: dict[str, str],
        body: bytes | None,
    ) -> tuple[int, str, bytes]:
        cmd: list[str] = [
            "curl",
            "-k",
            "-sS",
            "--max-time",
            "30",
            "-X",
            str(method or "GET").upper(),
            target,
            "-w",
            "\n__HTTP_STATUS__:%{http_code}\n__CONTENT_TYPE__:%{content_type}",
        ]
        for key, value in headers.items():
            if not key or value is None:
                continue
            cmd.extend(["-H", f"{key}: {value}"])
        if body is not None:
            cmd.extend(["--data-binary", "@-"])

        result = subprocess.run(cmd, input=body, capture_output=True, text=False)
        stderr_text = (result.stderr or b"").decode("utf-8", errors="replace").strip()
        if result.returncode != 0:
            raise RuntimeError(f"curl emby proxy failed (exit {result.returncode}): {stderr_text[:300]}")

        raw_output = result.stdout or b""
        status_marker = b"\n__HTTP_STATUS__:"
        content_type_marker = b"\n__CONTENT_TYPE__:"
        status_index = raw_output.rfind(status_marker)
        if status_index < 0:
            raise RuntimeError("curl emby proxy failed: missing HTTP status marker")
        content_type_index = raw_output.rfind(content_type_marker)
        if content_type_index < status_index:
            content_type_index = len(raw_output)

        body_bytes = raw_output[:status_index]
        status_raw = raw_output[status_index + len(status_marker) : content_type_index].strip()
        content_type_raw = b""
        if content_type_index < len(raw_output):
            content_type_raw = raw_output[content_type_index + len(content_type_marker) :].strip()
        status_text = status_raw.decode("utf-8", errors="replace").strip() or "0"
        content_type = content_type_raw.decode("utf-8", errors="replace").strip() or "application/json; charset=utf-8"
        try:
            status_code = int(status_text)
        except Exception:
            status_code = 0
        return status_code, content_type, body_bytes

    def _handle_invite_register(self, code: str) -> None:
        payload = self._read_json_body()
        if payload is None:
            return

        username = str(payload.get("username") or "").strip()
        password = str(payload.get("password") or "")
        self._register_with_invite(code=code, username=username, password=password)

    def _handle_register_api(self) -> None:
        payload = self._read_json_body()
        if payload is None:
            return

        code = str(payload.get("inviteCode") or payload.get("code") or "").strip()
        username = str(payload.get("username") or "").strip()
        password = str(payload.get("password") or "")
        self._register_with_invite(code=code, username=username, password=password)

    def _register_with_invite(self, *, code: str, username: str, password: str) -> None:
        invite_code = str(code or "").strip()
        def fail(status_code: int, payload: dict[str, object], *, action: str, message: str) -> None:
            self._log_event(
                level="warning" if status_code < 500 else "error",
                module="auth",
                action=action,
                message=message,
                user_id=username,
                status=status_code,
                detail={"inviteCode": invite_code, "code": payload.get("code"), "error": payload.get("error")},
            )
            self._send_json(status_code, payload)

        if not invite_code:
            fail(400, {"error": "缺少邀请码", "code": "invite_missing"}, action="register_failed", message="注册失败：缺少邀请码。")
            return

        if len(username) < 2:
            fail(400, {"error": "用户名至少 2 位", "code": "username_invalid"}, action="register_failed", message="注册失败：用户名不合法。")
            return
        if len(password) < 6:
            fail(400, {"error": "密码至少 6 位", "code": "password_invalid"}, action="register_failed", message="注册失败：密码不合法。")
            return

        with STORE_LOCK:
            store = _read_store_unlocked()
            invites = store.get("invites", [])
            index, invite = self._find_invite_by_code(invites, invite_code)

            if invite is None or index is None:
                fail(400, {"error": "邀请码无效", "code": "invite_invalid"}, action="register_failed", message="注册失败：邀请码无效。")
                return

            status = _effective_invite_status(invite)
            if status == "used":
                fail(400, {"error": "邀请码已使用", "code": "invite_used"}, action="register_failed", message="注册失败：邀请码已使用。")
                return
            if status == "expired":
                fail(400, {"error": "邀请码已过期", "code": "invite_expired"}, action="register_failed", message="注册失败：邀请码已过期。")
                return
            if status != "active":
                fail(400, {"error": "邀请码不可用", "code": "invite_invalid"}, action="register_failed", message="注册失败：邀请码不可用。")
                return

            emby_config = _apply_emby_env_overrides(store.get("embyConfig"))
            server_url = str(emby_config.get("serverUrl") or "").strip()
            api_key = str(emby_config.get("apiKey") or "").strip()
            client_name = str(emby_config.get("clientName") or "").strip()
            if not server_url or not api_key:
                fail(
                    400,
                    {"error": "服务端缺少 Emby 配置，请先在管理台保存并同步", "code": "emby_config_missing"},
                    action="register_failed",
                    message="注册失败：后端缺少媒体服务器配置。",
                )
                return

            if not server_url.lower().endswith("/emby"):
                server_url = f"{server_url.rstrip('/')}/emby"

            try:
                created = self._emby_request(
                    base_url=server_url,
                    api_key=api_key,
                    path="/Users/New",
                    method="POST",
                    payload={"Name": username},
                )
                if not isinstance(created, dict) or not created.get("Id"):
                    fail(502, {"error": "Emby 未返回有效用户 ID", "code": "emby_create_failed"}, action="register_failed", message="注册失败：媒体服务器未返回用户 ID。")
                    return

                user_id = str(created.get("Id"))
                self._emby_request(
                    base_url=server_url,
                    api_key=api_key,
                    path=f"/Users/{user_id}/Password",
                    method="POST",
                    payload={
                        "Id": user_id,
                        "CurrentPw": "",
                        "NewPw": password,
                        "ResetPassword": False,
                    },
                )
            except urllib.error.HTTPError as err:
                raw_detail = err.read().decode("utf-8", errors="replace")
                if err.code in (400, 409):
                    fail(
                        409,
                        {
                            "error": "创建用户失败，用户名可能已存在",
                            "code": "user_create_conflict",
                            "detail": raw_detail[:300],
                        },
                        action="register_failed",
                        message="注册失败：用户名可能已存在。",
                    )
                    return
                fail(
                    502,
                    {
                        "error": "Emby 请求失败",
                        "code": "emby_request_failed",
                        "status": err.code,
                        "detail": raw_detail[:300],
                    },
                    action="register_failed",
                    message="注册失败：媒体服务器请求失败。",
                )
                return
            except Exception as err:  # pragma: no cover
                fail(502, {"error": "注册失败", "code": "register_failed", "detail": str(err)}, action="register_failed", message="注册失败：后端异常。")
                return

            invite["status"] = "已用"
            invite["usedAt"] = _now_iso()
            invite["createdUserId"] = user_id
            invite["usedUsername"] = username
            invites[index] = invite
            store["invites"] = invites
            _write_store_unlocked(store)

        server_hint = _public_emby_server_hint(emby_config)
        self._log_event(
            level="info",
            module="auth",
            action="register_success",
            message=f"邀请注册成功：{username}",
            user_id=username,
            status=200,
            detail={"inviteCode": invite_code, "createdUserId": user_id},
        )
        self._log_event(
            level="info",
            module="invite",
            action="invite_used",
            message=f"邀请码 {invite_code} 已被使用。",
            user_id=username,
            status=200,
            detail={"inviteCode": invite_code, "createdUserId": user_id},
        )
        self._send_json(
            200,
            {
                "ok": True,
                "message": "注册成功，可前往 Emby 登录",
                "user": {"id": user_id, "name": username},
                "invite": {
                    "code": invite.get("code") or invite_code,
                    "status": "used",
                    "usedAt": invite.get("usedAt") or "",
                    "usedUsername": invite.get("usedUsername") or "",
                },
                "clientName": client_name,
                "serverHint": server_hint,
            },
        )
    def _proxy_emby(self) -> None:
        base_url = (self.headers.get("X-Emby-Base-Url") or "").strip().rstrip("/")
        api_key = (self.headers.get("X-Emby-Api-Key") or "").strip()
        if not base_url:
            self._send_json(400, {"error": "Missing X-Emby-Base-Url header"})
            return
        if not api_key:
            self._send_json(400, {"error": "Missing X-Emby-Api-Key header"})
            return

        parsed = urllib.parse.urlsplit(self.path)
        upstream_path = parsed.path[len("/api/emby") :]
        if not upstream_path:
            upstream_path = "/"
        if parsed.query:
            upstream_path = f"{upstream_path}?{parsed.query}"
        target = f"{base_url}{upstream_path}"

        body = None
        content_length = self.headers.get("Content-Length")
        if content_length:
            try:
                length = int(content_length)
            except ValueError:
                length = 0
            if length > 0:
                body = self.rfile.read(length)

        request_headers: dict[str, str] = {"X-Emby-Token": api_key}
        for header in PASS_HEADERS:
            value = self.headers.get(header)
            if value:
                request_headers[header] = value

        request = urllib.request.Request(
            target,
            data=body,
            method=self.command,
            headers=request_headers,
        )
        ssl_ctx = ssl._create_unverified_context()

        try:
            with urllib.request.urlopen(request, context=ssl_ctx, timeout=30) as response:
                payload = response.read()
                self.send_response(response.status)
                content_type = response.headers.get("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Type", content_type)
                self.send_header("Cache-Control", "no-store, no-cache, max-age=0")
                self.send_header("Pragma", "no-cache")
                self.send_header("Expires", "0")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                if payload:
                    self.wfile.write(payload)
        except urllib.error.HTTPError as err:
            payload = err.read()
            self._log_event(
                level="warning" if err.code < 500 else "error",
                module="system",
                action="emby_proxy_error",
                message=f"Emby 代理请求失败：HTTP {err.code}",
                status=err.code,
                detail={"targetPath": upstream_path, "method": self.command},
            )
            self.send_response(err.code)
            content_type = err.headers.get("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", "no-store, no-cache, max-age=0")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if payload:
                self.wfile.write(payload)
        except Exception as err:  # pragma: no cover
            if self._should_retry_emby_with_curl(base_url=base_url, err=err):
                try:
                    status_code, content_type, payload = self._proxy_emby_via_curl(
                        target=target,
                        method=self.command,
                        headers=request_headers,
                        body=body,
                    )
                    self.send_response(status_code if status_code > 0 else 502)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Cache-Control", "no-store, no-cache, max-age=0")
                    self.send_header("Pragma", "no-cache")
                    self.send_header("Expires", "0")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    if payload:
                        self.wfile.write(payload)
                    return
                except Exception as fallback_err:
                    self._send_json(
                        502,
                        {
                            "error": "Proxy request failed",
                            "detail": str(fallback_err),
                            "target": target,
                        },
                    )
                    return
            self._send_json(
                502,
                {
                    "error": "Proxy request failed",
                    "detail": str(err),
                    "target": target,
                },
            )

    def _send_json(
        self,
        status: int,
        payload: dict[str, object],
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        request_path = urllib.parse.urlsplit(self.path).path
        if status >= 400 and request_path.startswith("/api/") and not request_path.startswith("/api/logs"):
            self._log_event(
                level="error" if status >= 500 else "warning",
                module="system",
                action="api_error",
                message=str(payload.get("error") or "接口请求失败"),
                status=status,
                detail=redact_sensitive(payload),
            )
        content = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        if extra_headers:
            for key, value in extra_headers.items():
                if key and value is not None:
                    self.send_header(str(key), str(value))
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def _send_text(self, status: int, payload: str) -> None:
        content = payload.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)


class StrmPlaybackHandler(AppHandler):
    """CMS-style Emby web proxy plus restricted signed STRM playback routes."""

    _WEB_PROXY_REQUEST_HEADERS = (
        "Accept",
        "Accept-Language",
        "Authorization",
        "Content-Type",
        "Cookie",
        "Origin",
        "Range",
        "Referer",
        "User-Agent",
        "X-Emby-Authorization",
        "X-Emby-Token",
    )
    _WEB_PROXY_RESPONSE_HEADERS = (
        "Accept-Ranges",
        "Cache-Control",
        "Content-Disposition",
        "Content-Encoding",
        "Content-Range",
        "ETag",
        "Last-Modified",
        "Location",
        "Set-Cookie",
        "WWW-Authenticate",
    )

    def _configured_emby_web_base(self) -> str:
        with STORE_LOCK:
            store = _read_store_unlocked()
            config = _apply_emby_env_overrides(store.get("embyConfig"))
        return _normalize_emby_web_proxy_base(config.get("serverUrl"))

    def _send_web_proxy_error(self, status: int, message: str) -> None:
        payload = json.dumps({"ok": False, "error": message}, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def _forward_emby_web(self) -> None:
        base_url = self._configured_emby_web_base()
        if not base_url:
            self._send_web_proxy_error(503, "STRM 播放反代未配置 Emby 地址，请在 VistaMirror 设置或 APP_EMBY_SERVER_URL 中填写。")
            return

        target = f"{base_url}{self.path if self.path.startswith('/') else '/' + self.path}"
        body: bytes | None = None
        try:
            content_length = int(str(self.headers.get("Content-Length") or "0"))
        except ValueError:
            content_length = 0
        if content_length > 0:
            body = self.rfile.read(content_length)

        headers = {
            header: value
            for header in self._WEB_PROXY_REQUEST_HEADERS
            if (value := self.headers.get(header))
        }
        # urllib forwards response bytes unchanged.  Asking Emby for identity
        # encoding avoids handing a browser gzip/br bytes without the matching
        # decoder metadata and keeps the Web client assets loadable.
        headers["Accept-Encoding"] = "identity"
        request = urllib.request.Request(target, data=body, method=self.command, headers=headers)
        try:
            response = urllib.request.urlopen(request, context=ssl._create_unverified_context(), timeout=45)
        except urllib.error.HTTPError as err:
            response = err
        except Exception as err:
            self._log_event(
                level="warning", module="strm115", action="strm115_emby_web_proxy_failed",
                message="STRM Emby Web 反代连接失败。", detail={"method": self.command, "path": urllib.parse.urlsplit(self.path).path, "error": str(err)[:240]},
            )
            self._send_web_proxy_error(502, "无法连接 Emby，请检查 APP_EMBY_SERVER_URL 与网络连通性。")
            return

        try:
            status = int(getattr(response, "status", None) or response.getcode() or 502)
            self.send_response(status)
            content_type = response.headers.get("Content-Type") or "application/octet-stream"
            self.send_header("Content-Type", content_type)
            content_length_header = response.headers.get("Content-Length")
            if content_length_header:
                self.send_header("Content-Length", content_length_header)
            for header in self._WEB_PROXY_RESPONSE_HEADERS:
                for value in response.headers.get_all(header, []):
                    self.send_header(header, value)
            self.end_headers()
            if self.command != "HEAD":
                while chunk := response.read(128 * 1024):
                    self.wfile.write(chunk)
        finally:
            response.close()

    def _handle_request(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        # Emby's Web assets are relative to /web/. Returning its index HTML at
        # / (urllib follows the upstream redirect) makes those assets hit 404.
        if parsed.path == "/" and self.command in {"GET", "HEAD"}:
            location = "/web/index.html"
            if parsed.query:
                location += "?" + parsed.query
            self.send_response(302)
            self.send_header("Location", location)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if parsed.path.startswith("/d/"):
            if self.command not in {"GET", "HEAD"}:
                self._send_web_proxy_error(405, "STRM 签名链接仅支持 GET 或 HEAD。")
                return
            self._handle_strm115_playback(parsed.path, parsed.query, public_path=True)
            return
        self._forward_emby_web()

    def do_GET(self) -> None:
        self._handle_request()

    def do_HEAD(self) -> None:
        self._handle_request()

    def do_POST(self) -> None:
        self._handle_request()

    def do_PUT(self) -> None:
        self._handle_request()

    def do_PATCH(self) -> None:
        self._handle_request()

    def do_DELETE(self) -> None:
        self._handle_request()


def main() -> None:
    global TELEGRAM_COMMAND_SERVICE, ADMIN_AUTH_SERVICE, COVER_STUDIO_SCHEDULER
    parser = argparse.ArgumentParser(description="Run Emby Pulse local proxy server")
    env_host = str(os.environ.get("APP_HOST") or "").strip() or "127.0.0.1"
    env_port_raw = str(os.environ.get("APP_PORT") or "").strip()
    try:
        env_port = int(env_port_raw) if env_port_raw else 8080
    except ValueError:
        env_port = 8080
    parser.add_argument("--host", default=env_host, help=f"Bind host (default: {env_host})")
    parser.add_argument("--port", default=env_port, type=int, help=f"Bind port (default: {env_port})")
    parser.add_argument("--strm-playback-port", default=max(1, _env_int("APP_STRM_PLAYBACK_PORT", 8099)), type=int, help="Dedicated STRM playback port")
    args = parser.parse_args()

    web_root = RUNTIME_DIR if RUNTIME_DIR.exists() else BASE_DIR
    auth_config = AuthConfig(
        enabled=_env_bool("APP_ADMIN_AUTH_ENABLED", False),
        username=str(os.environ.get("APP_ADMIN_USERNAME") or "").strip(),
        plain_password=str(os.environ.get("APP_ADMIN_PASSWORD") or ""),
        password_hash=str(os.environ.get("APP_ADMIN_PASSWORD_HASH") or "").strip(),
        session_ttl_seconds=max(600, _env_int("APP_ADMIN_SESSION_TTL_SECONDS", 86400)),
        login_max_fails=max(3, _env_int("APP_ADMIN_LOGIN_MAX_FAILS", 5)),
        login_lock_seconds=max(60, _env_int("APP_ADMIN_LOGIN_LOCK_SECONDS", 900)),
    )
    ADMIN_AUTH_SERVICE = AdminAuthService(
        session_file=DATA_DIR / "admin_sessions.json",
        credential_file=DATA_DIR / "admin_auth.json",
        config=auth_config,
    )
    ADMIN_AUTH_SERVICE.validate_startup()

    TELEGRAM_COMMAND_SERVICE = TelegramCommandService(
        store_path=_store_path(),
        event_log_path=PLAYBACK_EVENT_LOG_FILE,
        event_logger=_write_project_event,
        infra_factory=_infra_service,
    )
    TELEGRAM_COMMAND_SERVICE.start()
    HDHIVE_CHECKIN_STOP.clear()
    hdhive_checkin_thread = threading.Thread(target=_hdhive_direct_checkin_loop, name="hdhive-checkin", daemon=True)
    hdhive_checkin_thread.start()
    STRM115_SCHEDULE_STOP.clear()
    strm115_schedule_thread = threading.Thread(target=_strm115_schedule_loop, name="strm115-scheduler", daemon=True)
    strm115_schedule_thread.start()
    HOST_METRICS_SERVICE.start()
    INFRA_AUTO_UPDATE_STOP.clear()
    infra_auto_update_thread = threading.Thread(target=_infra_auto_update_loop, name="infra-auto-update", daemon=True)
    infra_auto_update_thread.start()
    COVER_STUDIO_SCHEDULE_STOP.clear()
    COVER_STUDIO_SCHEDULER = CoverStudioScheduler(
        stop_event=COVER_STUDIO_SCHEDULE_STOP,
        store_lock=STORE_LOCK,
        read_store=_read_store_unlocked,
        write_store=_write_store_unlocked,
        normalize_config=_normalize_cover_studio_config,
        apply_emby_config=_apply_emby_env_overrides,
        build_emby_service=_build_cover_emby_service,
        cover_service=_cover_studio_service(),
        event_logger=_write_project_event,
    )
    COVER_STUDIO_SCHEDULER.start()
    handler_cls = AppHandler
    server = ThreadingHTTPServer((args.host, args.port), handler_cls)
    playback_server = ThreadingHTTPServer((args.host, args.strm_playback_port), StrmPlaybackHandler)
    playback_thread = threading.Thread(target=playback_server.serve_forever, name="strm115-playback", daemon=True)
    playback_thread.start()
    _record_service_start(str(args.host), int(args.port))
    atexit.register(_record_service_stop, "atexit")
    print(f"Emby Pulse local server running at http://{args.host}:{args.port}")
    print(f"STRM Emby proxy and playback listener running at http://{args.host}:{args.strm_playback_port}/ (signed routes: /d/)")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        HOST_METRICS_SERVICE.stop()
        INFRA_AUTO_UPDATE_STOP.set()
        HDHIVE_CHECKIN_STOP.set()
        STRM115_SCHEDULE_STOP.set()
        COVER_STUDIO_SCHEDULE_STOP.set()
        server.server_close()
        playback_server.shutdown()
        playback_server.server_close()
        if TELEGRAM_COMMAND_SERVICE is not None:
            TELEGRAM_COMMAND_SERVICE.stop()
        _record_service_stop("shutdown")


if __name__ == "__main__":
    main()
