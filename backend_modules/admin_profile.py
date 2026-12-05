from __future__ import annotations

import base64
import binascii
import hashlib
import io
import json
import os
import tempfile
import threading
import unicodedata
from pathlib import Path
from typing import Any

from PIL import Image, ImageOps, UnidentifiedImageError


MAX_AVATAR_BYTES = 2 * 1024 * 1024
MAX_AVATAR_ENCODED = ((MAX_AVATAR_BYTES + 2) // 3) * 4
MAX_PROFILE_BODY = MAX_AVATAR_ENCODED + 4096
MAX_AVATAR_PIXELS = 16_000_000
PRESET_IDS = frozenset({"default", "sky", "breeze", "sun", "night", "mint"})
DEFAULT_AVATAR = {"kind": "preset", "id": "default"}


def _nickname(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("请输入有效的昵称。")
    cleaned = value.strip()
    if len(cleaned) > 24 or any(unicodedata.category(char) in {"Cc", "Cs"} for char in cleaned):
        raise ValueError("昵称最多 24 个字符，且不能包含控制字符。")
    return cleaned


def _normalize_upload(value: Any) -> dict[str, str]:
    if not isinstance(value, str) or not value:
        raise ValueError("请选择要上传的头像。")
    if len(value) > MAX_AVATAR_ENCODED:
        raise ValueError("头像文件不能超过 2 MB。")
    try:
        raw = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as error:
        raise ValueError("头像文件编码无效。") from error
    if len(raw) > MAX_AVATAR_BYTES:
        raise ValueError("头像文件不能超过 2 MB。")

    prepared = io.BytesIO()
    try:
        with Image.open(io.BytesIO(raw)) as source:
            if source.format not in {"JPEG", "PNG", "WEBP"}:
                raise ValueError("头像仅支持 JPG、PNG 和 WebP。")
            if source.width * source.height > MAX_AVATAR_PIXELS:
                raise ValueError("头像像素过多，请缩小图片后重试。")
            image = ImageOps.exif_transpose(source).convert("RGBA")
            ImageOps.fit(image, (256, 256), method=Image.Resampling.LANCZOS).save(prepared, "WEBP", quality=86)
    except Image.DecompressionBombError as error:
        raise ValueError("头像像素过多，请缩小图片后重试。") from error
    except (UnidentifiedImageError, OSError, SyntaxError) as error:
        raise ValueError("无法读取这张图片，请选择有效的 JPG、PNG 或 WebP 文件。") from error

    content = prepared.getvalue()
    return {"kind": "upload", "data": base64.b64encode(content).decode("ascii"), "revision": hashlib.sha256(content).hexdigest()[:16]}


class AdminProfileStore:
    """Presentation data for the instance's single administrator, independent of login credentials."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.Lock()

    @staticmethod
    def _public(row: dict[str, Any], *, username: str, editable: bool) -> dict[str, Any]:
        avatar = row["avatar"]
        if avatar["kind"] == "upload":
            avatar = {"kind": "upload", "url": "/api/auth/profile/avatar?v=" + avatar["revision"]}
        return {"username": username, "role": "管理员", "nickname": row["nickname"], "avatar": avatar, "editable": editable}

    def read(self, *, username: str, editable: bool) -> dict[str, Any]:
        if not editable:
            return self._public({"nickname": "", "avatar": DEFAULT_AVATAR}, username=username, editable=False)
        with self._lock:
            return self._public(self._read_unlocked(), username=username, editable=True)

    def save(self, payload: dict[str, Any], *, username: str) -> dict[str, Any]:
        name = _nickname(payload.get("nickname"))
        option = payload.get("avatar")
        if not isinstance(option, dict):
            raise ValueError("请选择有效的头像。")
        kind = option.get("kind")
        if kind == "preset":
            preset = option.get("id")
            if not isinstance(preset, str) or preset not in PRESET_IDS:
                raise ValueError("请选择有效的预设头像。")
            avatar = {"kind": "preset", "id": preset}
        elif kind == "upload":
            avatar = _normalize_upload(option.get("data"))
        elif kind == "keep":
            avatar = None
        else:
            raise ValueError("请选择有效的头像。")

        with self._lock:
            row = {"nickname": name, "avatar": self._read_unlocked()["avatar"] if avatar is None else avatar}
            self._write_unlocked(row)
        return self._public(row, username=username, editable=True)

    def avatar_bytes(self) -> bytes | None:
        with self._lock:
            avatar = self._read_unlocked()["avatar"]
        if avatar["kind"] == "upload":
            return base64.b64decode(avatar["data"], validate=True)
        return None

    def _read_unlocked(self) -> dict[str, Any]:
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {"nickname": "", "avatar": dict(DEFAULT_AVATAR)}
        except ValueError as error:
            raise OSError("管理员资料文件内容无效。") from error
        try:
            name, avatar = _nickname(raw["nickname"]), raw["avatar"]
            if avatar["kind"] == "preset" and avatar["id"] in PRESET_IDS:
                return {"nickname": name, "avatar": {"kind": "preset", "id": avatar["id"]}}
            if avatar["kind"] == "upload":
                image = base64.b64decode(avatar["data"], validate=True)
                if image:
                    revision = hashlib.sha256(image).hexdigest()[:16]
                    return {"nickname": name, "avatar": {"kind": "upload", "data": avatar["data"], "revision": revision}}
        except (KeyError, TypeError, ValueError, binascii.Error):
            pass
        raise OSError("管理员资料文件内容无效。")

    def _write_unlocked(self, row: dict[str, Any]) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self._path.parent, prefix=".admin-profile-", delete=False) as file:
                temporary = Path(file.name)
                json.dump(row, file, ensure_ascii=False)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, self._path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
