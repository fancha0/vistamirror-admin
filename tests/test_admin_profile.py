from __future__ import annotations

import base64
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from PIL import Image

from backend_modules.admin_profile import AdminProfileStore, MAX_AVATAR_ENCODED


def image_bytes(fmt: str = "PNG", size: tuple[int, int] = (320, 160)) -> bytes:
    out = io.BytesIO()
    Image.new("RGB", size, (76, 126, 189)).save(out, fmt)
    return out.getvalue()


class AdminProfileTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "admin_profile.json"
        self.store = AdminProfileStore(self.path)

    def test_old_instances_read_defaults_without_creating_a_file(self) -> None:
        result = self.store.read(username="owner", editable=True)
        self.assertEqual(result, {"username": "owner", "role": "管理员", "nickname": "", "avatar": {"kind": "preset", "id": "default"}, "editable": True})
        self.assertFalse(self.path.exists())

    def test_profile_persists_independently_of_username_and_supplied_role(self) -> None:
        self.store.save({"nickname": "  星夜  ", "avatar": {"kind": "preset", "id": "night"}, "role": "root", "username": "guest"}, username="owner")
        result = AdminProfileStore(self.path).read(username="new-owner", editable=True)
        self.assertEqual(result["nickname"], "星夜")
        self.assertEqual(result["username"], "new-owner")
        self.assertEqual(result["role"], "管理员")
        self.assertEqual(result["avatar"]["id"], "night")

    def test_read_only_profile_exposes_default_presentation(self) -> None:
        self.store.save({"nickname": "已保存", "avatar": {"kind": "preset", "id": "mint"}}, username="owner")
        result = self.store.read(username="admin", editable=False)
        self.assertEqual(result["nickname"], "")
        self.assertEqual(result["avatar"]["id"], "default")
        self.assertFalse(result["editable"])

    def test_upload_is_transformed_and_keep_preserves_avatar_revision(self) -> None:
        result = self.store.save({"nickname": "头像", "avatar": {"kind": "upload", "data": base64.b64encode(image_bytes()).decode()}}, username="owner")
        self.assertRegex(result["avatar"]["url"], r"^/api/auth/profile/avatar\?v=[a-f0-9]{16}$")
        self.assertNotIn("data", result["avatar"])
        with Image.open(io.BytesIO(self.store.avatar_bytes())) as avatar:
            self.assertEqual((avatar.format, avatar.size, avatar.n_frames), ("WEBP", (256, 256), 1))
        renamed = self.store.save({"nickname": "新版", "avatar": {"kind": "keep"}}, username="owner")
        self.assertEqual(renamed["avatar"], result["avatar"])
        self.store.save({"nickname": "新版", "avatar": {"kind": "preset", "id": "default"}}, username="owner")
        self.assertIsNone(self.store.avatar_bytes())

    def test_invalid_uploads_do_not_overwrite_the_saved_profile(self) -> None:
        self.store.save({"nickname": "现有资料", "avatar": {"kind": "preset", "id": "sky"}}, username="owner")
        original = self.path.read_bytes()
        bad = ("!bad-base64", base64.b64encode(b"<svg></svg>").decode(), base64.b64encode(image_bytes("GIF")).decode(), "A" * (MAX_AVATAR_ENCODED + 1))
        for value in bad:
            with self.assertRaises(ValueError):
                self.store.save({"nickname": "失败", "avatar": {"kind": "upload", "data": value}}, username="owner")
            self.assertEqual(self.path.read_bytes(), original)

    def test_rejects_unrecognized_presets_nickname_limits_and_excessive_image_pixels(self) -> None:
        for value in ("😀" * 25, "name\x00bad"):
            with self.assertRaises(ValueError):
                self.store.save({"nickname": value, "avatar": {"kind": "keep"}}, username="owner")
        with self.assertRaises(ValueError):
            self.store.save({"nickname": "test", "avatar": {"kind": "preset", "id": "../other"}}, username="owner")
        with patch("backend_modules.admin_profile.MAX_AVATAR_PIXELS", 100), self.assertRaisesRegex(ValueError, "头像像素过多"):
            self.store.save({"nickname": "test", "avatar": {"kind": "upload", "data": base64.b64encode(image_bytes()).decode()}}, username="owner")
        self.assertFalse(self.path.exists())

    def test_failed_replace_cleans_up_temporary_file(self) -> None:
        self.store.save({"nickname": "原值", "avatar": {"kind": "preset", "id": "mint"}}, username="owner")
        with patch("backend_modules.admin_profile.os.replace", side_effect=OSError("disk error")), self.assertRaises(OSError):
            self.store.save({"nickname": "新值", "avatar": {"kind": "keep"}}, username="owner")
        self.assertEqual(json.loads(self.path.read_text())["nickname"], "原值")
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])
