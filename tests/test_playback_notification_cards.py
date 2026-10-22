import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from backend_modules.notification_event_factory import PlaybackNotificationEventFactory
from backend_modules.notification_platform import (
    NotificationDispatchService, build_notification_preview,
    default_notification_event_templates, normalize_notification_config, _previous_playback_template,
)
from backend_modules.playback_notification_card import build_playback_buttons, sanitize_notification_markup
from backend_modules.playback_watch_tracker import PlaybackWatchTracker
from backend_modules.telegram_sender import TelegramSender
from backend_modules.webhook_receiver import detect_playback_action


def pick(payload, paths):
    for path in paths:
        node = payload
        for key in path:
            node = node.get(key) if isinstance(node, dict) else None
        if node is not None and node != "":
            return str(node)
    return ""


class PlaybackCardsTests(unittest.TestCase):
    def card(self, action="start", episode=True, overview="本集内容", series_overview="整部剧内容", rating=7.0, **overrides):
        item = {"Id": "item", "Type": "Episode" if episode else "Movie", "Name": "苹果有毒" if episode else "流浪地球2",
                "ProductionYear": 2023, "RunTimeTicks": 1440 * 10_000_000,
                "Overview": overview, "ParentIndexNumber": 1, "IndexNumber": 29, "CommunityRating": 6.0}
        if episode:
            item.update(SeriesId="series", SeriesName="光阴之外", SeriesPrimaryImageTag="series-tag", ImageTags={"Primary": "episode-tag"})
        else:
            item["CommunityRating"] = rating
        payload = {"Item": item, "UserName": "Alice", "Client": "SenPlayer", "DeviceName": "iPhone11",
                   "PositionTicks": 204 * 10_000_000, "Date": "2026-10-12T21:15:00", "PlaybackInfo": {"PlayMethod": "DirectPlay"}}
        payload.update(overrides)
        factory = PlaybackNotificationEventFactory(
            fetch_session_detail=lambda **kw: {}, extract_item_id=lambda p: "item",
            fetch_item_detail=lambda **kw: {"Id": "series", "Type": "Series", "Name": "光阴之外", "Overview": series_overview, "CommunityRating": rating} if kw["item_id"] == "series" else item,
            pick_first_value=pick, safe_float=lambda v: float(v) if v not in (None, "") else None,
            build_item_urls=lambda **kw: ("https://example.test/poster", "https://example.test/detail"),
            format_hms=lambda s: f"{s//60:02d}:{s%60:02d}", shorten_caption=lambda s:s, shorten_overview=lambda s:s,
        )
        return factory.build(payload, action=action, event_name=f"playback.{action}", emby_config={}, bot_config={"showIp": False}, watch_seconds=60 if action == "stop" else None)

    def test_all_eight_cards_have_full_start_and_compact_followups(self):
        for episode in (True, False):
            for action in ("start", "pause", "resume", "stop"):
                with self.subTest(episode=episode, action=action):
                    card = self.card(action, episode)
                    text = card["caption"]
                    self.assertIn("光阴之外\n第 1 季 · 第 29 集 · 苹果有毒" if episode else "流浪地球2（2023）", text)
                    self.assertIn("SenPlayer · iPhone11", text)
                    self.assertNotIn("Direct Play", text)
                    if action == "start":
                        self.assertIn("播放用户：Alice", text)
                        self.assertIn("本集简介" if episode else "剧情简介", text)
                        self.assertIn("剧集评分：⭐ 7.0" if episode else "影片评分：⭐ 7.0", text)
                    else:
                        self.assertNotIn("简介", text)
                        self.assertNotIn("评分", text)
                    if action == "stop":
                        self.assertIn("停止位置：03:24 / 24:00 · 14%", text)
                        self.assertIn("本次观看：1 分", text)
                        self.assertNotIn("已看完", text)

    def test_episode_fallback_is_explicitly_series_synopsis(self):
        card = self.card(overview="")
        self.assertIn("📖 剧集简介\n整部剧内容", card["caption"])
        self.assertNotIn("本集简介", card["caption"])

    def test_missing_metadata_is_omitted_not_invented(self):
        card = self.card(overview="", series_overview="", rating=None, PositionTicks=None, Client="", DeviceName="", UserName="")
        text = card["caption"]
        for label in ("评分", "简介", "播放进度", "未知用户", "设备", "暂无"):
            self.assertNotIn(label, text)

    def test_synopsis_is_limited_to_120_characters(self):
        text = self.card(overview="文" * 300)["templatePayload"]["overview_line"]
        self.assertEqual(len(text.split("\n", 1)[1]), 120)
        self.assertTrue(text.endswith("…"))

    def test_preview_supports_movie_and_episode_for_all_events(self):
        defaults = default_notification_event_templates()["telegram"]
        for action in ("start", "pause", "resume", "stop"):
            for sample in ("default", "movie"):
                preview = build_notification_preview(channel="telegram", event_key=f"playback.{action}", template=defaults[f"playback.{action}"], sample_key=sample)
                self.assertEqual(preview["missingVariables"], [])
                self.assertIn("光阴之外" if sample == "default" else "流浪地球2", preview["previewText"])

    def test_known_old_defaults_upgrade_without_overwriting_custom_templates(self):
        raw = {"templates": {"telegram": {"playback.start": _previous_playback_template(), "playback.stop": "自定义 {{title}}"}}}
        result = normalize_notification_config(raw)
        self.assertIn("playback_summary_line", result["templates"]["telegram"]["playback.start"])
        self.assertEqual(result["templates"]["telegram"]["playback.stop"], "自定义 {{title}}")

    def test_buttons_hide_invalid_links_and_contain_no_credentials(self):
        markup = build_playback_buttons(web_base="https://emby.test", detail_url="https://emby.test/detail", history_url="https://vm.test/?view=logs")
        self.assertEqual([b["text"] for b in markup["inline_keyboard"][0]], ["打开 Emby", "影片详情", "播放历史"])
        self.assertIsNone(build_playback_buttons(web_base="javascript:bad", detail_url="https://user:secret@emby.test", history_url="/relative"))

    def test_container_hostname_is_hidden_but_lan_url_and_other_buttons_remain(self):
        markup = build_playback_buttons(web_base="http://192.168.5.9:8096", detail_url="http://192.168.5.9:8096/web/index.html#!/item?id=1",
                                        history_url="http://88a48e53036d:8091/?view=logs&user=Alice")
        self.assertEqual([b["text"] for b in markup["inline_keyboard"][0]], ["打开 Emby", "影片详情"])
        self.assertIsNone(build_playback_buttons(history_url="http://localhost:8091/?view=logs"))

    def test_dispatch_filters_invalid_urls_without_dropping_callbacks(self):
        markup = {"inline_keyboard": [[{"text":"无效","url":"http://88a48e53036d:8091/"},
            {"text":"有效","url":"http://192.168.5.9:18091/"}], [{"text":"返回","callback_data":"menu"}]]}
        self.assertEqual(sanitize_notification_markup(markup)["inline_keyboard"], [
            [{"text":"有效","url":"http://192.168.5.9:18091/"}], [{"text":"返回","callback_data":"menu"}]])

    def test_rejected_button_retries_each_transport_without_losing_body(self):
        for kind in ("text", "photo_file", "photo_url"):
            with self.subTest(kind=kind):
                sender = Mock()
                method = {"text":sender.send_text,"photo_file":sender.send_photo_file,"photo_url":sender.send_photo}[kind]
                method.side_effect = [RuntimeError("Telegram 请求失败（HTTP 400）：Bad Request: inline keyboard button URL is invalid: Wrong HTTP URL"), None]
                context = {"replyMarkup":build_playback_buttons(web_base="https://emby.test")}
                if kind == "photo_file": context["photoBytes"] = b"jpeg"
                if kind == "photo_url": context["photoUrl"] = "https://img.test/poster"
                result = NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(
                    config={"botToken":"fixture","chatId":"1"},text="通知正文",context=context)
                self.assertEqual(result["status"], "sent")
                self.assertEqual(method.call_count, 2)
                self.assertIsNone(method.call_args.kwargs["reply_markup"])
                self.assertEqual(method.call_args.kwargs.get("text", method.call_args.kwargs.get("caption")), "通知正文")

    def test_network_timeout_does_not_retry_uncertain_text_delivery(self):
        sender = Mock()
        sender.send_text.side_effect = RuntimeError("Telegram 网络错误：timeout")
        with self.assertRaises(RuntimeError):
            NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(
                config={"botToken":"fixture","chatId":"1"},text="正文",
                context={"replyMarkup":build_playback_buttons(web_base="https://emby.test")})
        self.assertEqual(sender.send_text.call_count, 1)

    def test_photo_upload_failure_preserves_poster_and_buttons_on_url_retry(self):
        sender = Mock()
        sender.send_photo_file.side_effect = RuntimeError("upload failed")
        markup = build_playback_buttons(web_base="https://emby.test")
        result = NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(
            config={"botToken": "fixture", "chatId": "1"}, text="开始播放",
            context={"photoBytes": b"jpeg", "photoUrl": "https://img.test/series?tag=one", "replyMarkup": markup})
        self.assertEqual(result["mode"], "photo_url")
        self.assertEqual(sender.send_photo.call_args.kwargs["photo_url"], "https://img.test/series?tag=one")
        self.assertEqual(sender.send_photo.call_args.kwargs["reply_markup"], markup)
        sender.send_text.assert_not_called()

    def test_oversized_custom_caption_preserves_full_text(self):
        sender = Mock()
        text = "长" * 1100
        result = NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(
            config={"botToken": "fixture", "chatId": "1"}, text=text,
            context={"photoBytes": b"jpeg", "photoUrl": "https://img.test/poster"})
        self.assertEqual(result["mode"], "text")
        sender.send_photo_file.assert_not_called()
        self.assertEqual(sender.send_text.call_args.kwargs["text"], text)

    def test_url_photo_transport_keeps_all_buttons(self):
        sender = TelegramSender()
        sender._api_request_compat = Mock()
        markup = build_playback_buttons(web_base="https://emby.test", detail_url="https://emby.test/detail")
        sender.send_photo(token="fixture", chat_id="1", photo_url="https://img.test/poster", caption="通知", reply_markup=markup)
        self.assertEqual(sender._api_request_compat.call_args.kwargs["payload"]["reply_markup"], markup)


class WatchDurationTests(unittest.TestCase):
    def setUp(self):
        self.now = 1000.0
        self.tracker = PlaybackWatchTracker(clock=lambda: self.now)

    def record(self, action, delta=0, **kw):
        self.now += delta
        values = {"session_id": "session", "item_id": "item", "user": "Alice", "payload": {}}
        values.update(kw)
        return self.tracker.record(action=action, **values)

    def test_excludes_pause_and_ignores_position_changes(self):
        self.record("start", payload={"PositionTicks": 10_000_000 * 1000})
        self.record("pause", 30)
        self.record("resume", 60)
        result = self.record("stop", 20, payload={"PositionTicks": 10_000_000 * 9000})
        self.assertEqual(result, 50)

    def test_missing_start_session_or_intermediate_pause_hides_duration(self):
        self.assertIsNone(self.record("stop", 100))
        self.record("start", session_id="")
        self.assertIsNone(self.record("stop", 20, session_id=""))
        self.record("start")
        self.record("resume", 10)
        self.assertIsNone(self.record("stop", 10))

    def test_separates_concurrent_devices_and_items(self):
        self.record("start")
        self.record("start", 10, session_id="other")
        self.assertEqual(self.record("stop", 20), 30)
        self.assertEqual(self.record("stop", 10, session_id="other"), 30)

    def test_duplicate_pause_does_not_add_paused_time(self):
        self.record("start")
        self.record("pause", 30)
        self.record("pause", 10)
        self.record("resume", 20)
        self.assertEqual(self.record("stop", 5), 35)

    def test_out_of_order_or_mixed_timestamps_hide_duration(self):
        self.record("start", payload={"Date": "2026-10-12T21:00:00+08:00"})
        self.record("pause", payload={"Date": "2026-10-12T20:59:00+08:00"})
        self.assertIsNone(self.record("stop", payload={"Date": "2026-10-12T21:01:00+08:00"}))
        self.record("start", payload={"Date": "2026-10-12T21:00:00+08:00"})
        self.assertIsNone(self.record("stop", 10))

    def test_expired_or_unclosed_session_does_not_report_invented_duration(self):
        self.record("start")
        self.assertIsNone(self.record("stop", 13 * 3600))
        self.record("start")
        self.record("start", 60)
        self.assertIsNone(self.record("stop", 10))


class PlaybackWebhookIntegrationTests(unittest.TestCase):
    def test_lan_request_origin_wins_over_container_fallback_hostname(self):
        import dev_server
        handler = dev_server.AppHandler.__new__(dev_server.AppHandler)
        handler.headers = {"Host":"192.168.5.9:18091"}
        handler.server = SimpleNamespace(server_name="88a48e53036d", server_port=8091)
        with patch.object(handler,"_resolve_manual_public_origin",return_value=("","")), \
             patch.object(dev_server,"_guess_public_origins_from_store",return_value=[]):
            self.assertEqual(handler._resolve_public_origin(), "http://192.168.5.9:18091")
        handler.headers = {"Host":"internal","X-Forwarded-Host":"vm.example.com","X-Forwarded-Proto":"https"}
        with patch.object(handler,"_resolve_manual_public_origin",return_value=("","")), \
             patch.object(dev_server,"_guess_public_origins_from_store",return_value=[]):
            self.assertEqual(handler._resolve_public_origin(), "https://vm.example.com")
    def test_emby_unpause_aliases_are_resume_and_pause_stays_pause(self):
        for field in ("Event", "NotificationType", "Action"):
            for name in ("playback.unpause", "PlaybackUnpause", "PlaybackUnpaused", "取消暂停", "playback.resume"):
                with self.subTest(field=field, name=name):
                    self.assertEqual(detect_playback_action({field:name}, ""), "resume")
        self.assertEqual(detect_playback_action({"Event":"playback.pause"}, "playback.pause"), "pause")

    def test_webhook_uses_start_only_poster_three_buttons_and_net_duration(self):
        import dev_server
        sender = Mock()
        handler = dev_server.AppHandler.__new__(dev_server.AppHandler)
        handler._mark_webhook_received = Mock()
        handler._record_webhook_status = Mock()
        handler._send_json = Mock()
        handler._log_event = Mock()
        handler._resolve_public_origin = lambda: "https://vm.test"
        handler._resolve_playback_notification_image_assets = Mock(return_value={
            "posterUrl": "https://img.test/series?tag=one", "photoPayload": {"photoBytes": b"jpeg"}})
        fixtures = PlaybackCardsTests()
        watches = []
        def build(payload, **kwargs):
            watches.append(kwargs["watch_seconds"])
            return fixtures.card(kwargs["action"])
        handler._build_playback_payload = build
        handler._should_dedupe_webhook = Mock(return_value=False)
        config = normalize_notification_config({"channels": {"telegram": {"enabled": True, "botToken": "fixture", "chatId": "1"}},
            "routes": {"telegram": {"playback.start": True, "playback.pause": False, "playback.resume": False, "playback.stop": True}},
            "runtime": {"playback": {"showIp": False}}})
        now = [1000]
        tracker = PlaybackWatchTracker(clock=lambda: now[0])
        with patch.dict("os.environ", {"BOT_WEBHOOK_TOKEN": "fixture"}), \
             patch.object(dev_server, "_read_store_unlocked", return_value={"notificationConfig": config}), \
             patch.object(dev_server, "_apply_notification_env_overrides", return_value=config), \
             patch.object(dev_server, "_apply_emby_env_overrides", return_value={"serverUrl": "https://emby.test"}), \
             patch.object(dev_server, "PLAYBACK_WATCH_TRACKER", tracker), \
             patch.object(dev_server, "TELEGRAM_SENDER", sender), \
             patch.object(dev_server, "append_playback_event"):
            for event, elapsed, duplicate in (("playback.start", 0, False), ("playback.pause", 30, False),
                ("playback.unpause", 60, False), ("playback.pause", 5, True), ("playback.stop", 30, False)):
                now[0] += elapsed
                handler._should_dedupe_webhook.return_value = duplicate
                handler._read_object_body = lambda event=event: {"Event": event, "SessionId": "s1", "ItemId": "item", "User": {"Name":"Alice"}}
                handler._handle_emby_webhook("token=fixture")
        self.assertEqual(watches, [None, 35])
        self.assertEqual(handler._resolve_playback_notification_image_assets.call_count, 2)
        self.assertEqual(sender.send_photo_file.call_count, 2)
        self.assertEqual(sender.send_text.call_count, 0)
        markup = sender.send_photo_file.call_args.kwargs["reply_markup"]
        self.assertEqual([b["text"] for b in markup["inline_keyboard"][0]], ["打开 Emby", "影片详情", "播放历史"])
        self.assertEqual(markup["inline_keyboard"][0][-1]["url"], "https://vm.test/?view=logs&user=Alice")


if __name__ == "__main__":
    unittest.main()
