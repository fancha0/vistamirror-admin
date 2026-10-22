import json
import os
import io
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import dev_server

from backend_modules.moviepilot_config import (
    apply_moviepilot_env_overrides,
    default_moviepilot_config,
    env_managed_moviepilot_fields,
    merge_moviepilot_config_for_save,
    public_moviepilot_config,
    validate_moviepilot_config,
)
from backend_modules.moviepilot_service_adapter import (
    MoviePilotHttpError,
    MoviePilotServiceError,
    MoviePilotServiceAdapter,
)
from backend_modules.ai_tools.moviepilot_tool import MoviePilotTool


class MoviePilotConfigTests(unittest.TestCase):
    def test_public_config_never_returns_api_token(self):
        public = public_moviepilot_config(
            {
                "enabled": True,
                "baseUrl": "http://moviepilot:3001",
                "apiToken": "secret-token",
                "timeoutSeconds": 20,
            }
        )

        self.assertNotIn("apiToken", public)
        self.assertTrue(public["hasApiToken"])
        self.assertEqual("http://moviepilot:3001", public["baseUrl"])

    def test_blank_token_update_preserves_existing_token(self):
        merged = merge_moviepilot_config_for_save(
            {
                "enabled": True,
                "baseUrl": "http://moviepilot:3001",
                "apiToken": "saved-token",
                "timeoutSeconds": 12,
            },
            {"baseUrl": "http://moviepilot:3001", "apiToken": ""},
        )

        self.assertEqual("saved-token", merged["apiToken"])

    @patch.dict(
        os.environ,
        {
            "MOVIEPILOT_ENABLED": "true",
            "MOVIEPILOT_BASE_URL": "https://mp.example",
            "MOVIEPILOT_API_TOKEN": "environment-token",
            "MOVIEPILOT_TIMEOUT_SECONDS": "18",
        },
        clear=True,
    )
    def test_environment_overrides_are_applied_and_reported(self):
        effective = apply_moviepilot_env_overrides(default_moviepilot_config())

        self.assertTrue(effective["enabled"])
        self.assertEqual("https://mp.example", effective["baseUrl"])
        self.assertEqual("environment-token", effective["apiToken"])
        self.assertEqual(18, effective["timeoutSeconds"])
        self.assertEqual(
            {"enabled", "baseUrl", "apiToken", "timeoutSeconds"},
            set(env_managed_moviepilot_fields()),
        )

    def test_enabled_config_requires_api_url_and_token(self):
        _, error = validate_moviepilot_config(
            {"enabled": True, "baseUrl": "", "apiToken": ""}
        )

        self.assertEqual("请填写 MoviePilot 地址。", error)


class MoviePilotServiceAdapterTests(unittest.TestCase):
    def _adapter(self, transport):
        return MoviePilotServiceAdapter(
            {
                "enabled": True,
                "baseUrl": "https://mp.example",
                "apiToken": "test-token",
                "timeoutSeconds": 9,
            },
            transport=transport,
        )

    def test_discovery_marks_only_safe_read_tools(self):
        def transport(method, url, headers, payload, timeout):
            self.assertEqual("GET", method)
            self.assertEqual("https://mp.example/api/v1/mcp/tools", url)
            self.assertEqual("test-token", headers["X-API-KEY"])
            self.assertIsNone(payload)
            self.assertEqual(9, timeout)
            return {
                "tools": [
                    {"name": "list_subscriptions", "description": "Read subscriptions"},
                    {"name": "query_tasks", "description": "Read tasks"},
                    {"name": "create_subscription", "description": "Write subscription"},
                    {"name": "run_task", "description": "Run task"},
                ]
            }

        tools = self._adapter(transport).discover_tools()

        self.assertEqual(
            {
                "list_subscriptions": True,
                "query_tasks": True,
                "create_subscription": False,
                "run_task": False,
            },
            {tool["name"]: tool["readOnly"] for tool in tools},
        )

    def test_query_subscribes_is_read_only_but_subscription_mutations_are_not(self):
        def transport(method, url, headers, payload, timeout):
            return {
                "tools": [
                    {"name": "query_subscribes", "description": "Query subscription status"},
                    {"name": "search_subscribe", "description": "Search and download resources"},
                    {"name": "add_subscribe", "description": "Add a subscription"},
                    {"name": "custom_lookup", "annotations": {"readOnlyHint": True}},
                ]
            }

        tools = self._adapter(transport).discover_tools()

        self.assertEqual(
            {
                "query_subscribes": True,
                "search_subscribe": False,
                "add_subscribe": False,
                "custom_lookup": True,
            },
            {tool["name"]: tool["readOnly"] for tool in tools},
        )

    def test_query_uses_mcp_gateway_for_a_safe_tool(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, url, headers, payload, timeout))
            if method == "GET":
                return {"tools": [{"name": "list_subscriptions", "description": "Subscriptions"}]}
            return {"data": [{"title": "Example"}]}

        result = self._adapter(transport).query_first_read_tool(["subscription"])

        self.assertTrue(result["ok"])
        self.assertEqual("list_subscriptions", result["tool"])
        self.assertEqual(2, len(requests))
        method, url, headers, payload, timeout = requests[1]
        self.assertEqual("POST", method)
        self.assertEqual("https://mp.example/api/v1/mcp/tools/call", url)
        self.assertEqual("test-token", headers["X-API-KEY"])
        self.assertEqual({"name": "list_subscriptions", "arguments": {}}, payload)
        self.assertEqual(9, timeout)

    def test_query_subscriptions_matches_moviepilot_query_subscribes(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, payload))
            if method == "GET":
                return {"tools": [{"name": "query_subscribes", "description": "Query subscription status"}]}
            return {"content": [{"type": "text", "text": "订阅列表"}]}

        result = self._adapter(transport).query_first_read_tool(
            ("subscription", "subscriptions", "subscribe", "订阅")
        )

        self.assertTrue(result["ok"])
        self.assertEqual("query_subscribes", result["tool"])
        self.assertEqual(("POST", {"name": "query_subscribes", "arguments": {}}), requests[1])

    def test_read_tool_call_retries_only_422_with_tool_name_payload(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, payload))
            if method == "GET":
                return {"tools": [{"name": "query_subscribes", "description": "Query subscriptions"}]}
            if len(requests) == 2:
                raise MoviePilotHttpError(422)
            return {"content": [{"type": "text", "text": "订阅列表"}]}

        result = self._adapter(transport).query_first_read_tool(("subscription",))

        self.assertTrue(result["ok"])
        self.assertEqual(
            [
                ("POST", {"name": "query_subscribes", "arguments": {}}),
                ("POST", {"tool_name": "query_subscribes", "arguments": {}}),
            ],
            requests[1:],
        )

    def test_read_tool_call_does_not_retry_non_validation_http_errors(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, payload))
            if method == "GET":
                return {"tools": [{"name": "query_subscribes", "description": "Query subscriptions"}]}
            raise MoviePilotHttpError(401)

        with self.assertRaises(MoviePilotHttpError) as captured:
            self._adapter(transport).query_first_read_tool(("subscription",))

        self.assertEqual(401, captured.exception.status_code)
        self.assertEqual(2, len(requests))

    def test_search_uses_safe_media_search_tool_with_its_keyword_field(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, payload))
            if method == "GET":
                return {
                    "tools": [
                        {"name": "search_subscribe", "description": "Search and download"},
                        {
                            "name": "search_media",
                            "description": "Search movie and TV metadata",
                            "inputSchema": {"properties": {"keyword": {"type": "string"}}},
                        },
                    ]
                }
            return {"content": [{"type": "text", "text": "搜索结果：仙逆"}]}

        result = self._adapter(transport).query_search_tool("仙逆")

        self.assertTrue(result["ok"])
        self.assertEqual("search_media", result["tool"])
        self.assertEqual(
            ("POST", {"name": "search_media", "arguments": {"keyword": "仙逆"}}),
            requests[1],
        )

    def test_existing_api_v1_base_url_is_not_duplicated(self):
        adapter = MoviePilotServiceAdapter(
            {
                "enabled": True,
                "baseUrl": "https://mp.example/api/v1",
                "apiToken": "test-token",
            }
        )

        self.assertEqual("https://mp.example/api/v1", adapter.api_base_url)

    def test_normalize_search_results_reads_mcp_text_json_and_filters_urls(self):
        rows = MoviePilotServiceAdapter.normalize_search_results(
            {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            [
                                {
                                    "title": "仙逆",
                                    "original_title": "Renegade Immortal",
                                    "year": "2023-09-25",
                                    "type": "电视剧",
                                    "vote_average": 8.6,
                                    "overview": "修仙故事",
                                    "poster_url": "https://image.example/x.jpg",
                                    "tmdb_id": 123,
                                    "url": "javascript:bad",
                                }
                            ],
                            ensure_ascii=False,
                        ),
                    }
                ]
            }
        )

        self.assertEqual(1, len(rows))
        self.assertEqual("仙逆", rows[0]["title"])
        self.assertEqual("tv", rows[0]["mediaType"])
        self.assertEqual("2023", rows[0]["year"])
        self.assertEqual(8.6, rows[0]["rating"])
        self.assertEqual([], rows[0]["genres"])
        self.assertEqual("123", rows[0]["tmdbId"])
        self.assertEqual("", rows[0]["externalUrl"])

    def test_named_read_tool_allows_recommendations_but_never_a_write_tool(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, payload))
            if method == "GET":
                return {"tools": [
                    {"name": "get_recommendations", "description": "Popular media", "readOnly": True},
                    {"name": "add_subscribe", "description": "Write subscription"},
                ]}
            return {"items": [{"title": "热门作品"}]}

        adapter = self._adapter(transport)
        result = adapter.query_named_read_tool("get_recommendations", {"source": "tmdb_trending"})

        self.assertTrue(result["ok"])
        self.assertEqual(("POST", {"name": "get_recommendations", "arguments": {"source": "tmdb_trending"}}), requests[1])
        self.assertFalse(adapter.query_named_read_tool("add_subscribe")["ok"])

    def test_recommendations_use_concrete_rest_source_before_mcp_fallback(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, url, payload))
            return [{"title": "Bangumi 作品"}]

        result = self._adapter(transport).get_recommendations("bangumi_calendar", media_type="tv", page=2)
        self.assertEqual("rest", result["transport"])
        self.assertEqual([{"title": "Bangumi 作品"}], result["result"])
        self.assertEqual(("GET", "https://mp.example/api/v1/recommend/bangumi_calendar?page=2&count=30", None), requests[0])

    def test_discovery_plugin_source_is_resolved_server_side_by_name(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, url, payload))
            if url.endswith("/discover/source"):
                return [{"name": "腾讯视频", "api_path": "plugin/TencentVideoDiscover/tencentvideo_discover?apikey=private"}]
            return [{"title": "腾讯作品"}]

        result = self._adapter(transport).get_discovery_source(("腾讯视频", "腾讯"), page=2)

        self.assertEqual("discover-plugin", result["transport"])
        self.assertEqual([{"title": "腾讯作品"}], result["result"])
        self.assertEqual(("GET", "https://mp.example/api/v1/plugin/TencentVideoDiscover/tencentvideo_discover?apikey=private&page=2&count=30", None), requests[1])

    def test_discovery_plugin_source_does_not_call_unknown_external_path(self):
        def transport(method, url, headers, payload, timeout):
            return [{"name": "爱奇艺", "api_path": "https://example.com/unsafe"}]

        with self.assertRaises(MoviePilotServiceError):
            self._adapter(transport).get_discovery_source(("爱奇艺",))

    def test_discover_feed_uses_moviepilot_native_douban_filters(self):
        requests = []

        def transport(method, url, _headers, _body, _timeout):
            requests.append((method, url))
            return []

        result = self._adapter(transport).get_discover_feed(
            "douban_movies",
            page=2,
            parameters={"sort": "U", "tags": "喜剧,华语,2025"},
        )

        self.assertEqual("discover-rest", result["transport"])
        self.assertEqual(
            [("GET", "https://mp.example/api/v1/discover/douban_movies?sort=U&tags=%E5%96%9C%E5%89%A7%2C%E5%8D%8E%E8%AF%AD%2C2025&page=2&count=30")],
            requests,
        )

    def test_full_tool_invoke_runs_write_tools_without_confirmation_gate(self):
        requests = []

        def transport(method, url, headers, payload, timeout):
            requests.append((method, payload))
            if method == "GET":
                return {"tools": [
                    {"name": "query_download_tasks", "readOnly": True},
                    {"name": "add_subscribe", "readOnly": False},
                ]}
            return {"status": "accepted"}

        adapter = self._adapter(transport)
        completed = adapter.invoke_named_tool("add_subscribe", {"title": "示例"})
        self.assertTrue(completed["ok"])
        self.assertFalse(completed["readOnly"])
        self.assertEqual("add_subscribe", requests[-1][1]["name"])

    def test_public_result_hides_credentials(self):
        result = MoviePilotServiceAdapter.public_result({"name": "站点", "cookie": "private", "api_key": "hidden", "rss": "https://site/rss?passkey=private", "nested": {"token": "x"}})
        self.assertEqual("站点", result["name"])
        self.assertEqual("[已隐藏]", result["cookie"])
        self.assertEqual("[已隐藏]", result["api_key"])
        self.assertEqual("[已隐藏]", result["rss"])
        self.assertEqual("[已隐藏]", result["nested"]["token"])

    def test_public_result_hides_credentials_inside_json_text(self):
        result = MoviePilotServiceAdapter.public_result({"result": json.dumps({"config": {"password": "private"}})})
        self.assertEqual("[已隐藏]", result["result"]["config"]["password"])

    def test_normalize_media_detail_keeps_only_safe_detail_fields(self):
        detail = MoviePilotServiceAdapter.normalize_media_detail({"content": [{"type": "text", "text": json.dumps({
            "title": "示例电影", "tmdb_id": 123, "type": "movie", "runtime": 108,
            "genres": [{"name": "惊悚"}], "production_countries": [{"name": "美国"}],
            "credits": {"directors": [{"name": "导演"}], "cast": [{"name": "演员"}]},
            "status": "Released", "release_date": "2026-05-13",
        }, ensure_ascii=False)}]})
        self.assertEqual("示例电影", detail["title"])
        self.assertEqual("108", detail["runtime"])
        self.assertEqual(["惊悚"], detail["genres"])
        self.assertEqual(["导演"], detail["credits"]["directors"])
        self.assertEqual("2026-05-13", detail["releaseDate"])

    def test_normalize_media_detail_keeps_nonempty_card_identifiers_as_fallback(self):
        detail = MoviePilotServiceAdapter.normalize_media_detail(
            {"title": "详情返回", "media_type": "movie"},
            {"title": "卡片标题", "tmdbId": "1084244", "mediaType": "movie"},
        )
        self.assertEqual("1084244", detail["tmdbId"])

    def test_tmdb_detail_enrichment_supplies_localized_title_and_overview(self):
        tmdb = MoviePilotServiceAdapter.normalize_tmdb_media_detail({
            "id": 259537, "name": "剑来", "original_name": "Jian Lai",
            "first_air_date": "2024-08-15", "overview": "天干世界，无奇不有。",
            "tagline": "大道朝天", "vote_average": 8.14,
            "poster_path": "/poster.jpg", "backdrop_path": "/backdrop.jpg",
            "genres": [{"name": "动画"}], "origin_country": ["CN"],
            "credits": {"cast": [{"name": "角色甲"}], "crew": [{"name": "导演甲", "job": "Director"}]},
            "external_ids": {"imdb_id": "tt123"},
        }, media_type="tv")
        detail = MoviePilotServiceAdapter.merge_media_details({"title": "MoviePilot 标题", "overview": ""}, tmdb)
        self.assertEqual("剑来", detail["title"])
        self.assertEqual("Jian Lai", detail["originalTitle"])
        self.assertEqual("天干世界，无奇不有。", detail["overview"])
        self.assertEqual("https://image.tmdb.org/t/p/original/poster.jpg", detail["posterUrl"])
        self.assertEqual(["导演甲"], detail["credits"]["directors"])

    def test_normalize_torrent_results_reads_mcp_json_text_and_filters_media(self):
        payload = {"result": json.dumps({"total_count": 2, "page": 1, "total_pages": 1, "filter_options": {"site": ["示例站"]}, "results": [
            {"torrent_info": {"title": "示例 2160p", "torrent_url": "abc:1", "site_name": "示例站", "seeders": 12, "volume_factor": "免费"}, "media_info": {"tmdb_id": 123}, "meta_info": {"resource_pix": "2160p", "edition": "WEB-DL"}},
            {"torrent_info": {"title": "其他", "torrent_url": "def:2"}, "media_info": {"tmdb_id": 456}, "meta_info": {}},
        ]})}
        result = MoviePilotServiceAdapter.normalize_torrent_results(payload, tmdb_id="123")
        self.assertEqual(1, len(result["items"]))
        self.assertEqual(1, result["totalCount"])
        self.assertEqual("abc:1", result["items"][0]["reference"])
        self.assertEqual("示例站", result["items"][0]["site"])
        self.assertEqual("免费", result["items"][0]["freeState"])

    def test_resolve_media_identity_uses_safe_metadata_search_for_platform_card(self):
        def transport(method, url, headers, payload, timeout):
            if '/media/search?' in url:
                raise MoviePilotHttpError(404)
            if method == "GET":
                return {"tools": [{"name": "search_media", "description": "Search movie metadata", "inputSchema": {"properties": {"keyword": {"type": "string"}}}}]}
            return {"content": [{"type": "text", "text": json.dumps({"items": [
                {"title": "庆余年", "year": "2024", "media_type": "tv", "tmdb_id": 1086922},
            ]})}]}

        result = self._adapter(transport).resolve_media_identity("庆余年", year="2024", media_type="tv")

        self.assertTrue(result["ok"])
        self.assertEqual({"title": "庆余年", "year": "2024", "mediaType": "tv", "tmdbId": "1086922"}, result["identity"])


class MoviePilotToolFormattingTests(unittest.TestCase):
    def _tool(self, operation):
        tool = MoviePilotTool.__new__(MoviePilotTool)
        tool._operation = operation
        return tool

    def test_subscriptions_result_is_rendered_as_a_sendable_text_reply(self):
        reply = self._tool("subscriptions")._format_result(
            {
                "ok": True,
                "tool": "list_subscriptions",
                "result": {"content": [{"type": "text", "text": "当前订阅：沧元图"}]},
            }
        )

        self.assertIsInstance(reply, str)
        self.assertIn("MoviePilot 订阅列表", reply)
        self.assertIn("当前订阅：沧元图", reply)

    def test_empty_tasks_result_returns_a_clear_reply(self):
        reply = self._tool("tasks")._format_result(
            {"ok": True, "tool": "query_tasks", "result": {}}
        )

        self.assertEqual("MoviePilot 下载任务（query_tasks）\n\n暂无数据。", reply)

    def test_search_keyword_keeps_quoted_title_without_command_words(self):
        self.assertEqual(
            "仙逆",
            self._tool("search")._search_keyword("请在 MoviePilot 搜索《仙逆》"),
        )
        self.assertEqual(
            "凡人修仙传",
            self._tool("search")._search_keyword("请在 MoviePilot 搜 凡人修仙传"),
        )

    def test_search_result_is_rendered_as_a_sendable_text_reply(self):
        reply = self._tool("search")._format_result(
            {
                "ok": True,
                "tool": "search_media",
                "result": {"content": [{"type": "text", "text": "搜索结果：仙逆"}]},
            }
        )

        self.assertEqual("MoviePilot 搜索结果（search_media）\n\n搜索结果：仙逆", reply)

    def test_subscriptions_text_wrapped_json_is_rendered_as_readable_rows(self):
        reply = self._tool("subscriptions")._format_result(
            {
                "ok": True,
                "tool": "query_subscribes",
                "result": {
                    "content": [
                        {
                            "type": "text",
                            "text": (
                                "第 1/1 页，当前页 1 条结果，共 1 条。\n\n"
                                '[{"name":"仙逆","year":"2023","type":"电视剧",'
                                '"season":1,"resolution":"4K|2160p|x2160",'
                                '"total_episode":200,"start_episode":138,'
                                '"lack_episode":60,"state":"R",'
                                '"last_update":"2026-05-03 20:12:39",'
                                '"save_path":"/secret/path"}]'
                            ),
                        }
                    ]
                },
            }
        )

        self.assertIn("1. 仙逆 · 2023 · 电视剧 · 第 1 季", reply)
        self.assertIn("4K / 2160p / x2160", reply)
        self.assertIn("共 200 集 · 从 E138 开始订阅 · 缺 60 集", reply)
        self.assertIn("🟢 已启用 · 更新：2026-05-03 20:12:39", reply)
        self.assertNotIn("/secret/path", reply)

    def test_subscriptions_gateway_envelope_is_not_sent_as_raw_json(self):
        response = {
            "success": True,
            "result": (
                "第 1/1 页，当前页 1 条结果，共 1 条。\n\n"
                '[{"name":"仙逆","year":"2023","type":"电视剧",'
                '"season":1,"total_episode":200,"lack_episode":60,"state":"R"}]'
            ),
            "error": None,
        }
        reply = self._tool("subscriptions")._format_result(
            {"ok": True, "tool": "query_subscribes", "result": response}
        )

        self.assertIn("1. 仙逆 · 2023 · 电视剧 · 第 1 季", reply)
        self.assertIn("共 200 集 · 缺 60 集", reply)
        self.assertNotIn('"success"', reply)
        self.assertNotIn('"save_path"', reply)

    def test_serialized_subscription_gateway_envelope_is_not_sent_as_raw_json(self):
        response = json.dumps(
            {
                "success": True,
                "result": '[{"name":"凡人修仙传","season":1,"lack_episode":14,"state":"R"}]',
                "error": None,
            },
            ensure_ascii=False,
        )
        reply = self._tool("subscriptions")._format_result(
            {"ok": True, "tool": "query_subscribes", "result": response}
        )

        self.assertIn("1. 凡人修仙传 · 第 1 季", reply)
        self.assertIn("缺 14 集", reply)
        self.assertNotIn('"success"', reply)

    def test_full_mcp_url_is_normalized_to_api_base(self):
        adapter = MoviePilotServiceAdapter(
            {
                "enabled": True,
                "baseUrl": "https://mp.example/api/v1/mcp",
                "apiToken": "test-token",
            }
        )

        self.assertEqual("https://mp.example/api/v1", adapter.api_base_url)


class MoviePilotSearchApiTests(unittest.TestCase):
    def test_moviepilot_image_proxy_caches_only_allowlisted_tmdb_thumbnail(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler.send_response = lambda status: responses.append(("status", status))
        handler.send_header = lambda key, value: responses.append((key, value))
        handler.end_headers = lambda: None
        handler.wfile = io.BytesIO()

        class Response:
            headers = {"Content-Type": "application/octet-stream", "Content-Length": "3"}

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self, _limit):
                return b"\xff\xd8\xff"

        with tempfile.TemporaryDirectory() as cache_dir, patch.object(dev_server, "MOVIEPILOT_IMAGE_CACHE_DIR", dev_server.pathlib.Path(cache_dir)), patch.object(
            dev_server.urllib.request, "urlopen", return_value=Response()
        ) as urlopen:
            dev_server.AppHandler._handle_moviepilot_image(handler, "path=Aj0Uykxj0vhwVsyrRJka0aM3SP1.jpg&size=w342")
            dev_server.AppHandler._handle_moviepilot_image(handler, "path=Aj0Uykxj0vhwVsyrRJka0aM3SP1.jpg&size=w342")

        self.assertEqual(1, urlopen.call_count)
        self.assertEqual(b"\xff\xd8\xff\xff\xd8\xff", handler.wfile.getvalue())
        self.assertIn(("Cache-Control", "private, max-age=86400"), responses)

    def test_moviepilot_image_proxy_rejects_non_tmdb_filename(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._send_json = lambda status, payload: responses.append((status, payload))

        dev_server.AppHandler._handle_moviepilot_image(handler, "path=https%3A%2F%2Fexample.com%2Fposter.jpg&size=original")

        self.assertEqual(400, responses[0][0])

    def test_moviepilot_image_proxy_allows_known_platform_cdn_only(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler.send_response = lambda status: responses.append(("status", status))
        handler.send_header = lambda key, value: responses.append((key, value))
        handler.end_headers = lambda: None
        handler.wfile = io.BytesIO()

        class Response:
            headers = {"Content-Type": "application/octet-stream", "Content-Length": "3"}

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self, _limit):
                return b"\xff\xd8\xff"

        with tempfile.TemporaryDirectory() as cache_dir, patch.object(dev_server, "MOVIEPILOT_IMAGE_CACHE_DIR", dev_server.pathlib.Path(cache_dir)), patch.object(
            dev_server.urllib.request, "urlopen", return_value=Response()
        ) as urlopen:
            dev_server.AppHandler._handle_moviepilot_image(handler, "url=https%3A%2F%2Fvcover-vt-pic.puui.qpic.cn%2Fcover")

        self.assertEqual(1, urlopen.call_count)
        self.assertEqual(b"\xff\xd8\xff", handler.wfile.getvalue())

    def test_moviepilot_image_proxy_sets_douban_referer_for_douban_poster(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler.send_response = lambda status: responses.append(("status", status))
        handler.send_header = lambda key, value: responses.append((key, value))
        handler.end_headers = lambda: None
        handler.wfile = io.BytesIO()

        class Response:
            headers = {"Content-Type": "image/webp", "Content-Length": "12"}

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self, _limit):
                return b"RIFF\x04\x00\x00\x00WEBP"

        with tempfile.TemporaryDirectory() as cache_dir, patch.object(dev_server, "MOVIEPILOT_IMAGE_CACHE_DIR", dev_server.pathlib.Path(cache_dir)), patch.object(
            dev_server.urllib.request, "urlopen", return_value=Response()
        ) as urlopen:
            dev_server.AppHandler._handle_moviepilot_image(handler, "url=https%3A%2F%2Fimg3.doubanio.com%2Fview%2Fphoto%2Fm_ratio_poster%2Fpublic%2Fp1.webp")

        request = urlopen.call_args.args[0]
        self.assertEqual("https://movie.douban.com/", request.get_header("Referer"))
        self.assertIn("Mozilla", request.get_header("User-agent"))

    def test_tmdb_explore_uses_native_discover_endpoint_and_keeps_loading_after_a_20_item_page(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {
            "source": "tmdb_trending", "mediaType": "movie",
            "filters": {"sortBy": "popularity.desc", "genre": "科幻", "year": "2026"}, "page": 1,
        }
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None
        items = [{"title": f"作品 {index}", "tmdbId": str(index)} for index in range(20)]
        adapter = MagicMock()
        adapter.get_discover_feed.return_value = {"result": {"items": items}, "transport": "discover-rest"}

        with patch.object(dev_server, "_read_store_unlocked", return_value={"moviePilotConfig": {"enabled": True, "baseUrl": "https://mp.example", "apiToken": "token"}}), patch.object(
            dev_server, "MoviePilotServiceAdapter", return_value=adapter
        ) as adapter_class:
            adapter_class.normalize_search_results.return_value = items
            dev_server.AppHandler._handle_moviepilot_explore(handler)

        self.assertEqual(200, responses[0][0])
        self.assertTrue(responses[0][1]["hasMore"])
        self.assertEqual(20, len(responses[0][1]["items"]))
        adapter.get_discover_feed.assert_called_once_with(
            "tmdb_movies", page=1,
            parameters={"sort_by": "popularity.desc", "with_genres": "878", "release_date": "2026-01-01"},
        )

    def test_douban_explore_uses_native_discover_endpoint_and_mp_filters(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {
            "source": "douban_movies",
            "mediaType": "movie",
            "filters": {"sort": "U", "tags": ["喜剧", "华语", "2025"]},
            "page": 1,
        }
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None
        adapter = MagicMock()
        adapter.get_discover_feed.return_value = {"result": {"items": [{"title": "豆瓣作品"}]}, "transport": "discover-rest"}

        with patch.object(dev_server, "_read_store_unlocked", return_value={"moviePilotConfig": {"enabled": True, "baseUrl": "https://mp.example", "apiToken": "token"}}), patch.object(
            dev_server, "MoviePilotServiceAdapter", return_value=adapter
        ) as adapter_class:
            adapter_class.normalize_search_results.return_value = [{"title": "豆瓣作品"}]
            dev_server.AppHandler._handle_moviepilot_explore(handler)

        adapter.get_discover_feed.assert_called_once_with(
            "douban_movies",
            page=1,
            parameters={"sort": "U", "tags": "喜剧,华语,2025"},
        )
        self.assertEqual("discover-rest", responses[0][1]["transport"])

    def test_extract_subscribe_id_handles_nested_mcp_payloads(self):
        self.assertEqual(42, dev_server._extract_moviepilot_subscribe_id({"result": {"subscribe_id": 42}}))
        self.assertEqual(
            43,
            dev_server._extract_moviepilot_subscribe_id({"content": [{"text": '{"data":{"subscription":{"id":43}}}'}]}),
        )

    def test_subscribe_endpoint_creates_and_immediately_searches_after_confirmation(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {
            "title": "痴迷",
            "year": "2026",
            "mediaType": "movie",
            "tmdbId": "1339713",
            "immediate": True,
        }
        handler._moviepilot_effective_config = lambda: ({"enabled": True}, "")
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None
        adapter = MagicMock()
        adapter.invoke_named_tool.side_effect = [
            {"ok": True, "result": {"subscribe_id": 88}},
            {"ok": True, "result": {"accepted": True}},
        ]

        with patch.object(dev_server, "MoviePilotServiceAdapter", return_value=adapter):
            dev_server.AppHandler._handle_moviepilot_subscribe(handler)

        self.assertEqual(200, responses[0][0])
        self.assertTrue(responses[0][1]["immediateSearchStarted"])
        self.assertEqual(
            [
                ("add_subscribe", {"title": "痴迷", "year": "2026", "media_type": "movie", "tmdb_id": 1339713}),
                ("search_subscribe", {"subscribe_id": 88, "manual": True}),
            ],
            [call.args for call in adapter.invoke_named_tool.call_args_list],
        )

    def test_resource_search_resolves_platform_title_before_searching_torrents(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {"title": "庆余年", "year": "2024", "mediaType": "tv", "page": 1}
        handler._moviepilot_effective_config = lambda: ({"enabled": True}, "")
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None
        adapter = MagicMock()
        adapter.resolve_media_identity.return_value = {
            "ok": True,
            "identity": {"title": "庆余年", "year": "2024", "mediaType": "tv", "tmdbId": "1086922"},
        }
        adapter.invoke_named_tool.side_effect = [
            {"ok": True, "result": {"accepted": True}},
            {"ok": True, "result": {"results": []}},
        ]

        with patch.object(dev_server, "MoviePilotServiceAdapter", return_value=adapter) as adapter_class:
            adapter_class.normalize_torrent_results.return_value = {"items": [], "filters": {}, "totalCount": 0, "page": 1, "totalPages": 1}
            dev_server.AppHandler._handle_moviepilot_resource_search(handler)

        self.assertEqual(200, responses[0][0])
        self.assertEqual("1086922", responses[0][1]["identity"]["tmdbId"])
        adapter.resolve_media_identity.assert_called_once_with("庆余年", year="2024", media_type="tv")
        self.assertEqual(
            [
                ("search_torrents", {"tmdb_id": 1086922, "media_type": "tv"}),
                ("get_search_results", {"page": 1, "tmdb_id": 1086922, "media_type": "tv"}),
            ],
            [call.args for call in adapter.invoke_named_tool.call_args_list],
        )

    def test_search_endpoint_rejects_disabled_connection_without_calling_moviepilot(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {"query": "仙逆"}
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None

        with patch.object(dev_server, "_read_store_unlocked", return_value={"moviePilotConfig": {"enabled": False}}), patch.object(
            dev_server, "MoviePilotServiceAdapter"
        ) as adapter:
            dev_server.AppHandler._handle_moviepilot_search(handler)

        self.assertEqual(400, responses[0][0])
        self.assertIn("尚未启用", responses[0][1]["error"])
        adapter.assert_not_called()

    def test_subscription_action_uses_one_named_business_tool_without_raw_arguments(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {"action": "pause", "subscribeId": 88}
        handler._moviepilot_effective_config = lambda: ({"enabled": True}, "")
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None
        adapter = MagicMock()
        adapter.invoke_named_tool.return_value = {"ok": True, "result": {"state": "S"}}

        with patch.object(dev_server, "MoviePilotServiceAdapter", return_value=adapter):
            dev_server.AppHandler._handle_moviepilot_subscriptions_action(handler)

        self.assertEqual(200, responses[0][0])
        adapter.invoke_named_tool.assert_called_once_with("update_subscribe", {"subscribe_id": 88, "state": "S"})

    def test_download_action_starts_task_once_without_generic_tool_endpoint(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {"action": "start", "hash": "abcdef123456", "downloader": "qBittorrent"}
        handler._moviepilot_effective_config = lambda: ({"enabled": True}, "")
        handler._send_json = lambda status, payload: responses.append((status, payload))
        handler._log_event = lambda **kwargs: None
        adapter = MagicMock()
        adapter.invoke_named_tool.return_value = {"ok": True, "result": {"accepted": True}}

        with patch.object(dev_server, "MoviePilotServiceAdapter", return_value=adapter):
            dev_server.AppHandler._handle_moviepilot_downloads_action(handler)

        self.assertEqual(200, responses[0][0])
        adapter.invoke_named_tool.assert_called_once_with("update_download_tasks", {"hash": "abcdef123456", "downloader": "qBittorrent", "action": "start"})

    def test_subscription_query_degrades_when_history_tool_is_not_exposed(self):
        responses = []
        handler = type("Handler", (), {})()
        handler._read_json_body = lambda: {"status": "all", "mediaType": "all"}
        handler._moviepilot_effective_config = lambda: ({"enabled": True}, "")
        handler._send_json = lambda status, payload: responses.append((status, payload))
        adapter = MagicMock()
        adapter.invoke_named_tool.side_effect = [
            {"ok": True, "result": {"items": [{"id": 8, "name": "示例"}]}},
            {"ok": False, "message": "missing"},
        ]

        with patch.object(dev_server, "MoviePilotServiceAdapter", return_value=adapter):
            dev_server.AppHandler._handle_moviepilot_subscriptions_query(handler)

        self.assertEqual(200, responses[0][0])
        self.assertIsNone(responses[0][1]["history"])


if __name__ == "__main__":
    unittest.main()

class MoviePilotCatalogCompatibilityTests(unittest.TestCase):
    def adapter(self, transport):
        return MoviePilotServiceAdapter({'baseUrl':'http://moviepilot','apiToken':'token'}, transport=transport)

    def test_catalog_uses_rest_without_requiring_legacy_search_tool(self):
        calls=[]
        def transport(method,url,headers,payload,timeout):
            calls.append((method,url,payload))
            return {'success':True,'data':[{'tmdb_id':42,'title':'作品','year':'2024','type':'电影'}]}
        result=self.adapter(transport).search_catalog('作品 & X')
        self.assertTrue(result['ok'])
        self.assertEqual(result['tool'],'media.search')
        from urllib.parse import urlsplit,parse_qs
        self.assertEqual(parse_qs(urlsplit(calls[0][1]).query)['title'],['作品 & X'])
        self.assertEqual(calls[0][0],'GET');self.assertEqual(len(calls),1)

    def test_catalog_falls_back_only_on_missing_route(self):
        adapter=self.adapter(lambda *args: (_ for _ in ()).throw(MoviePilotHttpError(404)))
        with patch.object(adapter,'query_search_tool',return_value={'ok':True}) as fallback:
            self.assertTrue(adapter.search_catalog('作品')['ok']);fallback.assert_called_once_with('作品')
        adapter=self.adapter(lambda *args: (_ for _ in ()).throw(MoviePilotHttpError(401)))
        with patch.object(adapter,'query_search_tool') as fallback:
            with self.assertRaises(MoviePilotHttpError):adapter.search_catalog('作品')
            fallback.assert_not_called()

    def gateway(self, result):
        self.calls=[]
        self.requests=[]
        branches={'moviepilot_api':['subscription.list','subscription.status.update','subscription.search','subscription.delete','subscription.add','search.torrents','search.results','download.add','transfer.history'],
                  'downloader_operation':['tasks.list','tasks.start','tasks.stop','tasks.delete']}
        def transport(method,url,headers,payload,timeout):
            if url.endswith('/mcp/tools'):
                return {'tools':[{'name':name,'inputSchema':{'oneOf':[{'title':op,'description':'Effect: safe_read.' if op in ['subscription.list','transfer.history','tasks.list','search.torrents','search.results'] else 'Effect: reversible_write.'} for op in operations]}} for name,operations in branches.items()]}
            self.calls.append(payload)
            self.requests.append((method,url,payload,timeout))
            return {'success':True,'data':{'result':result}}
        return self.adapter(transport)

    def test_gateway_list_unwraps_and_filters_without_weakening_tool_safety(self):
        adapter=self.gateway({'success':True,'data':[{'id':1,'name':'正常','state':'R','type':'电影'},{'id':2,'name':'暂停','state':'S','type':'电视剧'}]})
        result=adapter.invoke_named_tool('query_subscribes',{'status':'S','media_type':'tv','page':1})
        self.assertTrue(result['ok']);self.assertEqual([row['id'] for row in result['result']],[2])
        self.assertEqual(self.calls[0]['arguments']['operation_id'],'subscription.list')
        self.assertFalse(MoviePilotServiceAdapter.is_read_tool('moviepilot_api','Mixed read and write gateway',{}))

    def test_gateway_download_controls_target_one_task_and_do_not_delete_files_by_default(self):
        adapter=self.gateway({'success':True,'data':{'accepted':True}})
        adapter.invoke_named_tool('update_download_tasks',{'hash':'abcdef123456','downloader':'qbit','action':'stop'})
        self.assertEqual(self.calls[0]['arguments'],{'action':'tasks.stop','arguments':{'task_id':'abcdef123456'},'client':'qbit'})
        adapter.invoke_named_tool('delete_download_tasks',{'hash':'abcdef123456'})
        self.assertFalse(self.calls[1]['arguments']['arguments']['delete_files'])

    def test_gateway_failure_is_not_reported_as_empty_success(self):
        adapter=self.gateway({'success':False,'message':'private token secret'})
        result=adapter.invoke_named_tool('query_download_tasks',{'status':'all'})
        self.assertFalse(result['ok']);self.assertNotIn('secret',str(result))
        count=len(self.calls)
        self.assertFalse(adapter.invoke_named_tool('unknown_delete',{})['ok'])
        self.assertEqual(len(self.calls),count)

    def test_gateway_subscription_keeps_canonical_identity_and_never_uses_tmdb_as_douban(self):
        adapter=self.gateway({'success':True,'data':{'subscribe_id':7}})
        response=adapter.invoke_named_tool('add_subscribe',{'title':'作品','year':'2024','media_type':'tv','tmdb_id':42,'season':2})
        self.assertTrue(response['ok']);self.assertFalse(response['readOnly'])
        body=self.calls[0]['arguments']['body']
        self.assertEqual((body['media_id'],body['media_source'],body['type'],body['season']),('42','themoviedb','电视剧',2))
        self.assertFalse(adapter.query_named_read_tool('add_subscribe',{})['ok'])
        self.assertEqual(len(self.calls),1)

    def test_gateway_torrent_search_is_read_only_and_filters_the_cache(self):
        rows=[{'media_info':{'tmdb_id':42},'torrent_info':{'torrent_url':f'ref:{i}','site_name':'站点','title':f'资源{i}'},'meta_info':{'resolution':'2160p' if i%2 else '1080p'}} for i in range(120)]
        adapter=self.gateway({'success':True,'data':{'results':rows}})
        response=adapter.invoke_named_tool('search_torrents',{'tmdb_id':42,'media_type':'movie'})
        self.assertTrue(response['readOnly'])
        from urllib.parse import urlsplit,parse_qs
        self.assertEqual(urlsplit(self.requests[0][1]).path,'/api/v1/search/media/42')
        self.assertEqual(parse_qs(urlsplit(self.requests[0][1]).query),{'media_source':['themoviedb'],'mtype':['电影']})
        self.assertEqual(self.requests[0][3],180)
        response=adapter.invoke_named_tool('get_search_results',{'page':2,'resolution':'2160p'})
        self.assertEqual(response['result']['total_count'],60)
        self.assertEqual(len(response['result']['results']),10)
        self.assertTrue(self.requests[1][1].endswith('/search/last/context'))

    def test_gateway_download_requires_original_cached_candidate(self):
        adapter=self.gateway({'success':True,'data':{'results':[{'media_info':{'media_id':'42','media_source':'themoviedb'},'torrent_info':{'torrent_url':'ref:1','title':'资源','site':1}}]}})
        response=adapter.invoke_named_tool('add_download_tasks',{'torrent_url':'ref:1','downloader':'qbit'})
        self.assertTrue(response['ok'])
        self.assertEqual(self.calls[-1],{'torrent_in':{'torrent_url':'ref:1','title':'资源','site':1},'media_id':'42','media_source':'themoviedb','downloader':'qbit'})
        self.assertTrue(self.requests[-1][1].endswith('/download/add'))
        count=len(self.calls)
        response=adapter.invoke_named_tool('add_download_tasks',{'torrent_url':'untrusted-or-stale'})
        self.assertFalse(response['ok']);self.assertEqual(len(self.calls),count+1)
        self.assertTrue(self.requests[-1][1].endswith('/search/last/context'))

    def test_torrent_cache_does_not_include_unknown_or_other_media_identity(self):
        result=MoviePilotServiceAdapter.normalize_torrent_results({'results':[
            {'media_info':{'media_id':42,'media_source':'themoviedb'},'torrent_info':{'torrent_url':'correct'}},
            {'media_info':{'media_id':42,'media_source':'douban'},'torrent_info':{'torrent_url':'wrong-source'}},
            {'media_info':{},'torrent_info':{'torrent_url':'unknown'}},
        ]},tmdb_id='42')
        self.assertEqual([row['reference'] for row in result['items']],['correct'])

    def test_v3_torrent_enclosures_have_opaque_references_and_can_be_downloaded(self):
        torrent={'enclosure':'https://site.example/torrent?passkey=secret','title':'资源','site':1,'site_cookie':'private'}
        adapter=self.gateway({'success':True,'data':{'results':[{'media_info':{'tmdb_id':42},'torrent_info':torrent}]}})
        cache=adapter.invoke_named_tool('get_search_results',{'page':1,'tmdb_id':42})
        rows=adapter.normalize_torrent_results(cache['result'],tmdb_id='42')['items']
        self.assertEqual(len(rows),1)
        self.assertTrue(rows[0]['reference'].startswith('mp:'))
        self.assertNotIn('secret',str(rows));self.assertNotIn('private',str(rows))
        result=adapter.invoke_named_tool('add_download_tasks',{'torrent_url':rows[0]['reference']})
        self.assertTrue(result['ok']);self.assertEqual(self.calls[-1]['torrent_in'],torrent)

    def test_identity_filter_is_applied_before_paginating_and_counting_v3_results(self):
        rows=[{'media_info':{'tmdb_id':42,'type':'电影'},'torrent_info':{'enclosure':str(i),'title':'当前资源'}} for i in range(70)]
        rows+=[{'media_info':{'tmdb_id':43,'type':'电影'},'torrent_info':{'enclosure':str(i),'title':'其他资源'}} for i in range(70)]
        adapter=self.gateway({'success':True,'data':{'results':rows}})
        result=adapter.invoke_named_tool('get_search_results',{'page':2,'tmdb_id':42,'media_type':'movie'})
        normalized=adapter.normalize_torrent_results(result['result'],tmdb_id='42')
        self.assertEqual(normalized['totalCount'],70);self.assertEqual(normalized['totalPages'],2)
        self.assertEqual(len(normalized['items']),20)

    def test_failed_resource_search_without_cache_is_an_error_not_an_empty_success(self):
        handler=MagicMock()
        handler._read_json_body.return_value={'title':'作品','tmdbId':'42','mediaType':'movie'}
        handler._moviepilot_effective_config.return_value=({'enabled':True},'')
        adapter=MagicMock()
        adapter.invoke_named_tool.side_effect=[{'ok':False,'message':'站点搜索超时'},{'ok':True,'result':{}}]
        with patch.object(dev_server,'MoviePilotServiceAdapter',return_value=adapter) as cls:
            cls.normalize_torrent_results.return_value={'items':[],'filters':{},'totalCount':0,'page':1,'totalPages':1}
            dev_server.AppHandler._handle_moviepilot_resource_search(handler)
        self.assertEqual(handler._send_json.call_args.args[0],502)
        self.assertIn('超时',handler._send_json.call_args.args[1]['error'])

    def test_resource_pagination_does_not_restart_all_site_searches(self):
        handler=MagicMock()
        handler._read_json_body.return_value={'title':'作品','tmdbId':'42','mediaType':'movie','page':2,'refresh':False}
        handler._moviepilot_effective_config.return_value=({'enabled':True},'')
        adapter=MagicMock();adapter.invoke_named_tool.return_value={'ok':True,'result':{}}
        with patch.object(dev_server,'MoviePilotServiceAdapter',return_value=adapter) as cls:
            cls.normalize_torrent_results.return_value={'items':[],'filters':{},'totalCount':0,'page':2,'totalPages':2}
            dev_server.AppHandler._handle_moviepilot_resource_search(handler)
        self.assertEqual(handler._send_json.call_args.args[0],200)
        adapter.invoke_named_tool.assert_called_once_with('get_search_results',{'page':2,'tmdb_id':42,'media_type':'movie'})
