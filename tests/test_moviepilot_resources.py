import unittest
from unittest.mock import MagicMock, patch

import dev_server
from backend_modules.moviepilot_service_adapter import MoviePilotServiceAdapter as Adapter


def resource(index, **torrent):
    return {
        "media_info": {"tmdb_id": 42, "type": "电影"},
        "torrent_info": {"torrent_url": f"ref:{index}", "title": f"资源 {index}", **torrent},
        "meta_info": {"resource_pix": "2160p" if index % 2 else "1080p"},
    }


class ResourceDataTests(unittest.TestCase):
    def test_bytes_and_readable_units_are_normalized_without_losing_unknowns(self):
        for value, expected in [(5465345884.0, 5465345884), ("1.5 GB", 1610612736), ("512 MiB", 536870912), ("1,024", 1024), (0, 0), (None, None), ("未知", None), (",,,", None), (-1, None), (True, None)]:
            with self.subTest(value=value):
                self.assertEqual(Adapter._resource_size_bytes(value), expected)
        items = Adapter.normalize_torrent_results({"results": [resource(1, size=0, seeders=0, leechers=5, volume_factor=0), resource(2)]})["items"]
        self.assertEqual((items[0]["sizeBytes"], items[0]["seedersCount"], items[0]["peersCount"], items[0]["freeState"]), (0, 0, 5, "免费"))
        self.assertIsNone(items[1]["sizeBytes"])
        self.assertIsNone(items[1]["seedersCount"])

    def test_sorting_precedes_pagination_and_identity_filters(self):
        rows = [resource(i, seeders=i, size=i * 1024) for i in range(75)]
        other = resource(500, seeders=9999)
        other["media_info"]["tmdb_id"] = 43
        rows += [other, resource(80)]
        result = Adapter._filter_cached_torrents({"results": rows}, {"tmdb_id": 42, "sort": "seeders_desc", "page": 1})
        self.assertEqual(result["total_count"], 76)
        self.assertEqual([row["torrent_info"]["seeders"] for row in result["results"]], list(range(74, 24, -1)))
        result = Adapter._filter_cached_torrents({"results": rows}, {"tmdb_id": 42, "sort": "seeders_desc", "page": 2})
        self.assertEqual(len(result["results"]), 26)
        self.assertEqual(result["results"][-1]["torrent_info"]["torrent_url"], "ref:80")

    def test_unknown_values_stay_last_in_both_directions_and_size_is_numeric(self):
        rows = [resource(1, size="10 GB"), resource(2, size="900 MB"), resource(3)]
        for sort, expected in [("size_asc", [2, 1, 3]), ("size_desc", [1, 2, 3])]:
            result = Adapter._filter_cached_torrents({"results": rows}, {"sort": sort})
            self.assertEqual([row["torrent_info"]["torrent_url"] for row in result["results"]], [f"ref:{i}" for i in expected])

    def test_peers_publication_and_resolution_have_independent_sorting(self):
        rows = [resource(1, peers=2, pubdate="2026-01-01T00:00:00Z"), resource(2, leechers=12, pubdate="2026-10-07 12:00:00"), resource(3)]
        for sort, expected in [("peers_desc", [2, 1, 3]), ("published_desc", [2, 1, 3]), ("resolution_asc", [2, 1, 3])]:
            result = Adapter._filter_cached_torrents({"results": rows}, {"sort": sort})
            self.assertEqual([row["torrent_info"]["torrent_url"] for row in result["results"]], [f"ref:{i}" for i in expected])

    def test_discount_options_remain_available_and_duplicate_resources_are_removed(self):
        free, normal = resource(1, volume_factor=0), resource(2, volume_factor=1)
        result = Adapter._filter_cached_torrents({"results": [free, free, normal]}, {"free_state": "免费", "page": 1})
        self.assertEqual(result["total_count"], 1)
        self.assertEqual(result["filter_options"]["freeState"], ["免费", "正常"])

    def test_legacy_mcp_collects_all_pages_without_forwarding_private_sort_arguments(self):
        calls = []
        def transport(method, url, headers, payload, timeout):
            if url.endswith("/mcp/tools"):
                return {"tools": [{"name": "get_search_results"}]}
            args = payload["arguments"]
            calls.append(args)
            return {"results": [resource(args["page"], seeders=args["page"] * 10)], "total_pages": 2}
        adapter = Adapter({"enabled": True, "baseUrl": "https://mp.example", "apiToken": "test-key"}, transport=transport)
        result = adapter.invoke_named_tool("get_search_results", {"tmdb_id": 42, "media_type": "movie", "page": 1, "sort": "seeders_desc"})
        self.assertTrue(result["ok"])
        self.assertEqual([args["page"] for args in calls], [1, 2])
        self.assertTrue(all("sort" not in args and "tmdb_id" not in args for args in calls))
        self.assertEqual([row["torrent_info"]["seeders"] for row in result["result"]["results"]], [20, 10])

    def test_resource_endpoint_rejects_invalid_sort_before_searching(self):
        handler = MagicMock()
        handler._read_json_body.return_value = {"tmdbId": "42", "mediaType": "movie", "sort": "invalid"}
        dev_server.AppHandler._handle_moviepilot_resource_search(handler)
        self.assertEqual(handler._send_json.call_args.args[0], 400)
        handler._moviepilot_effective_config.assert_not_called()

    def test_resource_endpoint_keeps_sorting_a_cache_only_operation(self):
        handler = MagicMock()
        handler._read_json_body.return_value = {"tmdbId": "42", "mediaType": "movie", "page": 2, "refresh": False, "sort": "size_asc"}
        handler._moviepilot_effective_config.return_value = ({"enabled": True}, "")
        adapter = MagicMock()
        adapter.invoke_named_tool.return_value = {"ok": True, "result": {}}
        with patch.object(dev_server, "MoviePilotServiceAdapter", return_value=adapter) as factory:
            factory.RESOURCE_SORTS = Adapter.RESOURCE_SORTS
            factory.normalize_torrent_results.return_value = {"items": [], "filters": {}, "totalCount": 0, "page": 2, "totalPages": 2}
            dev_server.AppHandler._handle_moviepilot_resource_search(handler)
        adapter.invoke_named_tool.assert_called_once_with("get_search_results", {"page": 2, "tmdb_id": 42, "media_type": "movie", "sort": "size_asc"})
        self.assertEqual(handler._send_json.call_args.args[0], 200)


if __name__ == "__main__":
    unittest.main()
