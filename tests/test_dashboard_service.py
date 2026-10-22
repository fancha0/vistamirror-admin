from __future__ import annotations
import unittest
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit
from backend_modules.dashboard_service import LibraryTrendService


class TrendTests(unittest.TestCase):
    def test_paginates_beyond_1000_and_respects_local_date_and_cache(self):
        items = [{'Id': str(i), 'Type': 'Movie' if i % 2 else 'Episode', 'DateCreated': '2026-09-09T23:30:00Z'} for i in range(1201)]
        requests = []
        def fetch(path):
            requests.append(path)
            start = int(parse_qs(urlsplit(path).query)['StartIndex'][0])
            return {'Items': items[start:start+500], 'TotalRecordCount': len(items)}
        service = LibraryTrendService()
        now = datetime(2026, 9, 10, 2, tzinfo=timezone.utc)
        result = service.get('http://emby', 'key', 480, fetch, now=now)
        self.assertFalse(result['partial'])
        self.assertEqual(sum(d['movies']+d['episodes'] for d in result['days']), 1201)
        self.assertEqual(result['days'][-1]['movies']+result['days'][-1]['episodes'], 1201)
        self.assertEqual(len(requests), 3)
        result['days'].clear()
        self.assertEqual(len(service.get('http://emby','key',480,fetch,now=now)['days']),30)
        self.assertEqual(len(requests),3)

    def test_pagination_limit_is_disclosed(self):
        fetch=lambda path: {'Items':[{'Id':str(i),'Type':'Movie','DateCreated':'2026-09-10T00:00:00Z'} for i in range(500)],'TotalRecordCount':5000}
        result=LibraryTrendService().get('x','k',0,fetch,now=datetime(2026,9,10,tzinfo=timezone.utc),max_pages=1)
        self.assertTrue(result['partial'])

    def test_old_data_stops_scan_and_bad_dates_disclosed(self):
        calls=[]
        def fetch(path):
            calls.append(path)
            return {'Items':[{'Id':'old','Type':'Movie','DateCreated':'2025-01-01T00:00:00Z'}, {'Id':'invalid','DateCreated':'bad'}]}
        result=LibraryTrendService().get('x','k',0,fetch,now=datetime(2026,9,10,tzinfo=timezone.utc))
        self.assertTrue(result['partial'])
        self.assertEqual(len(calls),1)
        self.assertEqual(sum(d['movies'] for d in result['days']),0)

    def test_failure_is_not_cached_as_zero(self):
        service=LibraryTrendService()
        with self.assertRaises(ValueError):
            service.get('x','k',0,lambda _: {})
        result=service.get('x','k',0,lambda _: {'Items':[]})
        self.assertFalse(result['partial'])

    def test_manual_refresh_bypasses_cache(self):
        service = LibraryTrendService()
        calls = []
        def fetch(path):
            calls.append(path)
            return {'Items': []}
        service.get('x', 'k', 0, fetch)
        service.get('x', 'k', 0, fetch)
        self.assertEqual(len(calls), 1)
        service.get('x', 'k', 0, fetch, force=True)
        self.assertEqual(len(calls), 2)

    def test_daily_details_share_counts_cache_timezone_and_keep_original_types(self):
        items = [{"Id": str(i), "Type": "Movie", "Name": "Example S01E01",
                  "DateCreated": "2026-09-09T23:30:00Z", "Path": "/private/movie",
                  "ImageTags": {"Primary": "poster"}} for i in range(60)]
        items.append({"Id": "episode", "Type": "Episode", "Name": "Episode",
                      "SeriesId": "show", "SeriesPrimaryImageTag": "series-poster",
                      "DateCreated": "2026-09-09T23:30:00Z"})
        calls = []
        def fetch(path):
            calls.append(path)
            return {"Items": items, "TotalRecordCount": len(items)}
        service = LibraryTrendService()
        now = datetime(2026, 9, 10, 2, tzinfo=timezone.utc)
        summary = service.get("x", "k", 480, fetch, now=now)
        self.assertEqual(summary["days"][-1], {"date": "2026-09-10", "movies": 60, "episodes": 1, "review": 60})
        first = service.get("x", "k", 480, fetch, now=now, day="2026-09-10")
        second = service.get("x", "k", 480, fetch, now=now, day="2026-09-10", start_index=48)
        self.assertEqual(len(calls), 1)
        self.assertEqual((first["total"], len(first["items"]), len(second["items"])), (61, 48, 13))
        self.assertTrue(first["items"][0]["needsReview"])
        self.assertEqual(first["items"][0]["Type"], "Movie")
        self.assertNotIn("Path", first["items"][0])
        self.assertEqual(second["items"][-1]["SeriesPrimaryImageTag"], "series-poster")
        first["items"][0]["Name"] = "changed"
        self.assertEqual(service.get("x", "k", 480, fetch, now=now, day="2026-09-10")["items"][0]["Name"], "Example S01E01")
        self.assertEqual(service.get("x", "k", 480, fetch, now=now, day="2026-09-09")["total"], 0)

    def test_daily_detail_rejects_out_of_range_dates_before_fetch(self):
        def fetch(_):
            self.fail("invalid date must not reach upstream")
        with self.assertRaises(ValueError):
            LibraryTrendService().get("x", "k", 0, fetch, now=datetime(2026,9,10,tzinfo=timezone.utc), day="2025-01-01")


class TrendHandlerTests(unittest.TestCase):
    def test_handler_requires_config_and_returns_aggregation(self):
        from unittest.mock import Mock, patch
        import dev_server
        handler = Mock()
        handler.headers = {}
        dev_server.AppHandler._handle_dashboard_library_trend(handler, '')
        self.assertEqual(handler._send_json.call_args.args[0], 400)
        handler.headers = {'X-Emby-Base-Url': 'http://fixture/emby', 'X-Emby-Api-Key': 'key'}
        handler._infra_query_value.side_effect = lambda query, name, default='': '480' if name == 'offset' else default
        with patch.object(dev_server.LIBRARY_TREND_SERVICE, 'get', return_value={'days': [], 'partial': False}) as get:
            dev_server.AppHandler._handle_dashboard_library_trend(handler, 'offset=480')
            self.assertEqual(handler._send_json.call_args.args[0], 200)
            self.assertEqual(get.call_args.args[:3], ('http://fixture/emby', 'key', 480))

    def test_daily_handler_validates_date_and_returns_day_payload(self):
        from unittest.mock import Mock, patch
        import dev_server
        handler = Mock()
        handler.headers = {'X-Emby-Base-Url': 'http://fixture/emby', 'X-Emby-Api-Key': 'key'}
        handler._infra_query_value.side_effect = lambda query, name, default='': {'offset':'480', 'date':'2026-09-10', 'start':'48'}.get(name, default)
        with patch.object(dev_server.LIBRARY_TREND_SERVICE, 'get', return_value={'date':'2026-09-10','items':[]}) as get:
            dev_server.AppHandler._handle_dashboard_library_trend(handler, 'date=2026-09-10&start=48')
            self.assertEqual(handler._send_json.call_args.args[1]['day']['date'], '2026-09-10')
            self.assertEqual(get.call_args.kwargs['start_index'], 48)
        handler._infra_query_value.side_effect = lambda query, name, default='': 'bad' if name == 'date' else default
        dev_server.AppHandler._handle_dashboard_library_trend(handler, 'date=bad')
        self.assertEqual(handler._send_json.call_args.args[0], 400)

    def test_strm_status_reports_running_progress_without_paths(self):
        from unittest.mock import Mock, patch
        import dev_server
        handler = Mock()
        handler._strm115_service.return_value.status.return_value = {'fileCount': 18}
        with patch.object(dev_server, 'STRM115_LIVE_PROGRESS', {}), patch.object(dev_server, '_write_project_event'):
            dev_server._begin_strm115_operation('正在同步')
            dev_server._write_strm_event(action='strm115_progress', module='strm115', detail={'scanned': 30, 'failed': 1, 'remainingDirectories': 2, 'path': '/private'})
            with patch.object(dev_server, 'STRM115_SYNC_LOCK') as lock:
                lock.locked.return_value = True
                dev_server.AppHandler._handle_strm115_status_get(handler)
                status = handler._send_json.call_args.args[1]['status']
                self.assertTrue(status['running'])
                self.assertEqual(status['progress'], {'scanned': 30, 'failed': 1, 'remainingDirectories': 2})
                handler._strm115_service.return_value.status.return_value = {'fileCount': 18}
                lock.locked.return_value = False
                dev_server.AppHandler._handle_strm115_status_get(handler)
                status = handler._send_json.call_args.args[1]['status']
                self.assertFalse(status['running'])
                self.assertNotIn('progress', status)
