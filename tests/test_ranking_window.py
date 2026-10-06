import ast
import hashlib
import json
import unittest
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from backend_modules.ranking_window import select_window
from backend_modules.notification_event_factory import build_playback_image_candidates

SOURCE=ast.parse(Path('dev_server.py').read_text())
def method(name, **scope):
    node=next(n for n in ast.walk(SOURCE) if isinstance(n,ast.FunctionDef) and n.name==name)
    ns={'Any':Any,'urllib':urllib,'hashlib':hashlib,'json':json,'build_playback_image_candidates':build_playback_image_candidates,**scope}
    exec(compile(ast.Module(body=[node],type_ignores=[]),'ranking_handler','exec'),ns)
    return ns[name]

class RankingWindowTests(unittest.TestCase):
    def test_inclusive_boundary_and_future_exclusion(self):
        now=datetime(2026,9,22,12,tzinfo=timezone.utc)
        rows=[{'playedAt':(now-timedelta(days=d)).isoformat()} for d in [-1,0,7,8]]
        chosen,c=select_window(rows,[], '7d',now)
        self.assertEqual(chosen,rows[1:3]);self.assertTrue(c['partial'])
    def test_year_uses_explicit_server_timezone(self):
        now=datetime(2026,9,22,tzinfo=timezone(timedelta(hours=8)))
        rows=[{'playedAt':'2025-12-31T16:00:00Z'},{'playedAt':'2025-12-31T15:59:59Z'}]
        chosen,_=select_window(rows,[], 'year',now);self.assertEqual(chosen,rows[:1])
    def test_unknown_timestamps_are_excluded_from_period_filters(self):
        rows=[{'playedAt':'broken'}];self.assertEqual(select_window(rows,[],'7d')[0],[])
        self.assertEqual(select_window(rows,[],'all')[0],rows)
    def test_coverage_exposes_log_limit_and_retained_dates(self):
        logs=[{'Date':'2026-09-20T00:00:00Z'}]*2000
        _,c=select_window([],logs,'30d',datetime(2026,9,22,tzinfo=timezone.utc))
        self.assertTrue(c['partial']);self.assertTrue(c['limitReached']);self.assertIn('2026-09-20',c['availableStart'])
    def test_cache_separates_periods(self):
        fn=method('_build_annual_ranking_cache_key');config={'serverUrl':'http://fixture'}
        self.assertNotEqual(fn(None,emby_config=config,options={'period':'7d'}),fn(None,emby_config=config,options={'period':'30d'}))
    def test_query_validates_period_and_honors_force_refresh(self):
        fn=method('_parse_annual_ranking_query',ANNUAL_RANKING_CACHE_TTL_SECONDS=300)
        self.assertEqual(fn(None,'period=invalid')['period'],'all')
        self.assertTrue(fn(None,'period=7d&refresh=1')['forceRefresh'])
    def test_episode_ranking_uses_shared_series_poster_even_without_series_detail(self):
        fn=method('_annual_primary_image_candidates')
        class Handler:
            _pick_first_value=lambda self,*args:''
        episode={'Id':'episode','Type':'Episode','SeriesId':'series','SeriesPrimaryImageTag':'series-tag','ImageTags':{'Primary':'screenshot'},'PrimaryImageItemId':'slice'}
        chosen=fn(Handler(),episode,episode,'series')[0]
        self.assertEqual(chosen,{'itemId':'series','tag':'series-tag','source':'series_primary'})
    def test_movie_primary_image_is_retained(self):
        fn=method('_annual_primary_image_candidates')
        class Handler:
            _pick_first_value=lambda self,*args:''
        movie={'Id':'movie','Type':'Movie','ImageTags':{'Primary':'poster'},'PrimaryImageItemId':'slice'}
        self.assertEqual(fn(Handler(),movie,movie,'movie')[0]['source'],'item_primary')
    def test_payload_filters_before_aggregation_and_preserves_coverage(self):
        now=datetime(2026,9,22,tzinfo=timezone.utc)
        seen=[]
        class Handler:
            _fetch_annual_activity_logs=lambda self,**kw:[{'Date':'2026-09-01T00:00:00Z'},{'Date':'2026-09-21T00:00:00Z'}]
            _annual_init_debug=lambda self,logs:{'skipReasons':{}}
            _normalize_annual_playback_events=lambda self,logs,**kw:[{'playedAt':row['Date'],'itemId':'movie'} for row in logs]
            _build_annual_scope_options=lambda self,events:[{'value':'all','label':'全部'}]
            _annual_resolve_event_item_ids_by_title=lambda self,**kw:seen.extend(kw['events'])
            _filter_annual_events_by_scope=lambda self,events,scope:events
            _fetch_annual_item_details_for_events=lambda self,**kw:{'movie':{'Id':'movie'}}
            _aggregate_annual_items=lambda self,**kw:[{'type':'movie','playCount':len(kw['events']),'duration':123,'estimatedPlayCount':1}]
        fn=method('_build_annual_ranking_payload',select_window=lambda e,l,p:select_window(e,l,p,now),datetime=datetime,time=__import__('time'),_now_iso=lambda:now.isoformat(),ANNUAL_RANKING_CACHE_TTL_SECONDS=300)
        result=fn(Handler(),api_base='http://fixture',api_key='fake',options={'period':'7d','category':'movie','limit':80})
        self.assertEqual(len(seen),1)
        self.assertEqual(result['summary']['playCount'],1)
        self.assertEqual(result['summary']['estimatedPlayCount'],1)
        self.assertFalse(result['coverage']['partial'])
        self.assertEqual(result['period'],'7d')
