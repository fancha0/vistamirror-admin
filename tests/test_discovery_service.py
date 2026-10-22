from __future__ import annotations
import unittest
from urllib.parse import urlsplit, parse_qs
from unittest.mock import Mock, patch
from backend_modules.discovery_service import tmdb_discovery_path, library_status, bangumi_request, normalize_bangumi, normalize_discovery_detail


class DiscoveryTests(unittest.TestCase):
    def test_tv_genres_and_exact_year(self):
        path, kind, page, single = tmdb_discovery_path({'mediaType':'tv','filters':{'genre':'动作冒险','year':'2025','sortBy':'date.asc','rating':'8','votes':'500','language':'zh'}})
        q = parse_qs(urlsplit(path).query)
        self.assertEqual(q['with_genres'], ['10759'])
        self.assertEqual(q['sort_by'], ['first_air_date.asc'])
        self.assertEqual(q['first_air_date.gte'], ['2025-01-01'])
        self.assertEqual(q['first_air_date.lte'], ['2025-12-31'])
        self.assertEqual(q['vote_count.gte'], ['500'])
        self.assertEqual(q['with_original_language'], ['zh'])

    def test_movie_filter_and_page(self):
        path, _, page, _ = tmdb_discovery_path({'page':2,'filters':{'genre':'动作'}})
        self.assertIn('with_genres=28',path)
        self.assertEqual(page,2)

    def test_rejects_invalid_filter_and_page(self):
        for payload in ({'mediaType':'episode'}, {'page':501}, {'page':-1}, {'filters':{'genre':'动作','mediaType':'tv'},'mediaType':'tv'}, {'filters':{'sortBy':'evil'}}, {'filters':{'year':'2025&api_key=bad'}}, {'filters':{'rating':11}}, {'filters':{'language':'bad'}}, {'filters':[]}):
            with self.subTest(payload=payload), self.assertRaises((ValueError,TypeError)):
                tmdb_discovery_path(payload)

    def test_search_and_id_are_separate(self):
        path, _, _, single = tmdb_discovery_path({'query':'550'})
        self.assertTrue(single)
        self.assertEqual(path,'/movie/550?language=zh-CN')
        path, _, _, single = tmdb_discovery_path({'query':'Alien & X','mediaType':'tv'})
        self.assertFalse(single)
        self.assertEqual(parse_qs(urlsplit(path).query)['query'],['Alien & X'])
        self.assertTrue(path.startswith('/search/tv'))

    def test_library_requires_matching_type_and_id(self):
        items = [{'tmdbId':'42','mediaType':'movie'},{'tmdbId':'42','mediaType':'tv'},{'tmdbId':'','mediaType':'tv'}]
        rows = [{'Id':'actual','Name':'Wrong title is immaterial','Type':'Series','ProviderIds':{'Tmdb':'42'}}]
        result = library_status(items,rows,True)
        self.assertEqual([x['libraryStatus'] for x in result],['missing','owned','unknown'])
        self.assertEqual(result[1]['libraryId'],'actual')

    def test_library_partial_cannot_claim_missing(self):
        result = library_status([{'tmdbId':'1','mediaType':'movie'}],[],False)
        self.assertEqual(result[0]['libraryStatus'],'unknown')

    def test_bangumi_page_and_categories(self):
        path, body = bangumi_request({'page':3,'filters':{'year':'2025','category':'0','sort':'date'}})
        q = parse_qs(urlsplit(path).query)
        self.assertEqual(q['offset'],['48'])
        self.assertEqual(q['cat'],['0'])
        self.assertIsNone(body)
        with self.assertRaises(ValueError):bangumi_request({'filters':{'category':'4'}})

    def test_bangumi_search_filters_and_identity(self):
        _, body = bangumi_request({'query':'进击的巨人','filters':{'year':'2020'}})
        self.assertFalse(body['filter']['nsfw'])
        self.assertEqual(body['filter']['air_date'],['>=2020-01-01','<=2020-12-31'])
        item = normalize_bangumi({'id':123,'platform':'剧场版','name_cn':'电影','date':'2025-01-01'})
        self.assertEqual(item['tmdbId'],'')
        self.assertEqual(item['mediaType'],'movie')


class DiscoveryHandlerTests(unittest.TestCase):
    def setUp(self):
        import dev_server
        self.server=dev_server
        self.handler=Mock()
        self.handler._read_json_body.return_value={'mediaType':'movie','page':1}

    def test_feed_uses_total_pages_and_normalized_card(self):
        self.handler._hdhive_tmdb_fetcher.return_value={'results':[{'id':550,'title':'搏击俱乐部','release_date':'1999-10-15'}],'total_pages':1,'total_results':1}
        self.server.AppHandler._handle_discovery_feed(self.handler)
        result=self.handler._send_json.call_args.args[1]
        self.assertFalse(result['hasMore'])
        self.assertEqual(result['items'][0]['tmdbId'],'550')

    def test_feed_invalid_request_never_calls_upstream(self):
        self.handler._read_json_body.return_value={'page':1000}
        self.server.AppHandler._handle_discovery_feed(self.handler)
        self.handler._hdhive_tmdb_fetcher.assert_not_called()
        self.assertEqual(self.handler._send_json.call_args.args[0],400)

    def test_errors_do_not_leak_credentials(self):
        self.handler._hdhive_tmdb_fetcher.side_effect=RuntimeError('secret URL Bearer ABC')
        self.server.AppHandler._handle_discovery_feed(self.handler)
        self.assertNotIn('ABC',str(self.handler._send_json.call_args))

    def test_detail_validates_id(self):
        self.handler._read_json_body.return_value={'tmdbId':'../550','mediaType':'movie'}
        self.server.AppHandler._handle_discovery_detail(self.handler)
        self.handler._hdhive_tmdb_fetcher.assert_not_called()
        self.assertEqual(self.handler._send_json.call_args.args[0],400)

    def test_movie_detail_appends_real_related_sections(self):
        self.handler._read_json_body.return_value={'tmdbId':'550','mediaType':'movie'}
        self.handler._hdhive_tmdb_fetcher.return_value={'id':550,'title':'电影','credits':{'cast':[]},'recommendations':{'results':[]},'similar':{'results':[]}}
        self.server.AppHandler._handle_discovery_detail(self.handler)
        path=self.handler._hdhive_tmdb_fetcher.call_args.args[0]
        self.assertEqual(parse_qs(urlsplit(path).query)['append_to_response'],['credits,external_ids,recommendations,similar'])
        self.assertTrue(self.handler._send_json.call_args.args[1]['detail']['similarAvailable'])

    def test_tv_detail_uses_aggregate_cast(self):
        self.handler._read_json_body.return_value={'tmdbId':'42','mediaType':'tv'}
        self.handler._hdhive_tmdb_fetcher.return_value={'id':42,'name':'全剧','credits':{'cast':[{'name':'本季'}]},'aggregate_credits':{'cast':[{'id':1,'name':'全剧演员','roles':[{'character':'角色甲'},{'character':'角色乙'}]}]}}
        self.server.AppHandler._handle_discovery_detail(self.handler)
        self.assertIn('aggregate_credits',self.handler._hdhive_tmdb_fetcher.call_args.args[0])
        person=self.handler._send_json.call_args.args[1]['detail']['castMembers'][0]
        self.assertEqual(person['name'],'全剧演员')
        self.assertEqual(person['character'],'角色甲 / 角色乙')

    def test_routes_require_auth(self):
        for route in ('/api/discovery/feed','/api/discovery/detail','/api/discovery/library'):
            self.assertFalse(self.server.AppHandler._is_auth_exempt(self.handler,method='POST',path=route))

    def test_library_rejects_oversized_batch(self):
        self.handler._read_json_body.return_value={'items':[{}]*81}
        self.server.AppHandler._handle_discovery_library(self.handler)
        self.assertEqual(self.handler._send_json.call_args.args[0],400)


if __name__=='__main__':unittest.main()

class DiscoveryRoutingTests(unittest.TestCase):
    def test_native_reads_use_application_proxy_and_calendar_weekday(self):
        import io, json, dev_server
        handler=Mock()
        handler._read_json_body.return_value={'source':'bangumi_calendar','filters':{'weekday':'2'}}
        response=Mock()
        response.read.return_value=json.dumps([{'weekday':{'id':1},'items':[{'id':1,'name':'Mon'}]},{'weekday':{'id':2},'items':[{'id':2,'name':'Tue'}]}]).encode()
        response.__enter__=Mock(return_value=response)
        response.__exit__=Mock(return_value=False)
        with patch.object(dev_server,'_urlopen_global',return_value=response) as opener:
            dev_server.AppHandler._handle_discovery_feed(handler)
            self.assertEqual(opener.call_args.args[0].full_url,'https://api.bgm.tv/calendar')
        payload=handler._send_json.call_args.args[1]
        self.assertEqual([i['title'] for i in payload['items']],['Tue'])
        self.assertFalse(payload['hasMore'])

    def test_unknown_source_is_rejected(self):
        import dev_server
        handler=Mock()
        handler._read_json_body.return_value={'source':'https://untrusted/'}
        dev_server.AppHandler._handle_discovery_feed(handler)
        self.assertEqual(handler._send_json.call_args.args[0],400)
        handler._hdhive_tmdb_fetcher.assert_not_called()


class DiscoveryDetailTests(unittest.TestCase):
    def test_people_images_are_bounded_and_untrusted_urls_rejected(self):
        rows=[{'id':1,'name':'演员','profile_path':'/portrait_123.jpg','character':'主角'}, {'id':1,'name':'重复'}, {'id':2,'name':'无照片','profile_path':'https://untrusted/'}]
        result=normalize_discovery_detail({'id':42,'credits':{'cast':rows}},'movie')
        self.assertEqual(len(result['castMembers']),2)
        self.assertTrue(result['castMembers'][0]['profileUrl'].endswith('/w185/portrait_123.jpg'))
        self.assertEqual(result['castMembers'][1]['profileUrl'],'')
        result=normalize_discovery_detail({'credits':{'cast':[{'id':i,'name':str(i)} for i in range(50)]}},'movie')
        self.assertEqual(len(result['castMembers']),30)

    def test_related_identity_excludes_self_duplicate_adult_and_invalid(self):
        rows=[{'id':42},{'id':123,'name':'整部剧','poster_path':'/series_poster.jpg'},{'id':123},{'id':456,'adult':True},{'id':'../evil'}]
        result=normalize_discovery_detail({'id':42,'recommendations':{'results':rows}},'tv')
        self.assertEqual([item['tmdbId'] for item in result['recommendations']],['123'])
        self.assertEqual(result['recommendations'][0]['mediaType'],'tv')
        self.assertTrue(result['recommendations'][0]['posterUrl'].endswith('/series_poster.jpg'))
        self.assertTrue(result['recommendationsAvailable'])
        self.assertFalse(result['similarAvailable'])

    def test_no_related_data_never_becomes_fake_recommendations(self):
        result=normalize_discovery_detail({'id':42,'poster_path':'/main_poster.jpg'},'movie')
        self.assertEqual(result['recommendations'],[])
        self.assertEqual(result['similar'],[])
        self.assertEqual(result['castMembers'],[])


class UnifiedDiscoverySearchTests(unittest.TestCase):
    def search(self, payload, mp=None, fetch=None):
        from backend_modules.discovery_service import unified_discovery_search
        return unified_discovery_search(payload, moviepilot_search=mp, tmdb_fetch=fetch or Mock())

    def test_moviepilot_search_name_year_dedup_and_type(self):
        mp = Mock(return_value={"ok": True, "result": [
            {"tmdb_id": 42, "title": "作品", "year": "2024", "type": "电影"},
            {"tmdb_id": 42, "title": "作品", "year": "2024", "type": "电影"},
            {"tmdb_id": 42, "title": "同编号剧集", "year": "2024", "type": "电视剧"},
            {"tmdb_id": 50, "title": "旧作品", "year": "2023", "type": "电影"},
        ]})
        fetch = Mock()
        result = self.search({"query": "作品（2024）"}, mp, fetch)
        mp.assert_called_once_with("作品")
        fetch.assert_not_called()
        self.assertEqual(result["provider"], "moviepilot")
        self.assertEqual(len(result["items"]), 2)
        self.assertEqual({row["mediaType"] for row in result["items"]}, {"movie", "tv"})
        self.assertFalse(result["hasMore"])
        result = self.search({"query": "作品 2024", "mediaType": "tv"}, mp)
        self.assertEqual([row["title"] for row in result["items"]], ["同编号剧集"])

    def test_number_search_does_not_use_moviepilot_and_handles_not_found(self):
        import urllib.error
        def fetch(path):
            if path.startswith("/tv/"):
                raise urllib.error.HTTPError("https://example", 404, "Not found", {}, None)
            return {"id": 550, "title": "搏击俱乐部", "release_date": "1999-10-15"}
        mp = Mock()
        result = self.search({"query": "TMDB:550"}, mp, fetch)
        mp.assert_not_called()
        self.assertEqual(result["items"][0]["tmdbId"], "550")
        self.assertEqual(len(result["items"]), 1)
        self.assertFalse(result["hasMore"])

    def test_multi_source_moviepilot_cards_merge_without_losing_distinct_identities(self):
        mp=Mock(return_value={"ok":True,"result":[
            {"title":"作品","year":2024,"type":"电影","media_source":"douban","media_id":111,"overview":"简介"},
            {"title":"作品","year":2024,"type":"电影","media_source":"themoviedb","media_id":42},
            {"title":"作品","year":2024,"type":"电影","tmdb_id":43},
            {"title":"作品","year":2024,"type":"电视剧","tmdb_id":42},
        ]})
        result=self.search({"query":"作品"},mp)
        self.assertEqual(len(result['items']),3)
        self.assertEqual(result['items'][0]['tmdbId'],'42')
        self.assertEqual(result['items'][0]['overview'],'简介')

    def test_fallback_is_explicit_and_uses_paginated_tmdb(self):
        mp = Mock(return_value={"ok": False, "message": "private token secret"})
        fetch = Mock(return_value={"results": [{"id": 9, "title": "标题", "release_date": "2024-01-01"}], "total_pages": 3})
        result = self.search({"query": "标题 2024", "mediaType": "movie"}, mp, fetch)
        self.assertEqual(result["provider"], "tmdb")
        self.assertTrue(result["hasMore"])
        self.assertIn("已切换", result["note"])
        self.assertNotIn("secret", str(result))
        self.assertEqual(parse_qs(urlsplit(fetch.call_args.args[0]).query)["year"], ["2024"])
        self.search({"query": "标题 2024", "mediaType": "movie", "provider": "tmdb", "page": 2}, mp, fetch)
        mp.assert_called_once()
        self.assertEqual(parse_qs(urlsplit(fetch.call_args.args[0]).query)["page"], ["2"])

    def test_empty_success_does_not_hide_errors_or_invoke_fallback(self):
        fetch = Mock()
        result = self.search({"query": "无匹配名称"}, Mock(return_value={"ok": True, "result": []}), fetch)
        self.assertEqual(result["items"], [])
        fetch.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "搜索暂时无法读取"):
            self.search({"query": "标题"}, Mock(side_effect=RuntimeError("Bearer secret")), Mock(side_effect=RuntimeError("private URL secret")))

    def test_partial_result_warns_about_failed_type(self):
        def fetch(path):
            if path.startswith("/search/tv"):
                raise RuntimeError("failed")
            return {"results": [{"id": 1, "title": "电影"}], "total_pages": 1}
        result = self.search({"query": "电影"}, fetch=fetch)
        self.assertEqual(len(result["items"]), 1)
        self.assertIn("部分类型读取失败", result["note"])

    def test_invalid_search_never_calls_providers(self):
        for payload in ({"query": ""}, {"query": "A" * 101}, {"query": "X", "page": 501}, {"query": "X", "mediaType": "file"}, {"query": "X", "provider": "invalid"}):
            mp, fetch = Mock(), Mock()
            with self.assertRaises(ValueError):
                self.search(payload, mp, fetch)
            mp.assert_not_called(); fetch.assert_not_called()

    def test_handler_rejects_non_object_body(self):
        import dev_server
        handler = Mock()
        handler._read_json_body.return_value = []
        dev_server.AppHandler._handle_discovery_search(handler)
        self.assertEqual(handler._send_json.call_args.args[0], 400)
