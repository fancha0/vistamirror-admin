import copy
import json
import pathlib
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from backend_modules.missing_workspace import merge_missing_recheck, missing_status_counts
from tests import test_missing_episode_service as fixture
import dev_server


class MissingWorkspaceTests(unittest.TestCase):
    def snapshot(self):
        return {'ok': True, 'summary': {'scannedAt': '2026-09-18', 'scannedSeries': 4, 'matchedTmdbSeries': 3},
                'debug': {'calculation': 'shared_strict_ai_result'}, 'warnings': ['keep'], 'rows': [
                    {'embySeriesId': 'a', 'seriesName': 'A', 'status': 'missing', 'missingLabels': ['S01E01','S01E02']},
                    {'embySeriesId': 'b', 'seriesName': 'B', 'status': 'missing', 'missingLabels': ['S01E09']},
                    {'embySeriesId': 'c', 'seriesName': 'C', 'status': 'review', 'referenceMissingLabels': ['S01E01']},
                    {'embySeriesId': 'd', 'seriesName': 'D', 'status': 'match_failed'}]}

    def test_single_completion_preserves_other_rows_and_global_scan_time(self):
        original = self.snapshot()
        result = merge_missing_recheck(original, {'embySeriesId': 'a', 'status': 'complete', 'scannedAt': '2026-10-12'})
        self.assertEqual(['b','c','d'], [r['embySeriesId'] for r in result['rows']])
        self.assertEqual(1, result['summary']['missingEpisodeCount'])
        self.assertEqual(1, result['summary']['reviewSeries'])
        self.assertEqual('2026-09-18', result['summary']['scannedAt'])
        self.assertEqual('2026-10-12', result['summary']['lastCheckedAt'])
        self.assertEqual(4, len(original['rows']))

    def test_identity_resolution_updates_statistics_without_counting_reference(self):
        result = merge_missing_recheck(self.snapshot(), {'embySeriesId': 'd', 'status': 'review', 'referenceMissingLabels': ['S01E99']})
        self.assertEqual(4, result['summary']['matchedTmdbSeries'])
        self.assertEqual(0, result['summary']['unknownMatchCount'])
        self.assertEqual(3, result['summary']['missingEpisodeCount'])

    def test_stale_row_and_bad_status_never_mutate_snapshot(self):
        snapshot = self.snapshot()
        before = copy.deepcopy(snapshot)
        for row in [{'embySeriesId':'z','status':'complete'}, {'embySeriesId':'a','status':'bad'}]:
            with self.assertRaises(ValueError): merge_missing_recheck(snapshot, row)
        self.assertEqual(before, snapshot)

    def test_single_scan_reuses_strict_inspector_and_excludes_future(self):
        service = fixture.MissingEpisodeServiceTests()._service(episodes=[{'ParentIndexNumber':1,'IndexNumber':1}],
                    tmdb_season_episodes=[{'episode_number':1,'air_date':'2025-01-01'}, {'episode_number':2,'air_date':'2099-01-01'}])
        original = service.emby_fetcher
        series = service.emby_rows[0]
        service.emby_fetcher = lambda path: series if path.startswith('/Items/series-1?') else original(path)
        result = service.scan_one('series-1')
        self.assertEqual('complete', result['row']['status'])
        self.assertEqual([], result['row']['missingLabels'])
        with self.assertRaises(ValueError): service.scan_one('../invalid')

    def test_failed_single_job_and_failed_full_listing_keep_saved_snapshot(self):
        with tempfile.TemporaryDirectory() as folder:
            file = pathlib.Path(folder)/'missing.json'
            file.write_text(json.dumps(self.snapshot()))
            saved = file.read_bytes()
            handler = MagicMock()
            handler._read_missing_scan_cache.return_value = self.snapshot()
            service = MagicMock()
            service.scan_one.side_effect = RuntimeError('upstream unavailable')
            service.scan.return_value = {'debug': {'upstreamError':'offline'}, 'rows': []}
            with patch.object(dev_server, 'MISSING_SCAN_CACHE_FILE', file):
                dev_server.AppHandler._run_missing_scan_job(handler, service=service, scan_limit=100, series_id='a')
                self.assertEqual(saved, file.read_bytes())
                self.assertFalse(dev_server._missing_scan_state_snapshot()['running'])
                self.assertTrue(dev_server._missing_scan_state_snapshot()['error'])
                dev_server.AppHandler._run_missing_scan_job(handler, service=service, scan_limit=100)
                self.assertEqual(saved, file.read_bytes())

    def test_single_worker_persists_only_updated_series(self):
        with tempfile.TemporaryDirectory() as folder:
            file = pathlib.Path(folder)/'missing.json'
            handler = MagicMock()
            handler._read_missing_scan_cache.return_value = self.snapshot()
            service = MagicMock()
            service.scan_one.return_value = {'row': {'embySeriesId':'a','status':'complete','scannedAt':'now'}}
            with patch.object(dev_server, 'MISSING_SCAN_CACHE_FILE', file):
                dev_server.AppHandler._run_missing_scan_job(handler, service=service, scan_limit=100, series_id='a')
                result = json.loads(file.read_text())
                self.assertEqual(['b','c','d'], [r['embySeriesId'] for r in result['rows']])
                self.assertEqual('2026-09-18', result['summary']['scannedAt'])


if __name__ == '__main__': unittest.main()
