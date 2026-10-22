import ast
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any
from backend_modules.ranking_analysis import new_analysis, record_analysis, public_analysis


class AnalysisTests(unittest.TestCase):
    def test_daily_and_user_totals_keep_estimates_and_unknown_dates_explicit(self):
        analysis = new_analysis()
        ts = datetime(2026, 10, 16, 12).timestamp()
        record_analysis(analysis, {"playedTs": ts, "playedAt": "2026-10-16T12:00:00", "userName": "Alice"}, 24, True)
        record_analysis(analysis, {"playedTs": ts, "userName": "alice"}, 3)
        record_analysis(analysis, {"playedTs": "broken", "userName": "Bob"}, 0)
        result = public_analysis(analysis)
        self.assertEqual(result["daily"], [{"date": "2026-10-16", "playCount": 2, "durationMinutes": 27}])
        self.assertEqual(result["viewerCount"], 2)
        self.assertEqual(result["viewers"][0]["playCount"], 2)
        self.assertEqual(result["unknownTimeCount"], 1)
        self.assertEqual(result["missingDurationCount"], 1)
        self.assertTrue(any(event["estimated"] for event in result["recentEvents"]))

    def test_recent_events_are_bounded_and_ordered_independent_of_input_order(self):
        analysis = new_analysis()
        for i in reversed(range(20)):
            record_analysis(analysis, {"playedTs": 1700000000+i*60, "userName": str(i)}, 2)
        result = public_analysis(analysis)
        self.assertEqual(len(result["recentEvents"]), 8)
        self.assertEqual(result["recentEvents"][0]["userName"], "19")
        self.assertEqual(len(result["viewers"]), 12)
        self.assertEqual(result["viewerCount"], 20)

    def test_handler_aggregation_keeps_analysis_in_the_same_work_and_scope(self):
        source = ast.parse(Path('dev_server.py').read_text())
        fn = next(n for n in ast.walk(source) if isinstance(n, ast.FunctionDef) and n.name == '_aggregate_annual_items')
        namespace = dict(Any=Any, new_analysis=new_analysis, record_analysis=record_analysis, public_analysis=public_analysis)
        exec(compile(ast.Module(body=[fn], type_ignores=[]), 'ranking', 'exec'), namespace)
        class Handler:
            def _annual_resolve_aggregate(self, event, detail, items, **kw):
                work = detail.get('SeriesId', event['itemId'])
                return {'id': work, 'key': work, 'name': work, 'type': 'series'}
            def _annual_runtime_minutes(self, ticks):
                return int(ticks or 0) // 600000000
            def _annual_datetime_ts(self, value):
                return datetime.fromisoformat(value).timestamp() if value else 0
        rows = namespace['_aggregate_annual_items'](Handler(), api_base='', api_key='',
            events=[dict(itemId='e1', userName='Alice', playedAt='2026-10-16T12:00:00', playedTs=datetime(2026,10,16,12).timestamp(), durationMin=2),
                    dict(itemId='e2', userName='Bob', playedAt='2026-10-16T13:00:00', playedTs=datetime(2026,10,16,13).timestamp(), durationMin=0)],
            item_details={'e1': {'SeriesId':'series'}, 'e2': {'SeriesId':'series','RunTimeTicks':24*600000000}})
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['playCount'], 2)
        self.assertEqual(row['duration'], 26)
        self.assertEqual(row['estimatedPlayCount'], 1)
        self.assertEqual(sum(day['playCount'] for day in row['analysis']['daily']), row['playCount'])
        self.assertEqual(sum(day['durationMinutes'] for day in row['analysis']['daily']), row['duration'])
        self.assertNotIn('_analysis', row)


if __name__ == '__main__':
    unittest.main()
