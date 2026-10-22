import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock
from backend_modules.infra_service import InfraService


class UpdateCacheTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.service = InfraService(data_dir=Path(self.directory.name))
        self.addCleanup(self.directory.cleanup)
        self.addCleanup(lambda: self.service.operations._executor.shutdown(wait=True))

    def seed(self, age=0):
        payload = {'hostId': 'local', 'updates': {'web': {'status': 'update', 'updateAvailable': True}}, 'checkedAt': 'saved'}
        self.service._update_check_cache['local'] = {'at': time.time()-age, 'payload': payload}
        self.service._save_update_cache()
        return payload

    def test_restart_reads_snapshot_without_registry(self):
        self.seed()
        restarted = InfraService(data_dir=Path(self.directory.name))
        self.addCleanup(lambda: restarted.operations._executor.shutdown(wait=True))
        restarted.check_image_updates = Mock(side_effect=AssertionError('must use cache'))
        result = restarted.image_updates_snapshot('local')
        self.assertTrue(result['updates']['web']['updateAvailable'])
        self.assertFalse(result['refreshing'])
        restarted.check_image_updates.assert_not_called()

    def test_stale_returns_immediately_and_refresh_is_single_flight(self):
        self.seed(700)
        entered, release, done = threading.Event(), threading.Event(), threading.Event()
        def check(*args, **kwargs):
            entered.set()
            release.wait(3)
            done.set()
        self.service.check_image_updates = Mock(side_effect=check)
        try:
            first = self.service.image_updates_snapshot('local')
            self.assertTrue(entered.wait(1))
            self.assertTrue(first['refreshing'])
            self.assertTrue(first['updates']['web']['updateAvailable'])
            for _ in range(5):
                self.assertTrue(self.service.image_updates_snapshot('local', force=True)['refreshing'])
            self.service.check_image_updates.assert_called_once()
        finally:
            release.set()
            self.assertTrue(done.wait(1))

    def test_failed_refresh_keeps_cache_and_backs_off(self):
        self.seed(700)
        self.service.check_image_updates = Mock(side_effect=RuntimeError('offline'))
        self.service.image_updates_snapshot('local')
        deadline = time.monotonic()+1
        while self.service._update_refreshing and time.monotonic()<deadline:
            time.sleep(.005)
        result = self.service.image_updates_snapshot('local')
        self.assertEqual(result['error'], 'offline')
        self.assertTrue(result['updates']['web']['updateAvailable'])
        self.service.check_image_updates.assert_called_once()

    def test_invalidated_snapshot_does_not_return_after_restart(self):
        self.seed()
        self.service._update_check_cache.pop('local')
        self.service._save_update_cache()
        restarted = InfraService(data_dir=Path(self.directory.name))
        self.addCleanup(lambda: restarted.operations._executor.shutdown(wait=True))
        self.assertEqual(restarted._update_check_cache, {})

    def test_corrupt_cache_is_ignored(self):
        self.service._update_cache_file.write_text('{oops')
        restarted = InfraService(data_dir=Path(self.directory.name))
        self.addCleanup(lambda: restarted.operations._executor.shutdown(wait=True))
        self.assertEqual(restarted._update_check_cache, {})
