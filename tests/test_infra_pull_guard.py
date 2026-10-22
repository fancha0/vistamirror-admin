import json
import os
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from backend_modules.infra_pull_progress import PullGuard
from backend_modules.infra_service import InfraError, LocalDockerClient

class PullGuardTests(unittest.TestCase):
    def test_heartbeats_and_repeated_bytes_do_not_extend_deadline(self):
        now=[0];guard=PullGuard(100,10,30,clock=lambda:now[0])
        guard.feed({'id':'a','status':'Downloading','progressDetail':{'current':10}})
        now[0]=9;guard.feed({'id':'a','status':'Downloading','progressDetail':{'current':10}})
        now[0]=11;self.assertEqual(guard.check()[0],'image_pull_stalled')

    def test_extraction_gets_its_own_longer_stall_window(self):
        now=[0];guard=PullGuard(100,10,30,clock=lambda:now[0])
        guard.feed({'id':'a','status':'Extracting','progressDetail':{'current':1}})
        now[0]=20;self.assertIsNone(guard.check())
        now[0]=31;self.assertEqual(guard.check()[0],'image_pull_stalled')

    def test_total_deadline_cannot_be_extended_by_byte_progress(self):
        now=[0];guard=PullGuard(10,5,20,clock=lambda:now[0])
        for tick in range(1,12):
            now[0]=tick;guard.feed({'id':'a','status':'Downloading','progressDetail':{'current':tick}})
        self.assertEqual(guard.check()[0],'image_pull_deadline')

    def test_new_completed_layer_counts_as_progress_but_duplicate_does_not(self):
        now=[0];guard=PullGuard(100,10,20,clock=lambda:now[0])
        now[0]=8;guard.feed({'id':'a','status':'Pull complete'})
        now[0]=16;guard.feed({'id':'a','status':'Pull complete'})
        self.assertIsNone(guard.check());now[0]=19
        self.assertEqual(guard.check()[0],'image_pull_stalled')

    def _blocked_stream(self, progressing, expected):
        with tempfile.TemporaryDirectory() as directory:
            path=str(Path(directory)/'docker.sock');listener=socket.socket(socket.AF_UNIX);listener.bind(path);listener.listen(1)
            def serve():
                client,_=listener.accept()
                with client:
                    client.recv(8192)
                    client.sendall(b'HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n')
                    try:
                        for i in range(50):
                            event={'id':'a','status':'Downloading','progressDetail':{'current':i if progressing else 1,'total':100}}
                            if progressing is not None:client.sendall(json.dumps(event).encode()+b'\n')
                            time.sleep(.08)
                    except OSError:pass
            worker=threading.Thread(target=serve,daemon=True);worker.start();start=time.monotonic()
            try:
                with patch.dict(os.environ,{'APP_DOCKER_PULL_TOTAL_SECONDS':'1' if progressing else '5','APP_DOCKER_PULL_STALL_SECONDS':'3' if progressing else '1'}):
                    with self.assertRaises(InfraError) as error:LocalDockerClient(path).pull_image_stream('test/image')
                self.assertEqual(error.exception.code,expected)
                self.assertLess(time.monotonic()-start,3)
            finally:listener.close();worker.join(timeout=2)

    def test_real_socket_repeating_heartbeats_is_stopped(self):self._blocked_stream(False,'image_pull_stalled')
    def test_real_socket_continuous_bytes_still_hit_total_deadline(self):self._blocked_stream(True,'image_pull_deadline')

    def test_real_socket_silence_is_interrupted(self):self._blocked_stream(None,'image_pull_stalled')
