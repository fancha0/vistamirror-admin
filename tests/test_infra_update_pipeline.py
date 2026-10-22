import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock
from backend_modules.infra_service import InfraOperationManager, InfraService, InfraError, _container_image_ref
from backend_modules.infra_pull_progress import PullProgress
from test_infra_updates import RecreateDocker


class PipelineTests(unittest.TestCase):
    def wait(self, predicate):
        until=time.monotonic()+3
        while time.monotonic()<until:
            if predicate(): return
            time.sleep(.01)
        self.fail('operation did not reach expected state')

    def test_two_pulls_parallel_switch_serial_and_failures_do_not_switch(self):
        with tempfile.TemporaryDirectory() as directory:
            manager=InfraOperationManager(Path(directory)/'ops.json')
            gate=threading.Event(); entered=[]; switches=[]; active=[0]; peak=[0]
            lock=threading.Lock()
            def prepare(report):
                with lock: entered.append(1)
                gate.wait(2)
                return {'imageId':'prepared'}
            def switch(report, prepared):
                with lock:
                    active[0]+=1;peak[0]=max(peak[0],active[0]);switches.append(prepared)
                time.sleep(.03)
                with lock: active[0]-=1
                return {'exitCode':0}
            try:
                for target in ['a','b','c']:
                    manager.submit(host_id='host',action='container_update',target=target,description=target,callback=switch,prepare=prepare)
                self.wait(lambda:len(entered)==2)
                self.assertEqual(switches,[])
                self.assertEqual(len(entered),2)
                gate.set()
                self.wait(lambda:all(r['status']=='success' for r in manager.list()))
                self.assertEqual(len(switches),3);self.assertEqual(peak[0],1)
                callback=Mock()
                manager.submit(host_id='host',action='container_update',target='fail',description='fail',callback=callback,prepare=Mock(side_effect=RuntimeError('pull failed')))
                self.wait(lambda:any(r['target']=='fail' and r['status']=='failed' for r in manager.list()))
                callback.assert_not_called()
            finally:
                gate.set();manager._prepare_executor.shutdown(wait=True);manager._executor.shutdown(wait=True)

    def test_unchanged_image_skips_all_writes_and_pin_avoids_tag_race(self):
        client=RecreateDocker();image_id='sha256:'+'b'*64
        client.old['Image']=image_id
        result=client.recreate_container('web','nginx:latest',prepared_image_id=image_id,expected_container_id='old-id')
        self.assertTrue(result['skipped']);client.container_action.assert_not_called();client.create_container.assert_not_called()
        client.old['Image']='sha256:'+'a'*64
        client.recreate_container('web','nginx:latest',prepared_image_id=image_id,expected_container_id='old-id')
        payload=client.create_container.call_args.args[1]
        self.assertEqual(payload['Image'],image_id)
        self.assertEqual(_container_image_ref(payload),'nginx:latest')
        client.pull_image_stream.assert_not_called()

    def test_replaced_container_and_missing_prepared_image_never_stop(self):
        for changed in (True,False):
            client=RecreateDocker()
            if not changed:client.inspect_image.side_effect=InfraError('removed')
            with self.assertRaises(InfraError):
                client.recreate_container('web','nginx:latest',prepared_image_id='sha256:'+'b'*64,expected_container_id='changed' if changed else 'old-id')
            client.container_action.assert_not_called()

    def test_shared_image_coalesces_and_failed_pull_can_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            service=InfraService(data_dir=Path(directory));client=Mock();service._local_docker=lambda:client
            gate=threading.Event();started=threading.Event()
            def pull(*args):started.set();gate.wait(2);return {'imageId':'id'}
            client.prepare_image.side_effect=pull
            results=[]
            workers=[threading.Thread(target=lambda:results.append(service._prepare_shared_image('image',Mock()))) for _ in range(2)]
            try:
                for t in workers:t.start()
                self.assertTrue(started.wait(1));gate.set()
                for t in workers:t.join(2)
                self.assertEqual(results,[{'imageId':'id'}]*2);client.prepare_image.assert_called_once()
                client.prepare_image.side_effect=RuntimeError('offline')
                with self.assertRaises(RuntimeError):service._prepare_shared_image('other',Mock())
                client.prepare_image.side_effect=None;client.prepare_image.return_value={'imageId':'new'}
                self.assertEqual(service._prepare_shared_image('other',Mock()),{'imageId':'new'})
            finally:
                gate.set();service.operations._prepare_executor.shutdown(wait=True);service.operations._executor.shutdown(wait=True)

    def test_single_update_does_not_load_entire_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            service=InfraService(data_dir=Path(directory));client=Mock();service._local_docker=lambda:client
            client.inspect_container.return_value={'Id':'old','Name':'/web','Config':{'Image':'nginx:latest'}}
            client.assert_update_supported=Mock()
            service.docker_inventory=Mock(side_effect=AssertionError('unnecessary inventory'))
            service.operations.submit=Mock(return_value={})
            service.submit_container_update('local-docker','web')
            self.assertIn('prepare',service.operations.submit.call_args.kwargs)
            service.docker_inventory.assert_not_called()
            service.operations._prepare_executor.shutdown(wait=True);service.operations._executor.shutdown(wait=True)

    def test_download_and_extraction_are_separate_and_byte_counts_survive(self):
        report=Mock();events=PullProgress(report)
        events({'id':'a','status':'Downloading','progressDetail':{'current':100,'total':200}})
        events({'id':'a','status':'Download complete'})
        events({'id':'a','status':'Extracting','progressDetail':{'current':500,'total':1000}})
        self.assertEqual(report.call_args.args[0],'解压镜像')
        details=report.call_args.kwargs['details']
        self.assertEqual(details['downloadedBytes'],200)
        self.assertEqual(details['extractedBytes'],500)

    def test_confirmation_rejects_container_replacement_before_enqueue(self):
        with tempfile.TemporaryDirectory() as directory:
            service = InfraService(data_dir=Path(directory))
            client = Mock()
            service._local_docker = lambda: client
            client.inspect_container.return_value = {'Id': 'new', 'Name': '/web', 'Config': {'Image': 'nginx:latest'}}
            service.operations.submit = Mock()
            try:
                with self.assertRaises(InfraError) as failure:
                    service.submit_container_update('local-docker', 'web', 'nginx:latest', expected_container_id='old')
                self.assertEqual(failure.exception.code, 'container_changed')
                service.operations.submit.assert_not_called()
            finally:
                service.operations._prepare_executor.shutdown(wait=True)
                service.operations._executor.shutdown(wait=True)


    def test_pull_metrics_remain_available_after_completion(self):
        with tempfile.TemporaryDirectory() as directory:
            manager=InfraOperationManager(Path(directory)/'operations.json')
            try:
                def run(report):
                    report('下载镜像', None, log=False, details={'downloadedBytes':123,'layers':2})
                    return {'exitCode':0}
                op=manager.submit(host_id='local-docker',action='image_pull',target='test/image',description='test',callback=run,with_progress=True)
                self.wait(lambda:manager.list()[0]['status']=='success')
                self.assertEqual(manager.list()[0]['pullSummary']['downloadedBytes'],123)
            finally:
                manager._executor.shutdown(wait=True);manager._prepare_executor.shutdown(wait=True)

if __name__=='__main__':unittest.main()
