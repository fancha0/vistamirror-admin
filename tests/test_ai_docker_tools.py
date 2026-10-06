import json
import unittest
from unittest.mock import Mock
from backend_modules.ai_docker_tools import query_docker
from backend_modules.infra_service import InfraError


class DockerToolTests(unittest.TestCase):
    def client(self, count=18):
        client=Mock()
        client.containers.return_value=[{'ID':str(i),'Names':f'app-{i:02d}','State':'running' if i%2 else 'exited',
            'Status':'Up' if i%2 else 'Exited','Ports':'80/tcp','Labels':{'password':'hidden-secret'},'Env':['TOKEN=hidden-secret']} for i in range(count)]
        client.stats.return_value={}
        return client

    def test_pages_complete_and_never_return_credentials(self):
        client=self.client()
        first=query_docker('有哪些容器',client=client)
        second=query_docker(first['nextQuestion'],client=client)
        self.assertEqual(first['totalContainers'],18)
        self.assertEqual(len(first['containers'])+len(second['containers']),18)
        self.assertIsNone(second['nextQuestion'])
        self.assertNotIn('hidden-secret',json.dumps(first))
        client.stats.assert_not_called()
        self.assertEqual([c[0] for c in client.method_calls],['containers','containers'])

    def test_resources_select_name_and_missing_is_not_zero(self):
        client=self.client()
        client.stats.return_value={'1':{'CPUPerc':'2.30%','MemUsage':'20 MB / 1 GB','MemPerc':'2%','secret':'hidden-secret'}}
        result=query_docker('app-01 CPU 使用',resources=True,client=client)
        self.assertEqual(result['containers'][0]['cpu'],'2.30%')
        self.assertEqual(len(client.stats.call_args.args[0]),1)
        result=query_docker('app-00 CPU 使用',resources=True,client=client)
        self.assertIsNone(result['containers'][0]['cpu'])
        self.assertFalse(result['containers'][0]['metricsAvailable'])
        self.assertNotIn('hidden-secret',json.dumps(result))

    def test_state_filters_and_bounded_sampling(self):
        client=self.client(50)
        result=query_docker('运行中 第2页',client=client)
        self.assertEqual(result['matchedContainers'],25)
        self.assertEqual(len(result['containers']),10)
        result=query_docker('资源',resources=True,client=client)
        self.assertEqual(len(client.stats.call_args.args[0]),8)
        self.assertTrue(result['partial'])

    def test_missing_socket_is_failure_not_empty_inventory(self):
        client=self.client()
        client.containers.side_effect=InfraError('private detail',code='local_docker_socket_missing')
        result=query_docker('容器',client=client)
        self.assertFalse(result['ok']);self.assertIn('未挂载',result['error'])
        self.assertNotIn('private',json.dumps(result))

if __name__=='__main__':unittest.main()
