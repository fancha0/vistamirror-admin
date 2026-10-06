import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

from backend_modules.infra_service import LocalDockerClient


class PullReferenceTests(unittest.TestCase):
    def test_engine_request_pulls_one_tag_and_preserves_explicit_reference(self):
        cases = {
            'cloudnas/clouddrive2': 'cloudnas/clouddrive2:latest',
            'redis': 'redis:latest',
            'registry.local:5000/team/image': 'registry.local:5000/team/image:latest',
            'registry.local:5000/team/image:stable': 'registry.local:5000/team/image:stable',
            'cloudnas/clouddrive2@sha256:' + 'a' * 64: 'cloudnas/clouddrive2@sha256:' + 'a' * 64,
        }
        for supplied, expected in cases.items():
            with self.subTest(image=supplied):
                connection = Mock()
                connection.getresponse.return_value.status = 200
                connection.getresponse.return_value.read1.return_value = b''
                with patch('backend_modules.infra_service.os.path.exists', return_value=True), patch(
                    'backend_modules.infra_service._UnixSocketHTTPConnection', return_value=connection
                ):
                    LocalDockerClient('/test.sock').pull_image_stream(supplied)
                method, path = connection.request.call_args.args
                self.assertEqual(method, 'POST')
                self.assertEqual(parse_qs(urlsplit(path).query)['fromImage'], [expected])


if __name__ == '__main__':
    unittest.main()
