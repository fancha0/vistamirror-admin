import io
import unittest
import urllib.error
from unittest.mock import patch
from backend_modules.ai_assistant import list_ai_models

class ModelListErrorTests(unittest.TestCase):
    def error(self, body, status=403):
        error = urllib.error.HTTPError('https://fixture.test/v1/models', status, 'Forbidden', {}, io.BytesIO(body.encode()))
        with patch('backend_modules.ai_assistant.urllib.request.urlopen', side_effect=error):
            with self.assertRaises(ValueError) as caught:
                list_ai_models({'baseUrl':'https://fixture.test/v1','apiKey':'fixture-secret'})
        return str(caught.exception)
    def test_nested_upstream_reason_preserved_and_key_redacted(self):
        result = self.error('{"error":{"message":"Key fixture-secret lacks models:read permission"}}')
        self.assertIn('models:read', result)
        self.assertIn('HTTP 403', result)
        self.assertNotIn('fixture-secret', result)
    def test_top_level_message_preserved(self):
        self.assertIn('subscription expired', self.error('{"message":"subscription expired"}'))
    def test_html_challenge_not_dumped_into_ui(self):
        result = self.error('<html><script>challenge</script></html>')
        self.assertIn('网页拦截响应', result)
        self.assertNotIn('<script>', result)
    def test_empty_response_does_not_guess_invalid_key(self):
        self.assertIn('Key 权限或网关限制', self.error(''))
    def test_unsupported_endpoint_explained(self):
        self.assertIn('未提供此模型列表接口', self.error('', 404))

if __name__ == '__main__': unittest.main()
