import io
import json
import unittest
import urllib.error
from unittest.mock import patch
from backend_modules.ai_assistant import (default_ai_config, chat_completion, stream_chat_completion,
    AIRequestError, public_ai_config, mask_ai_config, merge_ai_draft, validate_ai_config)
from backend_modules.ai_protocols import build_request


class ProtocolTests(unittest.TestCase):
    def test_application_user_agent_and_case_insensitive_override(self):
        from backend_modules.ai_protocols import headers
        self.assertEqual(headers(self.config())['User-Agent'], 'VistaMirror/1.0')
        result = headers(self.config(extraHeaders={'user-agent': 'CustomClient/2'}), stream=True)
        self.assertEqual([(k, v) for k, v in result.items() if k.lower() == 'user-agent'], [('user-agent', 'CustomClient/2')])
        self.assertEqual(result['Accept'], 'text/event-stream')

    def config(self, **kwargs):
        return dict(default_ai_config(), **dict(enabled=True, apiKey='secret-key', baseUrl='https://example.test/v1', model='test', **kwargs))

    def test_all_protocols_text_and_stream(self):
        fixtures = {
            'chat': ({'choices':[{'message':{'content':'你好'}}]}, {'choices':[{'delta':{'content':'你好'}}]}, '/chat/completions', 'Authorization'),
            'responses': ({'output':[{'type':'message','content':[{'type':'output_text','text':'你好'}]}]}, {'type':'response.output_text.delta','delta':'你好'}, '/responses', 'Authorization'),
            'anthropic': ({'content':[{'type':'text','text':'你好'}]}, {'type':'content_block_delta','delta':{'type':'text_delta','text':'你好'}}, '/messages', 'X-api-key'),
            'gemini': ({'candidates':[{'content':{'parts':[{'text':'hidden','thought':True},{'text':'你好'}]}}]}, {'candidates':[{'content':{'parts':[{'text':'你好'}]}}]}, ':generateContent', 'X-goog-api-key'),
        }
        for protocol, (body,event,path,auth) in fixtures.items():
            with self.subTest(protocol=protocol), patch.dict('os.environ', {}, clear=True):
                cfg=self.config(protocol=protocol)
                with patch('urllib.request.urlopen', return_value=io.BytesIO(json.dumps(body).encode())) as request:
                    self.assertEqual(chat_completion(config=cfg,messages=[{'role':'user','content':'hello'}]),'你好')
                    req=request.call_args.args[0]
                    self.assertTrue(req.full_url.endswith(path))
                    self.assertIn(auth,dict(req.header_items()))
                raw=('event: message\n: keepalive\ndata: '+json.dumps(event)+'\n\ndata: [DONE]\n\n').encode()
                with patch('urllib.request.urlopen', return_value=io.BytesIO(raw)) as request:
                    self.assertEqual(''.join(stream_chat_completion(config=cfg,messages=[{'role':'user','content':'hello'}])),'你好')
                    self.assertEqual(request.call_count,1)

    def test_optional_parameters_and_required_claude_limit(self):
        for protocol in ('chat','responses','anthropic','gemini'):
            cfg=self.config(protocol=protocol,temperatureMode='default',tokenLimitMode='default')
            _,body,_=build_request(cfg,[{'role':'system','content':'system'},{'role':'user','content':'hello'}])
            self.assertNotIn('temperature',body)
            self.assertNotIn('generationConfig',body)
            self.assertEqual('max_tokens' in body, protocol=='anthropic')
            if protocol=='anthropic': self.assertEqual(body['system'],'system')
            if protocol=='responses': self.assertEqual(body['instructions'],'system')
        _,body,_=build_request(self.config(chatTokenField='max_completion_tokens'),[])
        self.assertIn('max_completion_tokens',body)
        self.assertNotIn('max_tokens',body)

    def test_noauth_and_secret_headers(self):
        cfg=self.config(authMode='none',extraHeaders={'User-Agent':'private-value'})
        cfg['apiKey']=''
        self.assertIsNone(validate_ai_config(cfg)[1])
        _,_,headers=build_request(cfg,[])
        self.assertNotIn('Authorization',headers)
        self.assertEqual(headers['User-Agent'],'private-value')
        self.assertNotIn('private-value',json.dumps(public_ai_config(cfg)))
        self.assertNotIn('private-value',json.dumps(mask_ai_config(cfg)))
        self.assertEqual(merge_ai_draft(cfg,{})['extraHeaders'],cfg['extraHeaders'])
        self.assertEqual(merge_ai_draft(cfg,{'clearExtraHeaders':True})['extraHeaders'],{})

    def test_http_errors_not_retryable_and_redacted(self):
        for code in (401,402,403,429):
            error=urllib.error.HTTPError('https://example.test',code,'error',{},io.BytesIO(b'{"error":{"message":"secret-key private-value"}}'))
            with patch.dict('os.environ',{},clear=True), patch('urllib.request.urlopen',side_effect=error) as request:
                with self.assertRaises(AIRequestError) as caught:
                    list(stream_chat_completion(config=self.config(extraHeaders={'User-Agent':'private-value'}),messages=[]))
                self.assertFalse(caught.exception.allow_stream_fallback)
                self.assertEqual(caught.exception.status,code)
                self.assertNotIn('private-value',str(caught.exception))
                self.assertNotIn('secret-key',str(caught.exception))
                self.assertEqual(request.call_count,1)

    def test_explicit_stream_unsupported_allows_fallback(self):
        error=urllib.error.HTTPError('https://example.test',400,'error',{},io.BytesIO(b'{"error":{"message":"stream unsupported"}}'))
        with patch.dict('os.environ',{},clear=True), patch('urllib.request.urlopen',side_effect=error):
            with self.assertRaises(AIRequestError) as caught:
                list(stream_chat_completion(config=self.config(),messages=[]))
            self.assertTrue(caught.exception.allow_stream_fallback)

    def test_header_injection_rejected(self):
        for headers in ({'User-Agent':'a\r\nb'}, {'Authorization':'override'}, {'X-Test':123}):
            self.assertIsNotNone(validate_ai_config(self.config(extraHeaders=headers))[1])

if __name__=='__main__': unittest.main()
