import io
import json
import unittest
import urllib.error
from unittest.mock import patch
from backend_modules.ai_assistant import default_ai_config, AIRequestError
from backend_modules.ai_tool_protocol import NativeToolSession, test_tool_connection
from backend_modules.ai_diagnostics import request_diagnostics


def sse(events):
    return io.BytesIO((''.join('data: '+json.dumps(e)+'\n\n' for e in events)+'data: [DONE]\n\n').encode())


def chunk(delta, finish=None):
    return {'choices':[{'index':0,'delta':delta,'finish_reason':finish}]}


class AgentStreamingTests(unittest.TestCase):
    def config(self, **extra):
        return dict(default_ai_config(), enabled=True, apiKey='secret-key', **extra)

    def session(self):
        return NativeToolSession(self.config(), [{'role':'user','content':'hi'}], [])

    def test_fragmented_parallel_calls_and_reasoning_survive_next_turn(self):
        response=sse([
            chunk({'reasoning_content':'private', 'tool_calls':[
                {'index':0,'id':'a','function':{'name':'query','arguments':'{"question":'}},
                {'index':1,'id':'b','function':{'name':'query','arguments':'{"question":"B"}'}}]}),
            chunk({'tool_calls':[{'index':0,'function':{'arguments':'"A"}'}}]}, 'tool_calls'),
        ])
        sent=[]
        def request(req, timeout):
            sent.append(json.loads(req.data))
            return response if len(sent)==1 else sse([chunk({'content':'完成'},'stop')])
        with patch('urllib.request.urlopen', side_effect=request):
            session=self.session()
            _,calls=session.next()
            self.assertEqual([json.loads(c['arguments'])['question'] for c in calls],['A','B'])
            session.results([(c,'ok') for c in calls])
            self.assertEqual(session.next(),('完成',[]))
        self.assertTrue(sent[0]['stream'])
        self.assertEqual(sent[1]['messages'][1]['reasoning_content'],'private')
        self.assertEqual(sent[1]['messages'][-1]['tool_call_id'],'b')

    def test_truncated_stream_never_returns_partial_call(self):
        with patch('urllib.request.urlopen', return_value=sse([chunk({'tool_calls':[{'index':0,'id':'a','function':{'name':'query','arguments':'{}'}}]})])):
            with self.assertRaisesRegex(AIRequestError,'提前中断'):
                self.session().next()

    def test_filtered_and_length_responses_fail(self):
        for reason in ['length','content_filter']:
            with self.subTest(reason=reason), patch('urllib.request.urlopen', return_value=sse([chunk({'content':'partial'},reason)])):
                with self.assertRaisesRegex(AIRequestError,'截断或过滤'): self.session().next()

    def test_402_is_not_retried_and_preserves_status(self):
        error=urllib.error.HTTPError('https://example.test',402,'Payment Required',{},io.BytesIO(b'{"error":{"message":"Insufficient Balance"}}'))
        with patch('urllib.request.urlopen',side_effect=error) as request:
            with self.assertRaises(AIRequestError) as caught: self.session().next()
        self.assertEqual(caught.exception.status,402)
        self.assertIn('余额或额度不足',str(caught.exception))
        self.assertEqual(request.call_count,1)

    def test_stream_error_is_redacted(self):
        with patch('urllib.request.urlopen',return_value=sse([{'error':'secret-key'}])):
            with self.assertRaises(AIRequestError) as caught: self.session().next()
        self.assertNotIn('secret-key',str(caught.exception))

    def test_timeout_has_response_stage(self):
        with patch('urllib.request.urlopen',side_effect=TimeoutError('timed out')):
            with self.assertRaisesRegex(AIRequestError,'等待模型响应失败'): self.session().next()
        response=io.BytesIO()
        response.readline=lambda *args: (_ for _ in ()).throw(TimeoutError('timed out'))
        with patch('urllib.request.urlopen',return_value=response):
            with self.assertRaisesRegex(AIRequestError,'读取模型响应失败'): self.session().next()

    def test_tool_probe_checks_two_turns(self):
        replies=[sse([chunk({'tool_calls':[{'index':0,'id':'a','function':{'name':'connection_probe','arguments':'{}'}}]},'tool_calls')]),sse([chunk({'content':'成功'},'stop')])]
        with patch('urllib.request.urlopen',side_effect=replies) as request:
            self.assertIn('回传通过',test_tool_connection(self.config()))
        self.assertEqual(request.call_count,2)

    def test_text_only_does_not_pass_tool_probe(self):
        with patch('urllib.request.urlopen',return_value=sse([chunk({'content':'连接成功'},'stop')])):
            with self.assertRaisesRegex(AIRequestError,'未按要求'): test_tool_connection(self.config())

    def test_diagnostics_compare_keys_without_disclosure(self):
        first=request_diagnostics(self.config())
        self.assertEqual(first,request_diagnostics(self.config()))
        second=request_diagnostics(dict(self.config(),apiKey='different'))
        self.assertNotEqual(first['credentialFingerprint'],second['credentialFingerprint'])
        self.assertNotIn('secret-key',json.dumps(first))
        self.assertNotIn('apiKey',first)

if __name__=='__main__': unittest.main()
