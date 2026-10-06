import io
import json
import unittest
from unittest.mock import patch
from backend_modules.ai_assistant import default_ai_config
from backend_modules.ai_tool_protocol import NativeToolSession
from backend_modules.ai_task_agent import QUESTION_SCHEMA


class NativeToolProtocolTests(unittest.TestCase):
    def test_four_protocols_preserve_tool_results_and_provider_signatures(self):
        fixtures={
            'chat': ({'choices':[{'message':{'role':'assistant','content':None,'reasoning_content':'private','tool_calls':[{'id':'call1','type':'function','function':{'name':'query','arguments':'{"question":"hello"}'}}]}}]}, {'choices':[{'message':{'content':'完成'}}]}),
            'responses': ({'output':[{'type':'reasoning','id':'r1','encrypted_content':'opaque','summary':[]},{'type':'function_call','call_id':'call1','name':'query','arguments':'{"question":"hello"}'}]}, {'output':[{'type':'message','content':[{'type':'output_text','text':'完成'}]}]}),
            'anthropic': ({'content':[{'type':'thinking','thinking':'private','signature':'opaque'},{'type':'tool_use','id':'call1','name':'query','input':{'question':'hello'}}]}, {'content':[{'type':'text','text':'完成'}]}),
            'gemini': ({'candidates':[{'content':{'role':'model','parts':[{'thoughtSignature':'opaque','functionCall':{'id':'call1','name':'query','args':{'question':'hello'}}}]}}]}, {'candidates':[{'content':{'role':'model','parts':[{'text':'完成'}]}}]}),
        }
        for protocol,(first,last) in fixtures.items():
            with self.subTest(protocol=protocol),patch.dict('os.environ',{},clear=True):
                cfg=dict(default_ai_config(),enabled=True,streamEnabled=False,protocol=protocol,apiKey='test',baseUrl='https://example.test/v1')
                sent=[]
                replies=iter([first,last])
                def request(req,timeout):
                    sent.append(json.loads(req.data));return io.BytesIO(json.dumps(next(replies)).encode())
                with patch('urllib.request.urlopen',side_effect=request):
                    session=NativeToolSession(cfg,[{'role':'system','content':'system'},{'role':'user','content':'task'}],[{'name':'query','description':'查询','parameters':QUESTION_SCHEMA}])
                    text,calls=session.next()
                    self.assertEqual(text,'')
                    self.assertEqual(calls[0]['name'],'query')
                    session.results([(calls[0],'{"ok": true, "count": 3}')])
                    final,more=session.next()
                    self.assertEqual(final,'完成');self.assertFalse(more)
                second=json.dumps(sent[1])
                self.assertIn('call1',second)
                self.assertIn('count',second)
                self.assertIn('private' if protocol=='chat' else 'opaque',second)
                self.assertIn('tools',sent[0])

if __name__=='__main__': unittest.main()
