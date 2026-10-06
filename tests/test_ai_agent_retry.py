import io
import json
import unittest
from unittest.mock import Mock, patch
from backend_modules.ai_assistant import AIRequestError, default_ai_config
from backend_modules.ai_tool_protocol import NativeToolSession, TransientModelError
from backend_modules.ai_task_agent import AITaskAgent
from backend_modules.ai_tool_registry import AIToolRegistry


def stream(data):
    return io.BytesIO(('data: '+json.dumps(data)+'\n\n').encode())

class AgentRetryTests(unittest.TestCase):
    def agent(self, responses, *, cancel=lambda:False):
        session=Mock();session.next.side_effect=responses;session.last_metrics={}
        registry=AIToolRegistry();handler=Mock(return_value='ok')
        registry.register(name='query',kind='read',description='query',handler=handler)
        sleep=Mock()
        agent=AITaskAgent(registry=registry,config={},session_factory=lambda *args:session,sleeper=sleep)
        return agent,session,handler,sleep

    def test_stream_overload_is_typed_and_does_not_change_history(self):
        cfg=dict(default_ai_config(),enabled=True,apiKey='test-secret')
        session=NativeToolSession(cfg,[{'role':'user','content':'test'}],[])
        before=json.dumps(session.payload)
        with patch('backend_modules.ai_tool_protocol._open_completion',return_value=stream({'error':{'message':'Our servers are currently overloaded. Please try again later.','type':'upstream_error'}})):
            with self.assertRaises(TransientModelError) as caught:session.next()
        self.assertIn('过载',str(caught.exception))
        self.assertEqual(before,json.dumps(session.payload))

    def test_retry_does_not_replay_preceding_tool(self):
        call={'id':'x','name':'query','arguments':{'question':'read'}}
        agent,session,handler,sleep=self.agent([('',[call]),TransientModelError('busy'),('done',[])])
        self.assertEqual(agent.run('read').status,'completed')
        handler.assert_called_once();session.results.assert_called_once()
        self.assertEqual(session.next.call_count,3);self.assertEqual(sleep.call_count,4)

    def test_http_unavailable_is_retryable_but_quota_is_not(self):
        cfg=dict(default_ai_config(),enabled=True,apiKey='test-secret')
        for original,expected in [(AIRequestError('unavailable',status=503),TransientModelError),
                                  (AIRequestError('insufficient_quota',status=429),AIRequestError)]:
            session=NativeToolSession(cfg,[{'role':'user','content':'test'}],[])
            with patch('backend_modules.ai_tool_protocol._open_completion',side_effect=original):
                with self.assertRaises(AIRequestError) as caught:session.next()
            self.assertEqual(type(caught.exception),expected)
            self.assertEqual(caught.exception.status,original.status)

    def test_budget_stops_after_two_retries(self):
        agent,session,handler,sleep=self.agent([TransientModelError('busy')]*4)
        result=agent.run('read')
        self.assertEqual(result.status,'failed');self.assertIn('持续过载',result.text)
        self.assertEqual(session.next.call_count,3);handler.assert_not_called()

    def test_balance_auth_and_read_timeout_are_not_retried(self):
        for error in [AIRequestError('余额不足',status=402),AIRequestError('auth',status=401),AIRequestError('read timed out')]:
            agent,session,handler,sleep=self.agent([error])
            self.assertEqual(agent.run('read').status,'failed')
            self.assertEqual(session.next.call_count,1);sleep.assert_not_called()

    def test_cancellation_during_backoff_stops_next_request(self):
        cancelled=[False]
        agent,session,handler,sleep=self.agent([TransientModelError('busy'),('done',[])])
        sleep.side_effect=lambda _:cancelled.__setitem__(0,True)
        self.assertEqual(agent.run('read',cancelled=lambda:cancelled[0]).status,'cancelled')
        self.assertEqual(session.next.call_count,1)

if __name__=='__main__':unittest.main()
