import json
import unittest
from unittest.mock import Mock
from backend_modules.ai_task_agent import AITaskAgent
from backend_modules.ai_tool_registry import AIToolRegistry
from backend_modules.ai_assistant import default_ai_config, validate_ai_config


def call(name, question='查看《仙逆》', id='1'):
    return {'id':id,'name':name,'arguments':{'question':question}}


class ScriptedSession:
    def __init__(self, turns): self.turns=iter(turns); self.observations=[]; self.requests=0
    def next(self, timeout=30): self.requests+=1; return next(self.turns)
    def results(self, rows): self.observations.append(rows)


class TaskAgentTests(unittest.TestCase):
    def setup_agent(self, turns, *, handler=None, proposal=None, config=None):
        registry=AIToolRegistry()
        registry.register(name='query',kind='read',description='查询',handler=handler or (lambda q:{'ok':True,'count':2}))
        registry.register(name='delete',kind='confirm',description='删除',handler=Mock(side_effect=AssertionError('write executed')))
        session=ScriptedSession(turns)
        factory=Mock(return_value=session)
        agent=AITaskAgent(registry=registry,config=dict(default_ai_config(),**(config or {})),session_factory=factory,proposal=proposal)
        return agent,session,factory

    def test_model_receives_observation_then_selects_next_tool(self):
        agent,session,factory=self.setup_agent([('',[call('query','是否入库')]),('',[call('query','缺哪些集','2')]),('已经入库，缺 2 集。',[])])
        result=agent.run('查库和缺集')
        self.assertEqual(result.status,'completed')
        self.assertEqual(len(result.steps),2)
        self.assertEqual(json.loads(session.observations[0][0][1])['data']['count'],'2')
        self.assertEqual(session.requests,3)
        self.assertEqual([t['name'] for t in factory.call_args.args[2]],['query'])

    def test_unregistered_and_write_tools_are_rejected(self):
        agent,session,_=self.setup_agent([('',[call('delete'),call('shell',id='2')]),('无法执行',[])])
        result=agent.run('查询')
        self.assertEqual([s['status'] for s in result.steps],['error','error'])
        self.assertTrue(all(not json.loads(r[1])['ok'] for r in session.observations[0]))

    def test_bad_arguments_can_be_corrected(self):
        invalid=call('query'); invalid['arguments']='{"question": "x", "extra": 1}'
        agent,session,_=self.setup_agent([('',[invalid]),('',[call('query')]),('完成',[])])
        result=agent.run('查询')
        self.assertEqual([s['status'] for s in result.steps],['error','returned'])

    def test_duplicate_call_stops(self):
        agent,session,_=self.setup_agent([('',[call('query')]),('',[call('query')])])
        self.assertEqual(agent.run('查询').status,'limited')
        self.assertEqual(len(session.observations),1)

    def test_round_and_tool_budget(self):
        agent,session,_=self.setup_agent([('',[call('query','a')]),('',[call('query','b')])],config={'agentMaxSteps':2})
        self.assertEqual(agent.run('查询').status,'limited')
        agent,session,_=self.setup_agent([('',[call('query',str(n),str(n)) for n in range(20)])])
        result=agent.run('查询')
        self.assertEqual(len(result.steps),10)
        self.assertEqual(result.status,'limited')

    def test_cancel_before_and_between_tools(self):
        agent,session,_=self.setup_agent([])
        self.assertEqual(agent.run('查询',cancelled=lambda:True).status,'cancelled')
        self.assertEqual(session.requests,0)
        cancelled=[False]
        def handler(q): cancelled[0]=True; return 'ok'
        agent,session,_=self.setup_agent([('',[call('query','a'),call('query','b')])],handler=handler)
        result=agent.run('查询',cancelled=lambda:cancelled[0])
        self.assertEqual(result.status,'cancelled')
        self.assertEqual(len(result.steps),1)

    def test_errors_return_to_model_without_claiming_zero(self):
        def fail(q): raise RuntimeError('service offline')
        agent,session,_=self.setup_agent([('',[call('query')]),('服务暂不可用',[])],handler=fail)
        result=agent.run('查询')
        self.assertEqual(result.steps[0]['status'],'error')
        self.assertFalse(json.loads(session.observations[0][0][1])['ok'])

    def test_confirmation_halts_with_original_button_payload(self):
        reply={'text':'待确认','reply_markup':{'inline_keyboard':[[{'text':'确认','callback_data':'test'}]]}}
        proposal=Mock(return_value=reply)
        agent,session,_=self.setup_agent([('',[call('request_execution_confirmation','执行缺集巡检')])],proposal=proposal)
        result=agent.run('请巡检')
        self.assertEqual(result.status,'waiting_confirmation')
        self.assertIs(result.reply,reply)
        self.assertEqual(session.requests,1)
        proposal.assert_called_once_with('执行缺集巡检')

    def test_failed_read_can_retry_once_but_not_loop_forever(self):
        handler=Mock(side_effect=[RuntimeError('offline'), {'ok':True}])
        agent,session,_=self.setup_agent([('',[call('query')]),('',[call('query')]),('完成',[])],handler=handler)
        result=agent.run('查询')
        self.assertEqual(result.status,'completed')
        self.assertEqual(handler.call_count,2)
        handler=Mock(side_effect=RuntimeError('offline'))
        agent,session,_=self.setup_agent([('',[call('query')])]*3,handler=handler)
        self.assertEqual(agent.run('查询').status,'limited')
        self.assertEqual(handler.call_count,2)

    def test_secrets_are_removed_from_results_and_final_errors(self):
        agent,session,_=self.setup_agent([('',[call('query')]),('secret-value',[])],handler=lambda q:{'apiKey':'hidden','value':'secret-value','link':'https://a.test/x?sig=private'},config={'apiKey':'secret-value'})
        result=agent.run('查询')
        self.assertNotIn('secret-value',str(session.observations))
        self.assertNotIn('hidden',str(session.observations))
        self.assertNotIn('private',str(session.observations))
        self.assertNotIn('secret-value',result.text)

    def test_settings_bounds_and_legacy_default(self):
        self.assertFalse(default_ai_config()['agentEnabled'])
        for value in (0,11,2.5,'nan'):
            self.assertIsNotNone(validate_ai_config({'agentMaxSteps':value})[1])
        self.assertIsNone(validate_ai_config({'agentEnabled':True,'agentMaxSteps':6})[1])

if __name__=='__main__': unittest.main()
