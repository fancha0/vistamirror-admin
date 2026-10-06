import ast
import threading
import unittest
import urllib.parse
from pathlib import Path
from unittest.mock import Mock
from backend_modules.ai_assistant import apply_ai_env_overrides, validate_ai_config
from backend_modules.ai_task_agent import TaskOutcome


class AgentEndpointTests(unittest.TestCase):
    def test_start_uses_saved_config_and_confirmation_agent_and_retains_context(self):
        method=next(n for n in ast.walk(ast.parse(Path('dev_server.py').read_text())) if isinstance(n,ast.FunctionDef) and n.name=='_handle_ai_agent_task')
        jobs=Mock();service=Mock();factory=Mock()
        factory.return_value.run.return_value=TaskOutcome('done','completed')
        jobs.start.side_effect=lambda owner,runner,**kwargs: (runner(lambda:False,lambda x:None,'id1'), 'id1')[1]
        scope={'AGENT_JOBS':jobs,'STORE_LOCK':threading.Lock(),'_read_store_unlocked':lambda:{'aiConfig':{'apiKey':'saved-secret','baseUrl':'https://saved.test/v1','enabled':False}},'_apply_ai_env_overrides':apply_ai_env_overrides,'_validate_ai_config':validate_ai_config,'TELEGRAM_COMMAND_SERVICE':service,'AIToolProvider':Mock(),'AITaskAgent':factory,'urllib':urllib}
        exec(compile(ast.Module(body=[method],type_ignores=[]),'agent_endpoint','exec'),scope)
        handler=Mock();handler.headers={'Cookie':'session=a'};handler._client_ip.return_value='127.0.0.1'
        handler._read_json_body.return_value={'question':'查库再查缺集','aiConfig':{'apiKey':'injected'}}
        scope['_handle_ai_agent_task'](handler,'start')
        self.assertEqual(handler._send_json.call_args.args[0],202)
        self.assertEqual(factory.call_args.kwargs['config']['apiKey'],'saved-secret')
        self.assertTrue(callable(factory.call_args.kwargs['proposal']))
        service._ai_conversations.clear.assert_not_called()
        self.assertEqual(jobs.start.call_args.kwargs['question'], '查库再查缺集')
        self.assertNotIn('saved-secret',str(handler._send_json.call_args))

if __name__=='__main__':unittest.main()
