import ast
import copy
import os
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from backend_modules.ai_assistant import (default_ai_config, normalize_ai_config, validate_ai_config,
    public_ai_config, merge_ai_draft, apply_ai_env_overrides)
from backend_modules.api_handlers.config_handlers import handle_ai_config_save, handle_ai_config_get
from backend_modules.api_handlers.ai_directory_handlers import handle_directory_config, validate_directory_config


class Handler:
    def __init__(self, payload):
        self.payload = payload
        self.responses = []
    def _read_json_body(self): return self.payload
    def _send_json(self, status, payload): self.responses.append((status, payload))
    def _log_event(self, **kwargs): pass
    def _shorten(self, text, limit): return text[:limit]


class AISettingsTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, {}, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.store = {'aiConfig': {**default_ai_config(), 'enabled': True, 'apiKey': 'server-secret'},
                      'moviePilotConfig': {'baseUrl': 'keep-me'}, 'libraryDirectoryConfig': {'roots': []}}
        self.lock = threading.Lock()
        self.writes = []
    def write(self, store):
        self.writes.append(copy.deepcopy(store))
        self.store = copy.deepcopy(store)
    def save(self, draft):
        handler = Handler({'aiConfig': draft})
        handle_ai_config_save(handler, store_lock=self.lock, read_store=lambda:copy.deepcopy(self.store),
            write_store=self.write, apply_ai_env_overrides=apply_ai_env_overrides,
            env_managed_ai_fields=lambda: ['apiKey'] if os.getenv('APP_AI_API_KEY') else [],
            validate_ai_config=validate_ai_config, normalize_ai_config=normalize_ai_config,
            env_controlled_fields_payload=lambda:{}, redact_sensitive=lambda x:x, telegram_wakeup=None)
        return handler.responses[0]
    def test_agent_settings_roundtrip(self):
        status, body = self.save({'agentEnabled': True, 'agentMaxSteps': 8})
        self.assertEqual(status, 200)
        self.assertTrue(body['aiConfig']['agentEnabled'])
        self.assertEqual(self.store['aiConfig']['agentMaxSteps'], 8)
        self.assertEqual(self.save({'agentMaxSteps': 11})[0], 400)
        self.assertEqual(self.store['aiConfig']['agentMaxSteps'], 8)

    def test_partial_save_preserves_secret_and_other_sections(self):
        status, body = self.save({'model': 'new-model'})
        self.assertEqual(status, 200)
        self.assertEqual(self.store['aiConfig']['apiKey'], 'server-secret')
        self.assertEqual(self.store['moviePilotConfig'], {'baseUrl':'keep-me'})
        self.assertNotIn('apiKey', body['aiConfig'])
        self.assertTrue(body['aiConfig']['hasApiKey'])
    def test_blank_secret_preserved_new_secret_replaces(self):
        self.save({'apiKey': ''})
        self.assertEqual(self.store['aiConfig']['apiKey'], 'server-secret')
        self.save({'apiKey': 'new-secret'})
        self.assertEqual(self.store['aiConfig']['apiKey'], 'new-secret')
    def test_env_secret_not_written_or_returned(self):
        with patch.dict(os.environ, {'APP_AI_API_KEY':'env-secret'}):
            status, body = self.save({'apiKey':'attempted-change'})
        self.assertEqual(status, 200)
        self.assertEqual(self.store['aiConfig']['apiKey'], 'server-secret')
        self.assertNotIn('env-secret', str(body))
    def test_get_never_returns_secret(self):
        handler=Handler(None)
        handle_ai_config_get(handler,store_lock=self.lock,read_store=lambda:self.store,write_store=self.write,
            store_path=lambda:Path('/tmp/nonexistent-vistamirror-ai-test'),apply_ai_env_overrides=apply_ai_env_overrides,env_controlled_fields_payload=lambda:{})
        self.assertNotIn('server-secret', str(handler.responses))
    def test_invalid_config_does_not_write(self):
        for draft in ({'model':''},{'baseUrl':''},{'temperature':3},{'temperature':float('nan')},
                      {'maxTokens':127},{'contextTokensK':4.5},{'baseUrl':'https://api.test/v1/chat/completions'}):
            with self.subTest(draft=draft): self.assertEqual(self.save(draft)[0],400)
        self.assertEqual(self.writes,[])
    def test_test_request_uses_saved_secret_without_enabling_persisted_config(self):
        method=next(n for n in ast.walk(ast.parse(Path('dev_server.py').read_text())) if isinstance(n,ast.FunctionDef) and n.name=='_handle_ai_config_test')
        seen=[]
        self.store['aiConfig']['enabled']=False
        scope={'STORE_LOCK':self.lock,'_read_store_unlocked':lambda:self.store,
               '_apply_ai_env_overrides':apply_ai_env_overrides,'merge_ai_draft':merge_ai_draft,
               '_validate_ai_config':validate_ai_config,'time':time,
               'chat_completion':lambda **kw:seen.append(kw) or '连接成功'}
        exec(compile(ast.Module(body=[method],type_ignores=[]),'ai_endpoint','exec'),scope)
        handler=Handler({'aiConfig':{'apiKey':'','enabled':False}})
        scope['_handle_ai_config_test'](handler)
        self.assertEqual(handler.responses[0][0],200)
        self.assertEqual(seen[0]['config']['apiKey'],'server-secret')
        self.assertTrue(seen[0]['config']['enabled'])
        self.assertFalse(self.store['aiConfig']['enabled'])
        self.assertEqual(self.writes,[])
    def test_directory_roundtrip_and_isolation(self):
        config={'roots':[{'path':'/media','maxDepth':4,'categories':[{'label':'亚洲电影','path':'电影/亚洲','aliases':['韩影']}]}]}
        save=Handler({'config':config})
        args=dict(lock=self.lock,read_store=lambda:copy.deepcopy(self.store),write_store=self.write,normalize=lambda x:x or {'roots':[]})
        handle_directory_config(save,save=True,**args)
        read=Handler(None); handle_directory_config(read,save=False,**args)
        self.assertEqual(read.responses[0][1]['config'],config)
        self.assertEqual(self.store['aiConfig']['apiKey'],'server-secret')
        self.assertEqual(self.store['moviePilotConfig']['baseUrl'],'keep-me')
    def test_directory_rejects_invalid_and_traversal(self):
        for config in ({}, {'roots':[{'path':'relative'}]}, {'roots':[{'path':'/media','maxDepth':10}]},
            {'roots':[{'path':'/media','categories':[{'label':'bad','path':'../secret'}]}]}):
            with self.subTest(config=config):
                with self.assertRaises(ValueError):validate_directory_config(config)
    def test_directory_write_failure_is_not_success(self):
        handler=Handler({'config':{'roots':[]}})
        with self.assertRaises(OSError):
            handle_directory_config(handler,save=True,lock=self.lock,read_store=lambda:self.store,
                write_store=lambda s:(_ for _ in ()).throw(OSError('disk full')),normalize=lambda x:x)
        self.assertEqual(handler.responses,[])

if __name__=='__main__':unittest.main()
