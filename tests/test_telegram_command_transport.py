import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, MagicMock, patch
from backend_modules.telegram_commands import TelegramCommandService
from backend_modules.telegram_sender import TelegramSender


class TelegramTransportTests(unittest.TestCase):
    def test_poll_explicitly_subscribes_to_button_callbacks(self):
        sender = TelegramSender()
        with patch.object(sender, 'api_request', return_value={'result': []}) as request:
            sender.get_updates(token='test', offset=42, timeout_seconds=20)
        self.assertEqual(request.call_args.kwargs['payload']['allowed_updates'], ['message', 'callback_query'])
        self.assertEqual(request.call_args.kwargs['payload']['offset'], 42)

    def service(self, root):
        path=Path(root)/'store.json'
        path.write_text(json.dumps({'botConfig':{'telegramToken':'test-token','enableCommands':True},'notificationConfig':{'channels':{'telegram':{'proxyUrl':'http://proxy.test:7890'}}}}))
        return TelegramCommandService(store_path=path,event_log_path=Path(root)/'events.jsonl',event_logger=Mock())

    def test_every_request_type_uses_live_channel_proxy(self):
        with tempfile.TemporaryDirectory() as root:
            service=self.service(root)
            handler=MagicMock()
            handler.open.return_value.__enter__.side_effect=lambda:io.BytesIO(b'{"ok":true,"result":[]}')
            with patch('urllib.request.build_opener',return_value=handler),patch('urllib.request.ProxyHandler') as proxy:
                service.sender.set_my_commands(token='t',commands=[])
                service.sender.get_updates(token='t',offset=1,timeout_seconds=20)
                self.assertEqual(handler.open.call_args.kwargs['timeout'],30)
                service.sender.send_text(token='t',chat_id='1',text='reply')
                service.sender.answer_callback_query(token='t',callback_query_id='1')
                service.sender.send_photo_file(token='t',chat_id='1',photo_bytes=b'x',caption='photo')
                self.assertEqual(proxy.call_count,5)
                self.assertTrue(all(c.args[0]['https']=='http://proxy.test:7890' for c in proxy.call_args_list))
                data=json.loads(service.store_path.read_text())
                data['notificationConfig']['channels']['telegram']['proxyUrl']='http://new.test:7890'
                service.store_path.write_text(json.dumps(data))
                service.sender.send_text(token='t',chat_id='1',text='reply')
                self.assertEqual(proxy.call_args.args[0]['https'],'http://new.test:7890')

    def test_menu_failure_does_not_block_poll_and_bad_update_does_not_kill_loop(self):
        with tempfile.TemporaryDirectory() as root:
            service=self.service(root)
            service.sender=Mock()
            service.sender.set_my_commands.side_effect=RuntimeError('menu offline')
            def poll(**kw):
                service._stop_event.set()
                return [{'update_id':1},{'update_id':2}]
            service.sender.get_updates.side_effect=poll
            service._handle_update=Mock(side_effect=[RuntimeError('bad reply'),None])
            service._run_loop()
            self.assertEqual(service._handle_update.call_count,2)
            actions=[c.kwargs['action'] for c in service.event_logger.call_args_list]
            self.assertIn('telegram_menu_registration_failed',actions)
            self.assertIn('telegram_update_handler_failed',actions)

    def test_poll_error_logged_throttled_redacted_then_recovery(self):
        with tempfile.TemporaryDirectory() as root:
            service=self.service(root)
            service.sender=Mock()
            service.sender.get_updates.side_effect=[RuntimeError('HTTP 409 conflict test-token https://user:pass@proxy.test'),[]]
            service._wait_tick=lambda seconds:None
            calls=0
            def poll(**kw):
                nonlocal calls
                calls+=1
                if calls==1: raise RuntimeError('HTTP 409 conflict test-token https://user:pass@proxy.test')
                service._stop_event.set()
                return []
            service.sender.get_updates.side_effect=poll
            service._run_loop()
            logs=str(service.event_logger.call_args_list)
            self.assertIn('telegram_poll_failed',logs)
            self.assertIn('telegram_poll_recovered',logs)
            self.assertNotIn('test-token',logs)
            self.assertNotIn('user:pass',logs)
            service.event_logger.reset_mock()
            for _ in range(3):service._log_receiver_failure('poll',RuntimeError('same'), 'test-token')
            self.assertEqual(service.event_logger.call_count,1)

    def test_explicit_proxy_wins_and_environment_fallback(self):
        sender=TelegramSender(proxy_resolver=lambda:'')
        with patch.dict('os.environ',{'TG_PROXY_URL':'http://env.test'}),patch('urllib.request.build_opener'),patch('urllib.request.ProxyHandler') as proxy:
            sender._build_opener()
            self.assertEqual(proxy.call_args.args[0]['https'],'http://env.test')
            sender._build_opener(proxy_url='http://explicit.test')
            self.assertEqual(proxy.call_args.args[0]['https'],'http://explicit.test')

if __name__=='__main__': unittest.main()
