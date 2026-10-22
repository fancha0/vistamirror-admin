import copy
import json
import pathlib
import tempfile
import threading
import unittest
from unittest.mock import patch

from backend_modules.telegram_docker import TelegramDocker
from backend_modules.telegram_commands import COMMAND_MENU, TelegramCommandService


class ImmediateThread:
    def __init__(self, target, args=(), **kwargs):
        self.target, self.args = target, args

    def start(self):
        self.target(*self.args)


class FakeSender:
    def __init__(self):
        self.sent, self.edited, self.answers = [], [], []

    def send_text(self, **kwargs):
        self.sent.append(kwargs)

    def edit_message_text(self, **kwargs):
        self.edited.append(kwargs)

    def answer_callback_query(self, **kwargs):
        self.answers.append(kwargs)


class FakeService:
    def __init__(self):
        self.sender = FakeSender()
        self._stop_event = threading.Event()

    def _send_command_reply(self, *, token, chat_id, reply):
        self.sender.send_text(token=token, chat_id=chat_id, **reply)

    def _log_project_event(self, **kwargs):
        pass


class FakeInfra:
    def __init__(self):
        self.rows = [{'ID': 'id-1', 'Names': 'test-container', 'Image': 'example:test', 'State': 'running'}]
        self.submitted, self.checks = [], []
        self.operation_rows = []
        self.operations = self

    def docker_inventory(self, host):
        return {'containers': copy.deepcopy(self.rows)}

    def submit_container_update(self, host, name, image, *, expected_container_id):
        assert expected_container_id == 'id-1'
        self.submitted.append((host, name, image))
        return {'id': 'operation-1'}

    def list(self, limit):
        return self.operation_rows[:limit]

    def check_image_updates(self, host, force):
        self.checks.append((host, force))
        return {'updates': {'test-container': {'status': 'update'}, 'unreachable': {'status': 'unknown'}}}


class TelegramDockerTests(unittest.TestCase):
    def test_docker_has_one_public_command_and_all_menu_actions(self):
        self.assertEqual(TelegramDocker.COMMANDS, {'docker'})
        commands = {row['command'] for row in COMMAND_MENU}
        self.assertIn('docker', commands)
        self.assertFalse(commands & {'containers', 'dockerupdates', 'dockerupdate', 'dockertasks'})
        labels = [b['text'] for row in self.docker.menu('100', '100')['reply_markup']['inline_keyboard'] for b in row]
        self.assertEqual(len(labels), 4)

    def setUp(self):
        self.service, self.infra = FakeService(), FakeInfra()
        self.config = {'botConfig': {'telegramChatId': '100', 'telegramToken': 'token', 'enableCommands': True}}
        self.docker = TelegramDocker(self.service, lambda: self.infra, lambda: self.config)

    def callback(self, button):
        payload = {'id': 'callback', 'from': {'id': 100}, 'message': {'chat': {'id': 100}, 'message_id': 20}, 'data': button['callback_data']}
        with patch('backend_modules.telegram_docker.threading.Thread', ImmediateThread), patch.object(self.docker, 'monitor'):
            self.docker.callback(payload, 'token')

    def confirmation_buttons(self):
        return self.docker.confirmation('100', '100', 'test-container')['reply_markup']['inline_keyboard'][0]

    def test_admin_private_and_current_token_required(self):
        for chat, user, token in [('100', '200', 'token'), ('200', '200', 'token'), ('-100', '100', 'token'), ('100', '100', 'old')]:
            self.assertFalse(self.docker.authorized(chat, user, token))
        self.assertTrue(self.docker.authorized('100', '100', 'token'))
        self.config['botConfig']['enableCommands'] = False
        self.assertFalse(self.docker.authorized('100', '100', 'token'))

    def test_list_paginates_and_does_not_submit(self):
        self.infra.rows *= 9
        reply = self.docker.containers('100', '100')
        self.assertIn('共 9 个', reply['text'])
        self.assertIn('运行中', reply['text'])
        self.assertEqual(reply['text'].count('test-container'), 8)
        self.assertEqual(reply['reply_markup']['inline_keyboard'][0][0]['text'], '下一页')
        self.assertEqual(self.infra.submitted, [])

    def test_update_requires_confirmation_and_is_consumed_once(self):
        confirm, cancel = self.confirmation_buttons()
        self.assertEqual(self.infra.submitted, [])
        self.callback(confirm)
        self.callback(confirm)
        self.assertEqual(self.infra.submitted, [('local-docker', 'test-container', 'example:test')])
        self.assertIn('过期', self.service.sender.answers[-1]['text'])

    def test_cancel_invalidates_confirm_button(self):
        confirm, cancel = self.confirmation_buttons()
        self.callback(cancel)
        self.callback(confirm)
        self.assertEqual(self.infra.submitted, [])

    def test_stale_id_and_image_do_not_update(self):
        for field in ['ID', 'Image']:
            with self.subTest(field=field):
                self.infra.rows[0] = {'ID': 'id-1', 'Names': 'test-container', 'Image': 'example:test', 'State': 'running'}
                confirm, _ = self.confirmation_buttons()
                self.infra.rows[0][field] = 'changed'
                self.callback(confirm)
                self.assertEqual(self.infra.submitted, [])
                self.assertIn('未提交更新', self.service.sender.edited[-1]['text'])

    def test_protected_container_cannot_get_update_confirmation(self):
        self.infra.rows[0]['UpdateBlockedReason'] = '不能更新当前 VistaMirror 容器'
        reply = self.docker.confirmation('100', '100', 'test-container')
        self.assertIn('暂不能更新', reply['text'])
        self.assertNotIn('reply_markup', reply)

    def test_expired_button_rejected(self):
        confirm, _ = self.confirmation_buttons()
        self.docker.actions[confirm['callback_data'].split(':')[1]]['at'] -= 601
        self.callback(confirm)
        self.assertEqual(self.infra.submitted, [])

    def test_update_check_preserves_unknown_and_never_updates(self):
        self.docker.check('100', '100', 'token')
        text = self.service.sender.sent[-1]['text']
        self.assertIn('1 个容器有更新', text)
        self.assertIn('1 个未确认', text)
        self.assertEqual(self.infra.submitted, [])

    def test_delivery_falls_back_if_original_message_is_unavailable(self):
        with patch.object(self.service.sender, 'edit_message_text', side_effect=RuntimeError('deleted')):
            self.docker.deliver({'text': '更新成功'}, '100', 'token', 20)
        self.assertEqual(self.service.sender.sent[-1]['text'], '更新成功')

    def test_number_selection_uses_displayed_snapshot(self):
        self.infra.rows.append({'ID': 'id-2', 'Names': 'alpha', 'Image': 'alpha:test', 'State': 'running'})
        reply = self.docker.containers('100', '100')
        self.assertIn('1. alpha', reply['text'])
        self.assertIn('2. test-container', reply['text'])
        self.infra.rows.reverse()
        result = self.docker.dispatch('docker', '2', '100', '100', 'token')
        self.assertIn('容器：test-container', result['text'])
        self.assertEqual(self.infra.submitted, [])

    def test_number_requires_valid_list_and_range(self):
        self.assertIn('过期', self.docker.select_number('1', '100', '100')['text'])
        self.docker.containers('100', '100')
        self.assertIn('超出范围', self.docker.select_number('0', '100', '100')['text'])
        self.assertIn('超出范围', self.docker.select_number('2', '100', '100')['text'])
        key = self.docker.selection[('100', '100')]
        self.docker.snapshots[key]['at'] -= 601
        self.assertIn('过期', self.docker.select_number('1', '100', '100')['text'])

    def test_number_rejects_replaced_container(self):
        self.docker.containers('100', '100')
        self.infra.rows[0]['ID'] = 'replacement'
        self.assertIn('已发生变化', self.docker.select_number('1', '100', '100')['text'])
        self.assertEqual(self.infra.submitted, [])

    def test_ack_failure_does_not_block_read_only_menu(self):
        button = self.docker.menu('100', '100')['reply_markup']['inline_keyboard'][0][0]
        with patch.object(self.service.sender, 'answer_callback_query', side_effect=RuntimeError('expired query')):
            self.callback(button)
        self.assertIn('1. test-container', self.service.sender.edited[-1]['text'])

    def test_static_menu_works_after_instance_restart(self):
        button = self.docker.menu('100', '100')['reply_markup']['inline_keyboard'][0][0]
        self.docker.actions.clear()
        self.callback(button)
        self.assertIn('test-container', self.service.sender.edited[-1]['text'])

    def test_update_results_number_only_available_containers(self):
        self.infra.rows.append({'ID': 'current', 'Names': 'aaa-current', 'Image': 'current:test', 'State': 'running'})
        self.docker.check('100', '100', 'token')
        self.assertIn('1. test-container', self.service.sender.sent[-1]['text'])
        self.assertIn('容器：test-container', self.docker.select_number('1', '100', '100')['text'])

    def test_completion_sends_new_notification(self):
        self.infra.operation_rows = [{'id': 'operation-1', 'target': 'test-container', 'status': 'success', 'progress': {'step': '完成'}}]
        with patch.object(self.service._stop_event, 'wait', return_value=False):
            self.docker.monitor('operation-1', '100', '100', 'token', 20)
        self.assertIn('更新成功', self.service.sender.sent[-1]['text'])
        self.assertIn('更新成功', self.service.sender.edited[-1]['text'])

    def test_revoked_token_cannot_deliver(self):
        self.config['botConfig']['telegramToken'] = 'new'
        self.docker.deliver({'text': 'private inventory'}, '100', 'token', 20)
        self.assertEqual(self.service.sender.sent, [])
        self.assertEqual(self.service.sender.edited, [])

    def test_real_command_entry_and_start_menu(self):
        with tempfile.TemporaryDirectory() as temp:
            root = pathlib.Path(temp)
            store = root / 'invites.json'
            store.write_text(json.dumps(self.config), encoding='utf-8')
            service = TelegramCommandService(store_path=store, event_log_path=root / 'events.jsonl', infra_factory=lambda: self.infra)
            service.sender = FakeSender()
            service.docker_commands.containers('100', '100')
            with patch.object(service, '_start_typing_indicator', return_value=lambda: None):
                for i, cmd in enumerate(['/docker', '/start', '1']):
                    service._handle_update({'update_id': i+1, 'message': {'message_id': i+1, 'chat': {'id': 100, 'type': 'private'}, 'from': {'id': 100}, 'text': cmd}}, 'token')
            self.assertIn('Docker 管理', service.sender.sent[0]['text'])
            self.assertIn('Docker 管理', service.sender.sent[1]['text'])
            self.assertIn('reply_markup', service.sender.sent[1])
            self.assertIn('确认更新容器', service.sender.sent[2]['text'])
            self.assertEqual(self.infra.submitted, [])


if __name__ == '__main__':
    unittest.main()
