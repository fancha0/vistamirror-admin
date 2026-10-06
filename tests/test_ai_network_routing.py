import io
import json
import os
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, Mock

from backend_modules import outbound_network as network
from backend_modules.ai_assistant import default_ai_config, _open_completion, AIRequestError
from backend_modules.ai_media_service_adapter import AIMediaServiceAdapter
from backend_modules.ai_network_diagnostics import diagnose_network
from backend_modules.ai_tool_protocol import NativeToolSession
from backend_modules.ai_task_agent import AITaskAgent
from backend_modules.ai_tool_registry import AIToolRegistry
from backend_modules.ai_tool_provider import AIToolProvider
from backend_modules.telegram_commands import TelegramCommandService


class NetworkRoutingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Path(self.temp.name) / 'store.json'
        self.save_proxy('http://user:private-pass@proxy.test:7890')
        self.env = patch.dict(os.environ, {}, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.previous = network._proxy_resolver
        self.addCleanup(network.set_proxy_resolver, self.previous)
        network.set_proxy_resolver(lambda: network.resolve_proxy(self.store))

    def save_proxy(self, value):
        self.store.write_text(json.dumps({'networkConfig': {'proxyUrl': value}}))

    def test_ai_and_tmdb_use_same_live_proxy(self):
        captured = []
        def build(*handlers):
            captured.append(next(h.proxies for h in handlers if isinstance(h, urllib.request.ProxyHandler)))
            return SimpleNamespace(open=lambda request, timeout: io.BytesIO(b'{}'))
        adapter = AIMediaServiceAdapter.__new__(AIMediaServiceAdapter)
        adapter._runtime = SimpleNamespace(store_path=self.store)
        cfg = dict(default_ai_config(), enabled=True, apiKey='private-api-key')
        with patch('urllib.request.build_opener', side_effect=build):
            with _open_completion(cfg, [], True, 60): pass
            self.save_proxy('http://new-proxy.test:8080')
            adapter._tmdb_get_json('/configuration', token='private-tmdb')
            with _open_completion(cfg, [], True, 60): pass
        self.assertEqual(captured[0]['https'], 'http://user:private-pass@proxy.test:7890')
        self.assertEqual(captured[1], captured[2])
        self.assertEqual(captured[1]['https'], 'http://new-proxy.test:8080')

    def test_environment_override_and_no_proxy_route(self):
        with patch.dict(os.environ, {'APP_NETWORK_PROXY_URL': 'http://env.test:8080', 'NO_PROXY': 'localhost'}):
            self.assertEqual(network.resolve_proxy(self.store), 'http://env.test:8080')
            self.assertEqual(network.route_info('http://localhost:8091', self.store)['route'], 'direct')
            self.assertEqual(network.route_info('https://api.themoviedb.org', self.store)['proxyHost'], 'env.test')
        self.save_proxy('')
        with patch('urllib.request.urlopen', return_value=io.BytesIO(b'')) as request:
            network.open_request(urllib.request.Request('https://example.test'), timeout=5).close()
        request.assert_called_once()

    def test_unreadable_proxy_config_is_not_silent_direct_fallback(self):
        self.store.write_text('broken')
        with patch('urllib.request.urlopen') as request:
            with self.assertRaises(ValueError): network.open_request('https://example.test', timeout=5, store_path=self.store)
        request.assert_not_called()

    def test_diagnostic_is_credential_free_fixed_targets_and_http_errors_are_reachable(self):
        sent = []
        def probe(request, **kwargs):
            sent.append((request, kwargs))
            if 'themoviedb' in request.full_url:
                raise urllib.error.HTTPError(request.full_url, 401, 'Unauthorized', {}, io.BytesIO(b'private-body'))
            if 'telegram' in request.full_url:
                raise urllib.error.URLError(OSError(101, 'Network is unreachable'))
            return SimpleNamespace()  # replaced below with a context-managing response
        class Response(io.BytesIO):
            status = 200
        def open_probe(request, **kwargs):
            result = probe(request, **kwargs)
            return Response(b'')
        with patch('backend_modules.ai_network_diagnostics.open_request', side_effect=open_probe):
            result = diagnose_network({'aiConfig': {'baseUrl': 'https://user:password@model.test/v1?secret=yes', 'apiKey': 'private-api-key'}}, store_path=self.store)
        self.assertEqual(len(sent), 3)
        self.assertTrue(result['checks'][0]['reachable'])
        self.assertEqual(result['checks'][0]['httpStatus'], 401)
        self.assertEqual(result['checks'][1]['failureKind'], 'unreachable')
        self.assertEqual(sent[2][0].full_url, 'https://model.test/')
        for request, kwargs in sent:
            self.assertEqual(request.method, 'HEAD')
            self.assertIsNone(request.data)
            self.assertNotIn('Authorization', request.headers)
            self.assertFalse(kwargs['follow_redirects'])
        for secret in ['private-pass', 'private-api-key', 'password', 'private-body']:
            self.assertNotIn(secret, json.dumps(result))

    def test_diagnostic_redirects_are_not_followed(self):
        handler = network._NoRedirect()
        self.assertIsNone(handler.redirect_request(None, None, 302, '', {}, 'http://untrusted.test'))

    def test_agent_registry_exposes_read_only_diagnostic_and_ignores_supplied_urls(self):
        service = TelegramCommandService(store_path=self.store, event_log_path=self.store.parent / 'events.jsonl')
        with patch('backend_modules.ai_network_diagnostics.diagnose_network', return_value={'ok': True}) as probe:
            registry = AIToolProvider(service).build_registry()
            self.assertEqual(registry.get('diagnose_network').kind, 'read')
            registry.invoke_read('diagnose_network', '检查 http://untrusted.test/?secret=123')
        self.assertEqual(probe.call_args.kwargs, {'store_path': self.store})
        self.assertNotIn('untrusted.test', str(probe.call_args))


class ModelReadDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        self.proxy = patch('backend_modules.ai_tool_protocol.route_info', return_value={'route': 'direct'})
        self.proxy.start()
        self.addCleanup(self.proxy.stop)
        self.cfg = dict(default_ai_config(), enabled=True, apiKey='private-key')

    def test_first_response_timeout_and_midstream_timeout_are_distinct(self):
        for partial in [False, True]:
            response = Mock()
            response.__enter__ = Mock(return_value=response)
            response.__exit__ = Mock(return_value=False)
            lines = [b'data: {"choices":[{"index":0,"delta":{"content":"private reply"}}]}\n', b'\n'] if partial else []
            response.readline.side_effect = lines + [TimeoutError('timed out')]
            session = NativeToolSession(self.cfg, [], [])
            with patch('backend_modules.ai_tool_protocol._open_completion', return_value=response):
                with self.assertRaises(AIRequestError) as caught: session.next()
            metrics = session.last_metrics
            self.assertIn('headersMs', metrics)
            self.assertEqual(metrics['eventsRead'], 1 if partial else 0)
            self.assertIn('中途停顿' if partial else '尚未收到完整流数据行', str(caught.exception))
            self.assertNotIn('private reply', json.dumps(metrics))
            self.assertNotIn('private-key', json.dumps(metrics))

    def test_complete_stream_does_not_wait_for_gateway_to_close(self):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.readline.side_effect = [b'data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}\n', b'\n', TimeoutError('gateway kept open')]
        session = NativeToolSession(self.cfg, [], [])
        with patch('backend_modules.ai_tool_protocol._open_completion', return_value=response):
            self.assertEqual(session.next(), ('ok', []))
        self.assertEqual(response.readline.call_count, 2)
        self.assertEqual(session.last_metrics['stage'], '完成')

    def test_agent_retains_failed_round_metrics_without_running_tools(self):
        class Session:
            def __init__(self, *args): self.last_metrics = {'eventsRead': 0, 'headersMs': 10}
            def next(self, **kwargs): raise TimeoutError('timed out')
        outcome = AITaskAgent(registry=AIToolRegistry(), config=self.cfg, session_factory=Session).run('测试网络')
        self.assertEqual(outcome.status, 'failed')
        self.assertEqual(outcome.steps, [])
        self.assertEqual(outcome.model_requests, [{'round': 1, 'retryCount': 0, 'eventsRead': 0, 'headersMs': 10}])
