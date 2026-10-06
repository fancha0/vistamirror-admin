"""Provider-native function calls. Provider history stays intact (including signatures)."""
import json
import time
from .ai_assistant import _ready_config, _open_completion, AIRequestError, redact_ai_error
from .ai_protocols import build_request, extract_text, stream_events
from .outbound_network import route_info


class TransientModelError(AIRequestError):
    """An explicit provider rejection that is safe to retry before tools execute."""


def provider_error(error, status=0):
    text = json.dumps(error, ensure_ascii=False) if isinstance(error, (dict, list)) else str(error)
    lowered = text.lower()
    if status in {401, 402, 403} or any(word in lowered for word in ('insufficient', 'balance', 'quota', 'api key', 'unauthorized')):
        return AIRequestError('模型服务拒绝请求：' + text, status=status)
    if status in {429, 500, 502, 503, 504, 529} or any(word in lowered for word in ('overloaded', 'over_capacity', 'over capacity', 'temporarily unavailable', 'rate_limit_exceeded', 'too many requests')):
        return TransientModelError('模型服务暂时过载或限流，请稍后重试。', status=status)
    return AIRequestError('模型服务返回错误：' + text, status=status)


def test_tool_connection(config):
    """Two model turns with a local, side-effect-free probe, no business tools."""
    session = NativeToolSession(config, [
        {'role': 'system', 'content': '你是工具兼容性测试助手。必须先调用 connection_probe，收到结果后回复“工具连接成功”。'},
        {'role': 'user', 'content': '请测试工具调用。'},
    ], [{'name': 'connection_probe', 'description': '返回连接测试结果，不执行任何业务操作。',
         'parameters': {'type': 'object', 'properties': {}, 'additionalProperties': False}}])
    _, calls = session.next(timeout=60)
    if len(calls) != 1 or calls[0]['name'] != 'connection_probe':
        raise AIRequestError('模型未按要求调用测试工具；文字回复正常不代表支持 Agent')
    arguments = calls[0]['arguments']
    if isinstance(arguments, str): arguments = json.loads(arguments)
    if arguments != {}:
        raise AIRequestError('模型返回的测试工具参数无效')
    session.results([(calls[0], '{"ok":true}')])
    text, more = session.next(timeout=60)
    if more or not text:
        raise AIRequestError('测试工具结果已返回，但模型未完成第二轮文字回复')
    return '工具调用与结果回传通过'


def read_chat_stream(response, timeout, metrics=None, started=None):
    """Assemble complete calls before allowing execution; reject interrupted streams."""
    metrics = metrics if metrics is not None else {}
    started = time.monotonic() if started is None else started
    message, calls = {'role': 'assistant', 'content': ''}, {}
    finish = None
    deadline = time.monotonic() + timeout
    def bounded_lines():
        size = 0
        while True:
            if time.monotonic() > deadline:
                raise AIRequestError('Agent 流式响应超过本轮时间上限')
            raw = response.readline(65537)
            if not raw:
                break
            now = time.monotonic()
            metrics.setdefault('firstLineMs', int((now - started) * 1000))
            metrics['lastLineMs'] = int((now - started) * 1000)
            metrics['bytesRead'] = metrics.get('bytesRead', 0) + len(raw)
            size += len(raw)
            if len(raw) > 65536 or size > 2_000_000:
                raise AIRequestError('Agent 响应超过大小上限')
            yield raw
    for event in stream_events(bounded_lines()):
        if not isinstance(event, dict) or event.get('error'):
            raise provider_error(event)
        metrics['eventsRead'] = metrics.get('eventsRead', 0) + 1
        for choice in event.get('choices') or []:
            if choice.get('index', 0) != 0:
                continue
            delta = choice.get('delta') or {}
            for key, value in delta.items():
                if key in {'role', 'tool_calls'} or value is None:
                    continue
                if isinstance(value, str):
                    message[key] = message.get(key, '') + value
                else:
                    message[key] = value
            for part in delta.get('tool_calls') or []:
                index = part['index']
                if not isinstance(index, int) or not 0 <= index < 100:
                    raise AIRequestError('Agent 工具调用序号无效')
                call = calls.setdefault(index, {'id': '', 'type': 'function', 'function': {'name': '', 'arguments': ''}})
                if part.get('id'): call['id'] += part['id']
                if part.get('type'): call['type'] = part['type']
                for key in ('name', 'arguments'):
                    call['function'][key] += (part.get('function') or {}).get(key) or ''
            if choice.get('finish_reason'):
                finish = choice['finish_reason']
        if finish is not None:
            # Some compatible gateways keep the connection open after the terminal event.
            # A complete choice is sufficient; do not wait for a redundant [DONE].
            metrics['finishReason'] = finish
            break
    if finish is None:
        raise AIRequestError('Agent 流式响应提前中断，未执行不完整的工具调用')
    if calls:
        message['tool_calls'] = [calls[i] for i in sorted(calls)]
        if any(not c['id'] or not c['function']['name'] or c['type'] != 'function' for c in calls.values()):
            raise AIRequestError('Agent 工具调用缺少标识或名称')
    return {'choices': [{'message': message, 'finish_reason': finish}]}


class NativeToolSession:
    def __init__(self, config, messages, tools):
        self.config = _ready_config(config)
        self.protocol = self.config['protocol']
        # Other native protocols retain their existing complete-response adapters.
        self.stream = self.protocol == 'chat' and self.config.get('streamEnabled', True)
        self.url, self.payload, self.headers = build_request(self.config, messages, self.stream)
        if self.protocol == 'chat':
            self.payload['tools'] = [{'type': 'function', 'function': tool} for tool in tools]
        elif self.protocol == 'responses':
            self.payload['tools'] = [{'type': 'function', **tool} for tool in tools]
            self.payload['include'] = ['reasoning.encrypted_content']
        elif self.protocol == 'anthropic':
            self.payload['tools'] = [{'name': t['name'], 'description': t['description'], 'input_schema': t['parameters']} for t in tools]
        else:
            self.payload['tools'] = [{'functionDeclarations': [{**t, 'parameters': {k:v for k,v in t['parameters'].items() if k != 'additionalProperties'}} for t in tools]}]

    def next(self, timeout=60):
        stage = '等待模型响应'
        started = time.monotonic()
        self.last_metrics = {'stream': self.stream, 'timeoutSeconds': timeout,
                             'bytesRead': 0, 'eventsRead': 0, 'stage': stage}
        try:
            self.last_metrics.update(route_info(self.url))
            if len(json.dumps(self.payload, ensure_ascii=False)) > 120000:
                raise AIRequestError("Agent 上下文达到上限，请缩小任务范围")
            with _open_completion(self.config, [], self.stream, timeout, request_override=(self.url, self.payload, self.headers)) as response:
                stage = '读取模型响应'
                self.last_metrics.update(headersMs=int((time.monotonic()-started)*1000), stage=stage)
                if self.stream:
                    parsed = read_chat_stream(response, timeout, self.last_metrics, started)
                else:
                    body = response.read(2_000_000)
                    self.last_metrics['bytesRead'] = len(body)
                    parsed = json.loads(body)
            if isinstance(parsed, dict) and parsed.get('error'):
                raise provider_error(parsed['error'])
            if not isinstance(parsed, dict) or parsed.get('status') in {'failed', 'incomplete'}:
                raise ValueError('模型未完成 Agent 请求')
            if self.protocol == 'chat' and (parsed.get('choices') or [{}])[0].get('finish_reason') in {'length', 'content_filter'}:
                raise AIRequestError('Agent 回复被截断或过滤，请检查模型回复上限')
            if self.protocol == 'anthropic' and parsed.get('stop_reason') == 'max_tokens':
                raise AIRequestError('Agent 回复达到上限，请增加最大回复 Token')
            if self.protocol == 'gemini' and (parsed.get('candidates') or [{}])[0].get('finishReason') in {'MAX_TOKENS', 'SAFETY', 'RECITATION'}:
                raise AIRequestError('Agent 回复被截断或过滤，请检查模型回复上限')
            calls = []
            if self.protocol == 'chat':
                message = parsed['choices'][0]['message']
                # Retain provider-specific reasoning fields for compatible reasoning models.
                self.payload['messages'].append(dict(message, role='assistant'))
                for call in message.get('tool_calls') or []:
                    calls.append({'id': call['id'], 'name': call['function']['name'], 'arguments': call['function']['arguments']})
            elif self.protocol == 'responses':
                self.payload['input'].extend(parsed.get('output') or [])
                for item in parsed.get('output') or []:
                    if item.get('type') == 'function_call':
                        calls.append({'id': item['call_id'], 'name': item['name'], 'arguments': item['arguments']})
            elif self.protocol == 'anthropic':
                self.payload['messages'].append({'role': 'assistant', 'content': parsed['content']})
                for item in parsed['content']:
                    if item.get('type') == 'tool_use':
                        calls.append({'id': item['id'], 'name': item['name'], 'arguments': item['input']})
            else:
                content = parsed['candidates'][0]['content']
                self.payload['contents'].append(content)
                for item in content.get('parts') or []:
                    if 'functionCall' in item:
                        call = item['functionCall']
                        calls.append({'id': call.get('id'), 'name': call['name'], 'arguments': call.get('args', {})})
            self.last_metrics['stage'] = '完成'
            return extract_text(self.protocol, parsed).strip(), calls
        except AIRequestError as error:
            classified = error if isinstance(error, TransientModelError) else provider_error(str(error), error.status)
            kind = TransientModelError if isinstance(classified, TransientModelError) else AIRequestError
            message = str(classified) if kind is TransientModelError else str(error)
            raise kind(stage + '失败：' + redact_ai_error(message, self.config), status=error.status) from None
        except Exception as error:
            hint = ''
            if isinstance(error, TimeoutError) and stage == '读取模型响应':
                hint = ('（已收到响应头，尚未收到完整流数据行）' if not self.last_metrics['bytesRead'] else
                        f'（已读 {self.last_metrics["eventsRead"]} 个流事件，响应中途停顿）') if self.stream else '（已收到响应头，等待完整响应体超时）'
            raise AIRequestError(stage + '失败：' + redact_ai_error(error, self.config) + hint) from None
        finally:
            self.last_metrics['elapsedMs'] = int((time.monotonic()-started)*1000)

    def results(self, rows):
        if self.protocol == 'chat':
            self.payload['messages'].extend({'role': 'tool', 'tool_call_id': c['id'], 'content': result} for c, result in rows)
        elif self.protocol == 'responses':
            self.payload['input'].extend({'type': 'function_call_output', 'call_id': c['id'], 'output': result} for c, result in rows)
        elif self.protocol == 'anthropic':
            self.payload['messages'].append({'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': c['id'], 'content': result} for c, result in rows]})
        else:
            parts = []
            for call, result in rows:
                response = {'name': call['name'], 'response': {'result': result}}
                if call.get('id'): response['id'] = call['id']
                parts.append({'functionResponse': response})
            self.payload['contents'].append({'role': 'user', 'parts': parts})
