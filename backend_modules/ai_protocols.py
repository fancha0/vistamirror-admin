"""Text-only protocol adapters shared by tests, intent routing and Telegram chat."""
import json
import urllib.parse

PROTOCOLS = {'chat', 'responses', 'anthropic', 'gemini'}
AUTH_MODES = {'auto', 'bearer', 'x-api-key', 'x-goog-api-key', 'none'}


def headers(config, stream=False):
    # Identify our application instead of urllib's generic client signature.
    result = {'User-Agent': 'VistaMirror/1.0', 'Content-Type': 'application/json', 'Accept': 'text/event-stream' if stream else 'application/json'}
    if config['protocol'] == 'anthropic':
        result['anthropic-version'] = '2023-06-01'
    mode = config.get('authMode', 'auto')
    if mode == 'auto':
        mode = {'anthropic': 'x-api-key', 'gemini': 'x-goog-api-key'}.get(config['protocol'], 'bearer')
    if mode != 'none':
        result['Authorization' if mode == 'bearer' else mode] = ('Bearer ' if mode == 'bearer' else '') + config['apiKey']
    for key, value in config.get('extraHeaders', {}).items():
        # Case-insensitive replacement (e.g. an explicit API version).
        for existing in list(result):
            if existing.lower() == key.lower():
                del result[existing]
        result[key] = value
    return result


def build_request(config, messages, stream=False):
    protocol = config['protocol']
    base = config['baseUrl'].rstrip('/')
    system = '\n\n'.join(str(m.get('content') or '') for m in messages if m.get('role') in {'system', 'developer'})
    turns = [{'role': 'assistant' if m.get('role') == 'assistant' else 'user', 'content': str(m.get('content') or '')}
             for m in messages if m.get('role') not in {'system', 'developer'}]
    temperature = config.get('temperatureMode', 'custom') == 'custom'
    limit = config.get('tokenLimitMode', 'custom') == 'custom'
    if protocol == 'chat':
        url = base + '/chat/completions'
        payload = {'model': config['model'], 'messages': messages, 'stream': stream}
        if temperature: payload['temperature'] = config['temperature']
        if limit: payload[config.get('chatTokenField', 'max_tokens')] = config['maxTokens']
    elif protocol == 'responses':
        url = base + '/responses'
        payload = {'model': config['model'], 'input': turns, 'stream': stream, 'store': False}
        if system: payload['instructions'] = system
        if temperature: payload['temperature'] = config['temperature']
        if limit: payload['max_output_tokens'] = config['maxTokens']
    elif protocol == 'anthropic':
        url = base + '/messages'
        payload = {'model': config['model'], 'messages': turns, 'max_tokens': config['maxTokens'], 'stream': stream}
        if system: payload['system'] = system
        if temperature: payload['temperature'] = config['temperature']
    else:
        model = config['model'].removeprefix('models/')
        suffix = ':streamGenerateContent?alt=sse' if stream else ':generateContent'
        url = base + '/models/' + urllib.parse.quote(model, safe='') + suffix
        payload = {'contents': [{'role': 'model' if m['role'] == 'assistant' else 'user', 'parts': [{'text': m['content']}]} for m in turns]}
        if system: payload['systemInstruction'] = {'parts': [{'text': system}]}
        generation = {}
        if temperature: generation['temperature'] = config['temperature']
        if limit: generation['maxOutputTokens'] = config['maxTokens']
        if generation: payload['generationConfig'] = generation
    effort = config.get('reasoningEffort', 'default')
    if effort != 'default':
        if protocol == 'chat': payload['reasoning_effort'] = effort
        elif protocol == 'responses': payload['reasoning'] = {'effort': effort}
    return url, payload, headers(config, stream)


def text_content(value):
    if isinstance(value, str): return value
    if isinstance(value, list):
        return ''.join(str(part.get('text') or '') for part in value if isinstance(part, dict) and part.get('type') in {'text', 'output_text'})
    return ''


def extract_text(protocol, payload, stream=False):
    if not isinstance(payload, dict): return ''
    if protocol == 'chat':
        choices = payload.get('choices') or []
        if not choices or not isinstance(choices[0], dict): return ''
        message = choices[0].get('delta' if stream else 'message') or {}
        return text_content(message.get('content')) if isinstance(message, dict) else ''
    if protocol == 'responses':
        if stream:
            return str(payload.get('delta') or '') if payload.get('type') == 'response.output_text.delta' else ''
        return ''.join(text_content(item.get('content')) for item in (payload.get('output') or []) if isinstance(item, dict) and item.get('type') == 'message')
    if protocol == 'anthropic':
        if stream:
            delta = payload.get('delta') or {}
            if not isinstance(delta, dict): return ''
            return str(delta.get('text') or '') if payload.get('type') == 'content_block_delta' and delta.get('type') == 'text_delta' else ''
        return text_content(payload.get('content'))
    candidates = payload.get('candidates') or []
    if not isinstance(candidates, list) or not candidates or not isinstance(candidates[0], dict): return ''
    content = candidates[0].get('content') or {}
    if not isinstance(content, dict): return ''
    return ''.join(str(part.get('text') or '') for part in (content.get('parts') or []) if isinstance(part, dict) and not part.get('thought'))


def stream_events(response):
    """Parse SSE data blocks, including multi-line JSON and comments."""
    lines = []
    for raw in response:
        line = raw.decode('utf-8', errors='replace').rstrip('\r\n')
        if line.startswith('data:'):
            lines.append(line[5:].lstrip())
        elif not line and lines:
            data = '\n'.join(lines); lines = []
            if data == '[DONE]': return
            try: yield json.loads(data)
            except ValueError as error: raise RuntimeError('AI 流式响应格式无效') from error
    if lines and '\n'.join(lines) != '[DONE]':
        try: yield json.loads('\n'.join(lines))
        except ValueError as error: raise RuntimeError('AI 流式响应格式无效') from error
