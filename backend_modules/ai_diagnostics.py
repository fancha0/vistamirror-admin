"""Non-secret request metadata shared by web tests and Telegram."""
import hashlib
import hmac
import os
import secrets
from urllib.parse import urlsplit
from .ai_assistant import env_managed_ai_fields

_SALT = secrets.token_bytes(32)
AI_RUNTIME_VERSION = '20260929-agent-docker-2'


def request_diagnostics(config):
    endpoint = urlsplit(str(config.get('baseUrl') or ''))
    # HMAC allows comparison within this process without logging any key fragment.
    fingerprint = hmac.new(_SALT, str(config.get('apiKey') or '').encode(), hashlib.sha256).hexdigest()[:12]
    return {
        'aiRuntime': AI_RUNTIME_VERSION, 'pid': os.getpid(),
        'providerHost': endpoint.hostname or '', 'model': config.get('model'),
        'protocol': config.get('protocol', 'chat'), 'agentEnabled': bool(config.get('agentEnabled')),
        'streamEnabled': bool(config.get('streamEnabled', True)),
        'credentialFingerprint': fingerprint, 'envFields': env_managed_ai_fields(),
    }
