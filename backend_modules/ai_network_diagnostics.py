"""Read-only HTTP reachability checks for a fixed set of configured services."""
import socket
import ssl
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit, urlunsplit

from .ai_assistant import apply_ai_env_overrides
from .outbound_network import open_request, route_info


def _failure(error):
    reason = getattr(error, 'reason', error)
    if isinstance(reason, (TimeoutError, socket.timeout)):
        return 'timeout', '连接或等待响应超时'
    if isinstance(reason, socket.gaierror):
        return 'dns', '域名解析失败'
    if isinstance(reason, ssl.SSLError):
        return 'tls', 'TLS 握手或连接异常'
    if isinstance(reason, ConnectionRefusedError):
        return 'refused', '连接被拒绝'
    if getattr(reason, 'errno', None) in {101, 113, 51, 65}:
        return 'unreachable', '网络或目标主机不可达'
    # Never echo provider bodies, URLs, or proxy credentials into tool output.
    return 'connection', '网络连接失败，请查看服务端网络配置'


def diagnose_network(store, *, store_path):
    config = apply_ai_env_overrides(store.get('aiConfig'))
    parsed = urlsplit(config['baseUrl'])
    targets = [('TMDB', 'https://api.themoviedb.org/3/configuration'),
               ('Telegram', 'https://api.telegram.org/')]
    if parsed.scheme in {'https', 'http'} and parsed.hostname:
        # Strip embedded credentials, query, fragment and API path. No model call.
        host = '[' + parsed.hostname + ']' if ':' in parsed.hostname else parsed.hostname
        authority = host + (':' + str(parsed.port) if parsed.port else '')
        targets.append(('模型服务', urlunsplit((parsed.scheme, authority, '/', '', ''))))
    rows = []
    for name, url in targets:
        tick = time.monotonic()
        row = {'service': name, 'host': urlsplit(url).hostname}
        try:
            row.update(route_info(url, store_path))
            request = urllib.request.Request(url, method='HEAD', headers={'User-Agent': 'VistaMirror-NetworkCheck/1.0'})
            with open_request(request, timeout=5, store_path=store_path, follow_redirects=False) as response:
                row.update(reachable=True, httpStatus=response.status)
        except urllib.error.HTTPError as error:
            # An HTTP response proves reachability, not API permissions or model usability.
            row.update(reachable=True, httpStatus=error.code)
            error.close()
        except Exception as error:
            kind, message = _failure(error)
            row.update(reachable=False, failureKind=kind, message=message)
        row['elapsedMs'] = int((time.monotonic() - tick) * 1000)
        rows.append(row)
    return {'ok': True, 'checks': rows, 'scope': '从 VistaMirror 服务端按全局代理配置检测 HTTP 连通性；延迟为本次响应耗时，不是网速。HTTP 401/403/404/405 只说明收到了响应，不代表鉴权或模型调用成功。Telegram 专用代理不在此检测范围内。未调用模型、未发送消息、未修改配置。'}
