"""Shared outbound routing for public services; never installs a global opener."""
import json
import os
import urllib.request
from urllib.parse import urlsplit

_proxy_resolver = None


def set_proxy_resolver(resolver):
    global _proxy_resolver
    _proxy_resolver = resolver


def resolve_proxy(store_path=None):
    value = os.environ.get('APP_NETWORK_PROXY_URL', '').strip()
    if not value:
        if store_path is not None:
            # Fail closed on unreadable configuration instead of silently changing routes.
            with open(store_path, encoding='utf-8') as source:
                store = json.load(source)
            value = str((store.get('networkConfig') or {}).get('proxyUrl') or '').strip()
        elif _proxy_resolver is not None:
            value = str(_proxy_resolver() or '').strip()
    if value:
        parsed = urlsplit(value)
        if parsed.scheme not in {'http', 'https'} or not parsed.hostname:
            raise ValueError('网络代理地址无效，请检查网络与服务配置')
    return value


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def open_request(request, *, timeout, context=None, store_path=None, follow_redirects=True):
    proxy = resolve_proxy(store_path)
    handlers = [] if follow_redirects else [_NoRedirect()]
    if context is not None:
        handlers.append(urllib.request.HTTPSHandler(context=context))
    if proxy:
        handlers.append(urllib.request.ProxyHandler({'http': proxy, 'https': proxy}))
    if handlers:
        return urllib.request.build_opener(*handlers).open(request, timeout=timeout)
    # Retain standard HTTP(S)_PROXY / NO_PROXY behavior when no app proxy is set.
    return urllib.request.urlopen(request, timeout=timeout)


def route_info(url, store_path=None):
    parsed = urlsplit(url)
    proxy = resolve_proxy(store_path)
    if urllib.request.proxy_bypass(parsed.netloc):
        return {'route': 'direct', 'source': 'NO_PROXY', 'proxyHost': ''}
    source = 'application'
    if not proxy:
        proxy = urllib.request.getproxies().get(parsed.scheme, '')
        source = 'environment'
    return {'route': 'proxy' if proxy else 'direct', 'source': source if proxy else 'default',
            'proxyHost': urlsplit(proxy).hostname or ''}
