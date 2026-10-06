"""Read-only registry handshake probes through Docker Engine's configured proxy.

Run inside the VistaMirror container. No pulls, credentials, or configuration writes.
This measures reachability/headers, not layer download bandwidth or extraction speed.
"""
import concurrent.futures
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from backend_modules.infra_service import LocalDockerClient


def diagnose():
    info = LocalDockerClient().info()
    proxies = {scheme:str(info.get(key) or '') for scheme,key in [('http','HttpProxy'),('https','HttpsProxy')] if info.get(key)}
    targets = [('Docker Registry','https://registry-1.docker.io/v2/'),('Docker Auth','https://auth.docker.io/')]
    for raw in (info.get('RegistryConfig') or {}).get('Mirrors', [])[:5]:
        url = urllib.parse.urlsplit(raw)
        if url.scheme in {'http','https'} and url.hostname and not url.username:
            targets.append(('Mirror', raw.rstrip('/')+'/v2/'))
    def probe(item):
        name,url=item;started=time.monotonic()
        result={'target':name,'host':urllib.parse.urlsplit(url).hostname,'engineProxyConfigured':bool(proxies)}
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self,*args,**kwargs):return None
        opener=urllib.request.build_opener(urllib.request.ProxyHandler(proxies),NoRedirect())
        try:
            request=urllib.request.Request(url,method='HEAD',headers={'User-Agent':'VistaMirror-Docker-Diagnostics/1.0'})
            with opener.open(request,timeout=6) as response:result['httpStatus']=response.status
        except urllib.error.HTTPError as error:
            result['httpStatus']=error.code;error.close()
        except Exception as error:
            reason=getattr(error,'reason',error)
            result['errorType']=type(reason).__name__
        result['elapsedMs']=int((time.monotonic()-started)*1000)
        return result
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
        return list(executor.map(probe,targets))


if __name__=='__main__':
    print(json.dumps({'checks':diagnose(),'note':'Header reachability only; 401/403 do not prove image pull access. No image was pulled.'},ensure_ascii=False))
