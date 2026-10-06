"""Bounded read-only views of the Docker socket already used by VistaMirror."""
import re
from datetime import datetime, timezone
from .infra_service import LocalDockerClient, InfraError


def query_docker(question, *, resources=False, client=None):
    client = client or LocalDockerClient()
    try:
        rows = sorted(client.containers(), key=lambda row: str(row.get('Names') or '').casefold())
        total = len(rows)
        text = str(question).casefold()
        # Names come from Docker, never become commands or user-provided endpoints.
        named = [r for r in rows if str(r.get('Names') or '') and
                 re.search(r'(?<![a-z0-9_.-])' + re.escape(str(r['Names']).casefold()) + r'(?![a-z0-9_.-])', text) and
                 (str(r['Names']).casefold() != 'docker' or '"docker"' in text or '“docker”' in text)]
        if named:
            rows = named
        if any(word in text for word in ('已停止', '停止的', 'exited')):
            rows = [r for r in rows if r.get('State') in {'exited', 'dead', 'created'}]
        elif any(word in text for word in ('运行中', '运行的', 'running')):
            rows = [r for r in rows if r.get('State') == 'running']
        match = re.search(r'第\s*(\d+)\s*页', text)
        page = max(1, int(match.group(1))) if match else 1
        size = 8 if resources else 15
        pages = max(1, (len(rows) + size - 1) // size)
        selected = rows[(page-1)*size:page*size]
        metrics = client.stats(selected) if resources else {}
        result = []
        for row in selected:
            item = {'name': str(row.get('Names') or '')[:80], 'state': str(row.get('State') or 'unknown'),
                    'status': str(row.get('Status') or '')[:80]}
            if resources:
                stats = metrics.get(row.get('ID'))
                item.update(cpu=stats.get('CPUPerc') if stats else None,
                            memory=stats.get('MemUsage') if stats else None,
                            memoryPercent=stats.get('MemPerc') if stats else None,
                            metricsAvailable=bool(stats))
            else:
                item['ports'] = str(row.get('Ports') or '')[:120]
            result.append(item)
        next_question = re.sub(r'第\s*\d+\s*页', '', str(question)).strip() + f' 第{page+1}页'
        return {'ok': True, 'scope':'VistaMirror 当前挂载的本机 Docker',
                'checkedAt':datetime.now(timezone.utc).isoformat(), 'totalContainers':total,
                'matchedContainers':len(rows), 'page':page, 'pages':pages,
                'partial':len(rows)>len(selected), 'nextQuestion':next_question if page<pages else None,
                'containers':result,
                'note':'CPU 是 Docker 采样占用；指标为 null 表示未运行或采集失败，不能当作零。' if resources else '仅包含名称、状态和端口；不读取环境变量、凭据或容器日志。'}
    except InfraError as error:
        hints = {'local_docker_socket_missing':'当前服务未挂载 Docker Socket，无法读取容器。',
                 'local_docker_socket_permission':'当前服务没有 Docker Socket 读取权限。'}
        return {'ok':False, 'error':hints.get(error.code, 'Docker 查询失败，请检查 Docker 管理页连接状态。'), 'code':error.code}
