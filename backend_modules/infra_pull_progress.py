"""Docker progress events: separate transfer from extraction, without fake totals."""
import time


class PullProgress:
    def __init__(self, report):
        self.report = report
        self.layers = {}
        self.last_at = time.monotonic()
        self.last_bytes = 0
        self.speed = 0
        self.started_at = self.last_at
        self.peak_speed = 0
        self.retries = 0

    def __call__(self, event):
        status = str(event.get('status') or '')
        layer = str(event.get('id') or '')
        detail = event.get('progressDetail') or {}
        if layer:
            row = self.layers.setdefault(layer, {'downloaded':0, 'downloadTotal':0, 'extracted':0, 'extractTotal':0})
            if status in {'Downloading', 'Extracting'}:
                key = 'downloaded' if status == 'Downloading' else 'extracted'
                total_key = 'downloadTotal' if status == 'Downloading' else 'extractTotal'
                row[key] = max(row[key], int(detail.get('current') or 0))
                row[total_key] = max(row[total_key], int(detail.get('total') or 0))
            if status == 'Download complete': row['downloaded'] = row['downloadTotal']
            if status == 'Pull complete': row['extracted'] = row['extractTotal']
            row['status'] = status
        if 'Retrying' in status:
            self.retries += 1
        now = time.monotonic()
        downloaded = sum(r['downloaded'] for r in self.layers.values())
        if now-self.last_at >= 1:
            self.speed = max(0, (downloaded-self.last_bytes)/(now-self.last_at))
            self.peak_speed = max(self.peak_speed, self.speed)
            self.last_at, self.last_bytes = now, downloaded
        downloading = any(r.get('status') == 'Downloading' for r in self.layers.values())
        extracting = any(r.get('status') == 'Extracting' for r in self.layers.values())
        stage = '下载与解压' if downloading and extracting else '下载镜像' if downloading else '解压镜像' if extracting else '准备镜像层'
        details = {'downloadedBytes':downloaded,
                   'downloadTotalBytes':sum(r['downloadTotal'] for r in self.layers.values()),
                   'extractedBytes':sum(r['extracted'] for r in self.layers.values()),
                   'extractTotalBytes':sum(r['extractTotal'] for r in self.layers.values()),
                   'bytesPerSecond':int(self.speed), 'peakBytesPerSecond':int(self.peak_speed),
                   'elapsedSeconds':round(now-self.started_at,1),
                   'averageBytesPerSecond':int(downloaded/max(1,now-self.started_at)),
                   'retryEvents':self.retries, 'layers':len(self.layers)}
        try:
            self.report(stage, None, log=False, details=details)
        except TypeError:
            self.report(stage, None)
        if status in {'Pull complete', 'Already exists', 'Download complete'} or 'Retrying' in status or status.startswith('Status:'):
            log = getattr(self.report, 'log', None)
            if callable(log):
                row = self.layers.get(layer, {})
                size = row.get('downloadTotal', 0)
                log(f'pull: {layer} {status}' + (f' · 已知压缩大小 {size} 字节' if size else ''))


class PullGuard:
    """Only new bytes or completed layers count as progress; heartbeat is not progress."""
    def __init__(self, total_seconds=1500, stall_seconds=180, extract_seconds=600, clock=time.monotonic):
        import threading
        self.clock = clock
        self.started = self.last_progress = clock()
        self.total_seconds, self.stall_seconds, self.extract_seconds = total_seconds, stall_seconds, extract_seconds
        self.layers = {}
        self.failure = None
        self.lock = threading.Lock()

    def feed(self, event):
        layer, status = str(event.get('id') or ''), str(event.get('status') or '')
        with self.lock:
            if not layer:
                return
            row = self.layers.setdefault(layer, {'downloaded': 0, 'extracted': 0, 'status': '', 'done': set()})
            detail = event.get('progressDetail') or {}
            key = 'downloaded' if status == 'Downloading' else 'extracted' if status == 'Extracting' else ''
            advanced = False
            if key:
                current = max(0, int(detail.get('current') or 0))
                advanced = current > row[key]
                row[key] = current  # A restarted layer may begin again from zero.
            if status in {'Already exists', 'Download complete', 'Pull complete'} and status not in row['done']:
                row['done'].add(status)
                advanced = True
            row['status'] = status
            if advanced:
                self.last_progress = self.clock()

    def check(self):
        with self.lock:
            if self.failure:
                return self.failure
            now = self.clock()
            extracting = any(r['status'] == 'Extracting' for r in self.layers.values())
            limit = self.extract_seconds if extracting else self.stall_seconds
            if now - self.started >= self.total_seconds:
                self.failure = ('image_pull_deadline', f'镜像拉取超过总时限 {self.total_seconds:g} 秒，已终止本次拉取等待，未进入容器切换。')
            elif now - self.last_progress >= limit:
                phase = '解压' if extracting else '下载／等待镜像层'
                self.failure = ('image_pull_stalled', f'镜像{phase}连续 {limit:g} 秒没有新增字节或完成镜像层，已终止本次拉取等待，未进入容器切换。')
            return self.failure
