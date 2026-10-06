"""Docker progress events: separate transfer from extraction, without fake totals."""
import time


class PullProgress:
    def __init__(self, report):
        self.report = report
        self.layers = {}
        self.last_at = time.monotonic()
        self.last_bytes = 0
        self.speed = 0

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
        now = time.monotonic()
        downloaded = sum(r['downloaded'] for r in self.layers.values())
        if now-self.last_at >= 1:
            self.speed = max(0, (downloaded-self.last_bytes)/(now-self.last_at))
            self.last_at, self.last_bytes = now, downloaded
        downloading = any(r.get('status') == 'Downloading' for r in self.layers.values())
        extracting = any(r.get('status') == 'Extracting' for r in self.layers.values())
        stage = '下载与解压' if downloading and extracting else '下载镜像' if downloading else '解压镜像' if extracting else '准备镜像层'
        details = {'downloadedBytes':downloaded,
                   'downloadTotalBytes':sum(r['downloadTotal'] for r in self.layers.values()),
                   'extractedBytes':sum(r['extracted'] for r in self.layers.values()),
                   'extractTotalBytes':sum(r['extractTotal'] for r in self.layers.values()),
                   'bytesPerSecond':int(self.speed), 'layers':len(self.layers)}
        try:
            self.report(stage, None, log=False, details=details)
        except TypeError:
            self.report(stage, None)
        if status in {'Pull complete', 'Already exists'} or status.startswith('Status:'):
            log = getattr(self.report, 'log', None)
            if callable(log): log(f'pull: {layer} {status}')
