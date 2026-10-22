"""Owner-scoped Agent tasks with single-use approvals and bounded session history."""
import copy
import threading
import time
import uuid

ACTIVE = {'running', 'cancelling', 'waiting_confirmation'}


class AgentJobs:
    def __init__(self):
        self.lock = threading.RLock()
        self.jobs = {}

    def _expire(self):
        now = time.monotonic()
        for job in self.jobs.values():
            if job['status'] == 'waiting_confirmation' and now-job['updated'] > 600:
                job.update(status='expired', text='确认已过期，请重新提交任务。', pending=None, approval=None)
        self.jobs = {k:v for k,v in self.jobs.items() if v['status'] in ACTIVE or now-v['updated'] < 3600}

    @staticmethod
    def _public(job):
        return copy.deepcopy({k:v for k,v in job.items() if k in {'id','status','steps','text','question','progress','approval','created','conversationId'}})

    def list(self, owner):
        with self.lock:
            self._expire()
            return [self._public(v) for v in list(self.jobs.values()) if v['owner'] == owner][-20:]

    def start(self, owner, runner, *, question='', finished=None, conversation_id=''):
        with self.lock:
            self._expire()
            active = [v for v in self.jobs.values() if v['status'] in ACTIVE]
            if any(v['owner'] == owner for v in active): raise ValueError('当前会话有未结束任务，请等待、确认或停止后再试')
            if len(active) >= 4 or len(self.jobs) >= 64: raise ValueError('Agent 任务较多，请稍后再试')
            task_id = uuid.uuid4().hex
            job = {'owner':owner, 'id':task_id, 'status':'running','steps':[], 'text':'', 'question':question, 'conversationId':conversation_id,
                   'progress':'正在准备任务', 'approval':None, 'pending':None, 'created':time.time(),
                   'updated':time.monotonic(), 'cancel':threading.Event(), 'finished':finished}
            self.jobs[task_id] = job
        self._work(job, lambda cancel, step: runner(cancel, step, task_id))
        return task_id

    def _work(self, job, runner):
        def step(row):
            with self.lock:
                if row.get('kind') == 'progress': job['progress'] = row.get('message', '')
                else: job['steps'].append(dict(row))
                job['updated'] = time.monotonic()
        def work():
            try:
                outcome = runner(job['cancel'].is_set, step)
                with self.lock:
                    job['status'] = 'cancelled' if job['cancel'].is_set() else outcome.status
                    job['text'] = ('已停止后续步骤。已提交的操作不会撤回。\n' + outcome.text) if job['cancel'].is_set() else outcome.text
                    job['progress'] = ''
                    if job['status'] == 'waiting_confirmation' and outcome.approval:
                        job['pending'], job['approval'] = outcome, outcome.approval.public()
                    else: job['pending'], job['approval'] = None, None
                if job['finished']: job['finished'](outcome)
            except Exception:
                with self.lock:
                    job.update(status='failed', text='Agent 任务异常结束，请检查服务日志。', pending=None, approval=None)
            finally:
                with self.lock: job['updated'] = time.monotonic()
        threading.Thread(target=work, name='agent-'+job['id'][:8], daemon=True).start()

    def approve(self, owner, task_id):
        with self.lock:
            self._expire()
            job = self.jobs.get(task_id)
            if not job or job['owner'] != owner: raise KeyError('任务不存在')
            if job['status'] != 'waiting_confirmation' or not job['pending']:
                raise ValueError('没有可确认的操作，可能已执行、取消或过期')
            pending = job['pending']
            job.update(status='running', pending=None, approval=None, progress='正在执行已确认操作')
        def run(cancelled, step):
            from .ai_task_agent import TaskOutcome
            if cancelled(): return TaskOutcome('已取消，操作未执行。', 'cancelled')
            tick = time.monotonic()
            try: result = {'ok': True, 'result': pending.approval.execute()}
            except Exception: result = {'ok': False, 'error': '已确认操作执行异常，不能确定是否已提交；请查询服务器状态，勿自动重复提交。'}
            row = {'tool':'confirmed_operation', 'status':'returned' if result['ok'] else 'error', 'elapsedMs':int((time.monotonic()-tick)*1000)}
            step(row)
            pending.steps.append(row)
            if cancelled(): return TaskOutcome(str(result), 'cancelled', pending.steps)
            outcome = pending.resume(result, cancelled=cancelled, on_step=step)
            # Preserve concrete execution evidence even if the following model round fails.
            if outcome.status in {'failed', 'limited'}:
                outcome.text = str(result['result'] if result['ok'] else result['error']) + '\n\n后续汇总：' + outcome.text
            return outcome
        self._work(job, run)
        return self.get(owner, task_id)

    def get(self, owner, task_id, cancel=False):
        with self.lock:
            self._expire()
            job = self.jobs.get(task_id)
            if not job or job['owner'] != owner: raise KeyError('任务不存在或不属于当前会话')
            if cancel and job['status'] in ACTIVE:
                job['cancel'].set()
                if job['status'] == 'waiting_confirmation':
                    job.update(status='cancelled', text='已取消待确认操作，没有执行。', pending=None, approval=None)
                else: job['status'] = 'cancelling'
            return self._public(job)


AGENT_JOBS = AgentJobs()
