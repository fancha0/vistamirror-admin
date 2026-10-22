import threading
import time
import unittest
from backend_modules.ai_agent_jobs import AgentJobs
from backend_modules.ai_task_agent import TaskOutcome


class AgentJobsTests(unittest.TestCase):
    def test_owner_isolation_single_task_and_cancel(self):
        jobs=AgentJobs();started=threading.Event();release=threading.Event()
        def runner(cancelled,step,task_id):
            started.set();release.wait(2)
            step({'tool':'query','status':'returned','elapsedMs':1})
            return TaskOutcome('done','completed')
        task=jobs.start('owner-a',runner,conversation_id='chat_one')
        self.assertEqual(jobs.get('owner-a',task)['conversationId'],'chat_one')
        self.assertTrue(started.wait(1))
        try:
            with self.assertRaises(KeyError):jobs.get('owner-b',task,cancel=True)
            with self.assertRaises(ValueError):jobs.start('owner-a',runner)
            self.assertEqual(jobs.get('owner-a',task,cancel=True)['status'],'cancelling')
        finally:release.set()
        deadline=time.monotonic()+2
        while jobs.get('owner-a',task)['status']=='cancelling' and time.monotonic()<deadline:time.sleep(.01)
        self.assertEqual(jobs.get('owner-a',task)['status'],'cancelled')

if __name__=='__main__': unittest.main()
