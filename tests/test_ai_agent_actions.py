import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch
from backend_modules.ai_agent_jobs import AgentJobs
from backend_modules.ai_agent_operations import AgentApproval, AgentOperations
from backend_modules.ai_task_agent import AITaskAgent, TaskOutcome
from backend_modules.ai_tool_registry import AIToolRegistry
from backend_modules.telegram_commands import TelegramCommandService


class Session:
    def __init__(self): self.turn = 0; self.results_seen = []
    def next(self, **kwargs):
        self.turn += 1
        if self.turn == 1:
            return '', [{'id':'c1','name':'request_execution_confirmation','arguments':{'question':'扫描全库'}}]
        if self.turn == 2:
            return '', [{'id':'c2','name':'status','arguments':{'question':'核对状态'}}]
        return '已提交扫描，当前仍在运行。', []
    def results(self, rows): self.results_seen.extend(rows)


class AgentActionTests(unittest.TestCase):
    def wait(self, jobs, owner, task, expected):
        until=time.monotonic()+2
        while time.monotonic()<until:
            row=jobs.get(owner,task)
            if row['status']==expected:return row
            time.sleep(.005)
        self.fail(str(row))

    def test_confirm_runs_once_then_model_checks_result_in_same_session(self):
        execute=Mock(return_value='已提交扫描')
        query=Mock(return_value={'state':'Running'})
        registry=AIToolRegistry();registry.register(name='status',kind='read',description='状态',handler=query)
        session=Session()
        agent=AITaskAgent(registry=registry,config={},proposal=lambda q:AgentApproval('扫描全库','向 Emby 提交',execute),session_factory=lambda *args:session)
        jobs=AgentJobs()
        task=jobs.start('alice',lambda cancel,step,id:agent.run('扫描并核对',cancelled=cancel,on_step=step),question='扫描并核对')
        pending=self.wait(jobs,'alice',task,'waiting_confirmation')
        self.assertEqual(pending['approval']['label'],'扫描全库')
        execute.assert_not_called();query.assert_not_called()
        with self.assertRaises(KeyError):jobs.approve('bob',task)
        jobs.approve('alice',task)
        final=self.wait(jobs,'alice',task,'completed')
        with self.assertRaises(ValueError):jobs.approve('alice',task)
        execute.assert_called_once();query.assert_called_once()
        self.assertEqual(session.turn,3)
        self.assertIn('已提交扫描',session.results_seen[0][1])
        self.assertEqual([s['tool'] for s in final['steps']],['request_execution_confirmation','confirmed_operation','status'])
        self.assertNotIn('execute',str(pending))
        self.assertEqual(jobs.list('bob'),[])
        self.assertEqual(jobs.list('alice')[0]['question'],'扫描并核对')

    def test_cancel_and_expiry_never_execute(self):
        for expired in (False,True):
            jobs=AgentJobs();execute=Mock()
            outcome=TaskOutcome('确认','waiting_confirmation',approval=AgentApproval('测试','测试',execute),resume=Mock())
            task=jobs.start('a',lambda *args:outcome)
            self.wait(jobs,'a',task,'waiting_confirmation')
            if expired:
                jobs.jobs[task]['updated']-=601
                self.assertEqual(jobs.get('a',task)['status'],'expired')
            else:self.assertEqual(jobs.get('a',task,cancel=True)['status'],'cancelled')
            with self.assertRaises(ValueError):jobs.approve('a',task)
            execute.assert_not_called()

    def test_failed_summary_preserves_actual_execution_receipt(self):
        jobs=AgentJobs();resume=Mock(return_value=TaskOutcome('模型超时','failed'))
        outcome=TaskOutcome('确认','waiting_confirmation',approval=AgentApproval('测试','测试',lambda:'已向服务器提交请求'),resume=resume)
        task=jobs.start('a',lambda *args:outcome);self.wait(jobs,'a',task,'waiting_confirmation')
        jobs.approve('a',task);row=self.wait(jobs,'a',task,'failed')
        self.assertIn('已向服务器提交请求',row['text']);self.assertIn('模型超时',row['text'])

    def test_uncertain_write_error_is_not_retried(self):
        jobs=AgentJobs();execute=Mock(side_effect=TimeoutError('private upstream error'))
        resume=Mock(return_value=TaskOutcome('请检查状态','completed'))
        outcome=TaskOutcome('确认','waiting_confirmation',approval=AgentApproval('测试','测试',execute),resume=resume)
        task=jobs.start('a',lambda *args:outcome);self.wait(jobs,'a',task,'waiting_confirmation')
        jobs.approve('a',task);self.wait(jobs,'a',task,'completed')
        execute.assert_called_once()
        result=resume.call_args.args[0]
        self.assertFalse(result['ok']);self.assertIn('不能确定是否已提交',result['error'])
        self.assertNotIn('private',str(result))

    def test_operations_need_unique_target_and_revalidate_on_confirmation(self):
        host=SimpleNamespace(_service=Mock(),media_service=Mock())
        host.media_service.fetch_emby_libraries.return_value=[{'id':'1','name':'电影'},{'id':'2','name':'电视剧'}]
        with patch('backend_modules.ai_agent_operations.AIHostAdapter.coerce',return_value=host):
            ops=AgentOperations(host)
            with self.assertRaises(ValueError):ops.prepare('扫描媒体库')
            pending=ops.prepare('扫描电影')
            host._service._execute_single_library_scan.assert_not_called()
            host.media_service.fetch_emby_libraries.return_value=[]
            with self.assertRaises(ValueError):pending.execute()
            host._service._execute_single_library_scan.assert_not_called()
            with self.assertRaises(ValueError):ops.prepare('执行删除影片')

    def test_telegram_approval_bound_to_chat_user_and_expiry(self):
        service=TelegramCommandService.__new__(TelegramCommandService)
        service.sender=Mock();service._edit_ai_markdown_message=Mock()
        execute=Mock()
        action={'type':'agent_confirmation','chatId':'group','userId':'alice','createdAt':time.time(),'_agent_confirm':execute}
        service._pending_ai_actions={'x':action}
        args=dict(data='ai_exec:ok:x',token='fake',callback_id='cb',chat_id='group',message_id=1)
        service._handle_ai_action_callback(**args,user_id='bob')
        self.assertIn('x',service._pending_ai_actions);execute.assert_not_called()
        action['createdAt']-=601
        service._handle_ai_action_callback(**args,user_id='alice')
        execute.assert_not_called()
        action['createdAt']=time.time()
        service._handle_ai_action_callback(**dict(args,data='ai_exec:cancel:x'),user_id='alice')
        self.assertNotIn('x',service._pending_ai_actions);execute.assert_not_called()

if __name__=='__main__':unittest.main()
