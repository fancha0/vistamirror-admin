"""Concrete, reviewable operations shared by web and Telegram agents."""
from dataclasses import dataclass, field
from typing import Callable
import re
from .ai_host_adapter import AIHostAdapter


@dataclass
class AgentApproval:
    label: str
    summary: str
    execute: Callable = field(repr=False)

    def public(self):
        return {'label': self.label, 'summary': self.summary}


class AgentOperations:
    def __init__(self, service):
        self.host = AIHostAdapter.coerce(service)
        self.service = self.host._service

    def prepare(self, question):
        text = str(question).strip()
        if not re.search(r'执行|运行|开始|启动|扫描|巡检|刷新|run|start', text, re.I):
            raise ValueError('请明确需要执行的操作')
        if re.search(r'缺集|巡检', text):
            return AgentApproval('执行缺集巡检', '扫描 Emby 剧集并向 TMDB 查询已播集信息；可能耗时较长。',
                                 lambda: self.service._execute_ai_confirmed_action({'type': 'missing_scan'}))
        if re.search(r'扫描|刷新.*媒体库', text):
            if re.search(r'全库|所有媒体库|全部媒体库', text):
                return AgentApproval('扫描全部媒体库', '向 Emby 提交全库扫描。提交成功不代表扫描已经完成。', self.service._execute_full_library_scan)
            libraries = self.host.media_service.fetch_emby_libraries()
            matches = [row for row in libraries if row['name'] in text or row['id'] == text]
            if len(matches) != 1:
                raise ValueError('请指定一个明确的媒体库名称，或明确要求扫描全部媒体库。候选：' + '、'.join(row['name'] for row in libraries[:20]))
            library = dict(matches[0])
            def execute():
                if not any(row['id'] == library['id'] and row['name'] == library['name'] for row in self.host.media_service.fetch_emby_libraries()):
                    raise ValueError('媒体库已变化，请重新发起操作')
                return self.service._execute_single_library_scan(library)
            return AgentApproval('扫描媒体库：' + library['name'], '向 Emby 提交该媒体库扫描，不删除媒体文件。', execute)
        if re.search(r'任务|task', text, re.I):
            rows = self.host.media_service.fetch_scheduled_tasks()
            matches = [r for r in rows if str(r.get('Name') or '') and str(r['Name']).lower() in text.lower()]
            if len(matches) != 1:
                raise ValueError('请先读取 Emby 计划任务列表，再指定完整且唯一的任务名称')
            task = matches[0]
            action = {'type': 'scheduled_task', 'taskId': str(task['Id']), 'taskName': str(task['Name'])}
            def execute():
                current = self.host.media_service.fetch_scheduled_tasks()
                if not any(str(r.get('Id')) == action['taskId'] and str(r.get('Name')) == action['taskName'] for r in current):
                    raise ValueError('计划任务已变化，请重新发起操作')
                return self.service._execute_ai_confirmed_action(action)
            return AgentApproval('运行 Emby 任务：' + action['taskName'], '执行服务器上此计划任务；请核对任务名称。仅提交一次，提交后由 Emby 运行。', execute)
        raise ValueError('可确认执行的操作：指定媒体库扫描、全库扫描、缺集巡检、指定 Emby 计划任务。其他操作尚未接入。')
