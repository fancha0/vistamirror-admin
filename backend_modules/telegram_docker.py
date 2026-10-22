"""Administrator-only Telegram Docker menu backed by the shared InfraService."""
import threading
import time
import uuid
from .infra_service import InfraError, LOCAL_DOCKER_HOST_ID


class TelegramDocker:
    COMMANDS = {'docker'}

    def __init__(self, service, infra_factory, config_reader):
        self.service, self.infra_factory, self.config_reader = service, infra_factory, config_reader
        self.actions, self.lock = {}, threading.RLock()
        self.snapshots, self.selection = {}, {}

    def authorized(self, chat_id, user_id, token):
        bot = self.config_reader()['botConfig']
        admin = str(bot.get('telegramChatId') or '').strip()
        return (admin.isdigit() and admin == str(chat_id) == str(user_id)
                and token == str(bot.get('telegramToken') or '') and bool(bot.get('enableCommands', True)))

    def button(self, label, kind, chat_id, user_id, **values):
        if kind in {'menu', 'list', 'select', 'check', 'tasks'} and not values:
            return {'text': label, 'callback_data': 'docker:' + kind}
        key = uuid.uuid4().hex[:16]
        with self.lock:
            now = time.time()
            self.actions = {k: v for k, v in self.actions.items() if now - v['at'] < 600}
            self.actions[key] = dict(kind=kind, chat=str(chat_id), user=str(user_id), at=now, **values)
        return {'text': label, 'callback_data': 'docker:' + key}

    def menu(self, chat, user):
        return {'text': '🐳 Docker 管理\n管理 VistaMirror 挂载的本机 Docker。更新需要确认，任务与网页端共用。',
                'reply_markup': {'inline_keyboard': [
                    [self.button('📦 容器列表', 'list', chat, user), self.button('🔎 检查更新', 'check', chat, user)],
                    [self.button('⬆️ 更新容器', 'select', chat, user), self.button('📋 操作记录', 'tasks', chat, user)]]}}

    def snapshot(self, chat, user, rows):
        rows = sorted(rows, key=lambda r: str(r.get('Names') or '').casefold())
        key = uuid.uuid4().hex[:16]
        with self.lock:
            now = time.time()
            self.snapshots = {k: v for k, v in self.snapshots.items() if now-v['at'] < 600}
            self.snapshots[key] = {'at': now, 'chat': str(chat), 'user': str(user), 'rows': rows,
                                   'token': self.config_reader()['botConfig'].get('telegramToken')}
            self.selection[(str(chat), str(user))] = key
        return key

    def snapshot_rows(self, key, chat, user):
        with self.lock:
            value = self.snapshots.get(key)
            if (not value or time.time()-value['at'] >= 600 or value['chat'] != str(chat)
                    or value['user'] != str(user) or value['token'] != self.config_reader()['botConfig'].get('telegramToken')):
                return None
            return value['rows']

    def has_number_context(self, chat, user):
        return (str(chat), str(user)) in self.selection

    def select_number(self, number, chat, user):
        rows = self.snapshot_rows(self.selection.get((str(chat), str(user))), chat, user)
        if rows is None: return {'text': '编号列表已过期，请发送 /docker，并在菜单中重新读取列表。'}
        if not rows: return {'text': '当前列表没有可选择的容器，请发送 /docker，并点击「容器列表」重新读取。'}
        index = int(number)-1
        if index < 0 or index >= len(rows): return {'text': f'编号超出范围，请输入 1–{len(rows)}；未提交更新。'}
        row = rows[index]
        return self.confirmation(chat, user, str(row.get('Names') or '').lstrip('/'), row.get('ID'), row.get('Image'))

    def containers(self, chat, user, page=0, select=False, snapshot=''):
        if not snapshot:
            snapshot = self.snapshot(chat, user, self.infra_factory().docker_inventory(LOCAL_DOCKER_HOST_ID).get('containers') or [])
        rows = self.snapshot_rows(snapshot, chat, user)
        if rows is None: return {'text': '编号列表已过期，请发送 /docker，并点击「容器列表」重新读取。'}
        with self.lock: self.selection[(str(chat), str(user))] = snapshot
        page = max(0, min(int(page), max(0, (len(rows)-1)//8)))
        part = rows[page*8:(page+1)*8]
        lines = [f'📦 本机容器 · 共 {len(rows)} 个 · 第 {page+1} 页']
        buttons = []
        for number, row in enumerate(part, page*8+1):
            name = str(row.get('Names') or row.get('Name') or '').lstrip('/')
            state = {'running': '运行中', 'exited': '已停止', 'paused': '已暂停', 'restarting': '重启中', 'created': '已创建', 'dead': '异常'}.get(row.get('State'), '状态未知')
            lines += [f'\n{number}. {name} · {state}', str(row.get('Image') or '')[:160]]
            if select and name:
                buttons.append([self.button(f'{number}. 更新 ' + name[:35], 'confirm', chat, user, name=name, container_id=row.get('ID'), image=row.get('Image'))])
        nav = []
        if page: nav.append(self.button('上一页', 'select' if select else 'list', chat, user, page=page-1, snapshot=snapshot))
        if (page+1)*8 < len(rows): nav.append(self.button('下一页', 'select' if select else 'list', chat, user, page=page+1, snapshot=snapshot))
        if nav: buttons.append(nav)
        buttons.append([self.button('返回菜单', 'menu', chat, user)])
        lines.append('\n输入编号（例如 3）选择更新；编号以最近显示的列表为准，10 分钟有效，更新前需确认。')
        return {'text': '\n'.join(lines) if rows else '没有读取到容器。', 'reply_markup': {'inline_keyboard': buttons}}

    def confirmation(self, chat, user, name, container_id='', image=''):
        rows = self.infra_factory().docker_inventory(LOCAL_DOCKER_HOST_ID).get('containers') or []
        row = next((r for r in rows if str(r.get('Names') or '').lstrip('/') == name), None)
        if not row: return {'text': '容器不存在，请重新读取容器列表。'}
        if container_id and container_id != row.get('ID'): return {'text': '容器已发生变化，请重新选择。'}
        if image and image != row.get('Image'): return {'text': '容器镜像已变化，请重新读取列表。'}
        if row.get('UpdateBlockedReason'): return {'text': '此容器暂不能更新：' + str(row['UpdateBlockedReason'])}
        image = str(row.get('Image') or '')
        confirmation_id = uuid.uuid4().hex
        return {'text': f'⬆️ 确认更新容器\n\n容器：{name}\n镜像：{image}\n服务器：本机 Docker\n\n将拉取该镜像并重建容器，服务可能短暂中断。保留原容器配置，失败时由现有更新流程尝试回滚。确认 10 分钟内有效。',
                'reply_markup': {'inline_keyboard': [[
                    self.button('确认更新', 'update', chat, user, name=name, container_id=row.get('ID'), image=image, confirmation_id=confirmation_id),
                    self.button('取消', 'cancel', chat, user, confirmation_id=confirmation_id)]]}}

    def tasks(self, chat, user):
        rows = self.infra_factory().operations.list(limit=8)
        labels = {'queued': '排队中', 'running': '执行中', 'success': '成功', 'failed': '失败'}
        lines = ['📋 最近 Docker 操作']
        for row in rows[:8]:
            lines += ['\n' + str(row.get('target') or ''), labels.get(row.get('status'), '未知') + ' · ' + str((row.get('progress') or {}).get('step') or row.get('description') or '')[:120]]
        return {'text': '\n'.join(lines) if rows else '暂无 Docker 操作记录。', 'reply_markup': {'inline_keyboard': [[self.button('刷新记录', 'tasks', chat, user), self.button('返回菜单', 'menu', chat, user)]]}}

    def dispatch(self, cmd, args, chat, user, token):
        if not self.authorized(chat, user, token): return 'Docker 管理仅允许已配置的管理员私聊使用，请检查 Telegram 管理员 Chat ID。'
        if args.strip().isascii() and args.strip().isdigit():
            return self.select_number(args.strip(), chat, user)
        return self.menu(chat, user)

    def check(self, chat, user, token, message_id=0):
        try:
            payload = self.infra_factory().check_image_updates(LOCAL_DOCKER_HOST_ID, force=True)
            updates = payload.get('updates') or {}
            available = sorted([(n,r) for n,r in updates.items() if r.get('status') == 'update'], key=lambda pair: pair[0].casefold())
            inventory = self.infra_factory().docker_inventory(LOCAL_DOCKER_HOST_ID).get('containers') or []
            names = {name for name, _ in available}
            snapshot = self.snapshot(chat, user, [r for r in inventory if str(r.get('Names') or '').lstrip('/') in names])
            rows = self.snapshot_rows(snapshot, chat, user) or []
            unknown = sum(r.get('status') in {'unknown', 'unsupported'} for r in updates.values())
            lines = [f'🔎 检查完成：{len(available)} 个容器有更新', f'{unknown} 个未确认或不支持检测（不代表已是最新）。']
            lines += [f"{number}. {row['Names']}" for number, row in enumerate(rows[:30], 1)]
            if len(rows)>30: lines.append('更多容器请点击「选择容器更新」翻页查看。')
            if rows: lines.append('\n输入编号选择更新（例如 1）；编号以本列表为准，更新前需确认。')
            reply = {'text': '\n'.join(lines), 'reply_markup': {'inline_keyboard': [[self.button('选择容器更新', 'select', chat, user, snapshot=snapshot), self.button('返回菜单', 'menu', chat, user)]]}}
        except Exception:
            reply = {'text': '检查更新失败，请查看 Docker 管理运行日志；未执行容器更新。'}
        self.deliver(reply, chat, token, message_id)

    def deliver(self, reply, chat, token, message_id=0):
        if not self.authorized(chat, chat, token): return
        try:
            if message_id:
                try:
                    self.service.sender.edit_message_text(token=token, chat_id=chat, message_id=message_id, text=reply['text'], reply_markup=reply.get('reply_markup'))
                except Exception:
                    self.service._send_command_reply(token=token, chat_id=chat, reply=reply)
            else: self.service._send_command_reply(token=token, chat_id=chat, reply=reply)
        except Exception:
            self.service._log_project_event(level='warning', module='infra', action='telegram_docker_delivery_failed', message='Docker 操作消息发送失败，可在网页查看任务记录。')

    def callback(self, callback, token):
        chat = str(((callback.get('message') or {}).get('chat') or {}).get('id') or '')
        user = str((callback.get('from') or {}).get('id') or '')
        cid = str(callback.get('id') or '')
        mid = int((callback.get('message') or {}).get('message_id') or 0)
        def answer(text):
            def acknowledge():
                try: self.service.sender.answer_callback_query(token=token, callback_query_id=cid, text=text)
                except Exception:
                    self.service._log_project_event(level='warning', module='infra', action='telegram_docker_ack_failed', message='按钮响应提示发送失败，继续处理已授权操作。')
            threading.Thread(target=acknowledge, daemon=True).start()
        if not self.authorized(chat, user, token): answer('仅管理员私聊可操作'); return
        key = str(callback.get('data') or '').partition(':')[2]
        with self.lock:
            action = dict(kind=key, chat=chat, user=user, at=time.time()) if key in {'menu', 'list', 'select', 'check', 'tasks'} else self.actions.get(key)
            if not action or action['chat'] != chat or action['user'] != user or time.time()-action['at']>600:
                answer('按钮已过期，请发送 /docker')
                reply = self.menu(chat, user)
                reply['text'] = '旧按钮已过期，已为你打开新菜单。\n\n' + reply['text']
                self.deliver(reply, chat, token)
                return
            self.actions.pop(key, None)  # consume before any asynchronous work
            confirmation_id = action.get('confirmation_id')
            if confirmation_id:
                self.actions = {k: v for k, v in self.actions.items() if v.get('confirmation_id') != confirmation_id}
        answer('已取消' if action['kind']=='cancel' else '已收到')
        def work():
            try:
                if not self.authorized(chat, user, token): return
                kind = action['kind']
                if kind in {'menu', 'cancel'}: reply = self.menu(chat, user)
                elif kind in {'list', 'select'}: reply = self.containers(chat, user, action.get('page', 0), kind=='select', action.get('snapshot', ''))
                elif kind == 'confirm': reply = self.confirmation(chat, user, action['name'], action.get('container_id'), action.get('image'))
                elif kind == 'tasks': reply = self.tasks(chat, user)
                elif kind == 'check':
                    self.deliver({'text': '正在检查镜像更新…'}, chat, token, mid)
                    self.check(chat, user, token, mid); return
                elif kind == 'update':
                    rows = self.infra_factory().docker_inventory(LOCAL_DOCKER_HOST_ID).get('containers') or []
                    row = next((r for r in rows if r.get('ID') == action['container_id'] and str(r.get('Names') or '').lstrip('/') == action['name']), None)
                    if not row or row.get('Image') != action['image']: reply = {'text': '容器或镜像已改变，未提交更新，请重新选择。'}
                    else:
                        op = self.infra_factory().submit_container_update(LOCAL_DOCKER_HOST_ID, action['name'], action['image'], expected_container_id=action['container_id'])
                        self.deliver({'text': f"更新已提交：{action['name']}\n任务：{op['id']}\n网页 Docker 操作记录可查看同一任务。"}, chat, token, mid)
                        self.monitor(op['id'], chat, user, token, mid); return
                else: return
            except InfraError as err:
                hints = {'container_changed': '容器或镜像已改变，请重新选择并确认。',
                         'update_already_pending': '该容器已有更新任务，请查看操作记录并等待完成。',
                         'container_update_protected': '此容器受保护，不能通过机器人更新。'}
                reply = {'text': hints.get(err.code, 'Docker 操作未完成，请查看网页端操作记录。')}
            except Exception:
                reply = {'text': 'Docker 操作未完成，请查看网页端操作记录。不要重复提交更新，先确认任务状态。'}
            self.deliver(reply, chat, token, mid)
        threading.Thread(target=work, daemon=True).start()

    def monitor(self, operation_id, chat, user, token, mid):
        last = ''
        for _ in range(720):
            if self.service._stop_event.wait(5): return
            row = next((r for r in self.infra_factory().operations.list(limit=300) if r.get('id') == operation_id), None)
            if not row: continue
            state = row.get('status')
            labels = {'queued': '排队中', 'running': '执行中', 'success': '更新成功', 'failed': '更新失败'}
            text = f"{row.get('target')} · {labels.get(state, '未知')}\n" + str((row.get('progress') or {}).get('step') or '')
            if state == 'failed': text += '\n请查看网页端任务日志，确认回滚结果后再重试。'
            if text != last:
                self.deliver({'text': text, 'reply_markup': {'inline_keyboard': [[self.button('操作记录', 'tasks', chat, user)]]}}, chat, token, mid)
                last = text
            if state in {'success', 'failed'}:
                # A new message triggers the channel's completion notification.
                self.deliver({'text': text, 'reply_markup': {'inline_keyboard': [[self.button('操作记录', 'tasks', chat, user)]]}}, chat, token)
                return
        self.deliver({'text': '更新仍在后台处理，未判定为失败。请通过 /docker 菜单的「操作记录」或网页查看任务进度。'}, chat, token, mid)
