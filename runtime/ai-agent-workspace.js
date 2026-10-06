/* Text-only task rendering. All approvals are owner-bound and consumed on the server. */
(() => {
  const $ = id => document.getElementById(id);
  let taskId = '', busy = false, pollTimer, waiting = false;
  const names = {list_docker_containers:'查询 Docker 容器',query_docker_resources:'采集容器 CPU 与内存',search_media:'识别影视作品',query_library_exists:'查询媒体库',query_library_directory:'查询媒体目录',query_media_detail:'读取影视详情',query_playback_history:'分析播放历史',query_missing_episodes:'核对缺集',search_hdhive_resource:'搜索影巢资源',moviepilot_search:'MoviePilot 搜索',moviepilot_capabilities:'检查 MoviePilot 工具',moviepilot_subscriptions:'查询订阅',moviepilot_tasks:'查询下载任务',diagnose_network:'检查网络连通性',list_server_tasks:'读取 Emby 任务状态',list_media_libraries:'读取媒体库列表',request_execution_confirmation:'等待操作确认',confirmed_operation:'执行已确认操作',unavailable_tool:'校验工具权限'};
  const statuses = {running:'正在执行',cancelling:'正在停止后续步骤',cancelled:'已停止',completed:'已完成',failed:'执行失败',limited:'达到执行上限，尚未全部完成',waiting_confirmation:'等待你确认操作',expired:'确认已过期'};
  const stepStates = {error:'返回错误',returned:'已返回',waiting_confirmation:'待确认'};
  function controls() {
    $('ai-agent-run').disabled = busy || waiting;
    $('ai-agent-question').disabled = busy || waiting;
    $('ai-agent-stop').disabled = !(busy || waiting) || !taskId;
  }
  async function api(path,body) { return inviteApiFetch('/api/ai/agent/'+path,body ? {method:'POST',body:JSON.stringify(body)} : {}); }
  function render(task) {
    $('ai-agent-status').textContent = (statuses[task.status] || task.status) + (task.progress ? ' · '+task.progress : '');
    $('ai-agent-steps').replaceChildren();
    for (const row of task.steps || []) {
      const li = document.createElement('li');
      li.textContent = `${names[row.tool] || row.tool} · ${stepStates[row.status] || row.status} · ${row.elapsedMs} ms`;
      $('ai-agent-steps').append(li);
    }
    $('ai-agent-answer').textContent = task.text || '';
    busy = ['running','cancelling'].includes(task.status);
    waiting = task.status === 'waiting_confirmation';
    $('ai-agent-approval').hidden = !waiting;
    $('ai-agent-approve').disabled = !waiting;
    $('ai-agent-approval-title').textContent = task.approval?.label || '';
    $('ai-agent-approval-summary').textContent = task.approval?.summary || '';
    controls();
  }
  async function history() {
    const result = await api('task');
    if (!result.ok) throw Error(result.error || '读取任务失败');
    const tasks = result.tasks || [];
    $('ai-agent-history').replaceChildren();
    for (const task of tasks.slice().reverse()) {
      const button = document.createElement('button'); button.type = 'button'; button.className = 'ghost-btn';
      button.textContent = `${statuses[task.status] || task.status} · ${task.question || '任务'}`;
      button.disabled = busy || waiting;
      button.addEventListener('click',() => {if(busy || waiting)return;clearTimeout(pollTimer);taskId=task.id;render(task);if(busy || waiting)poll();});
      $('ai-agent-history').append(button);
    }
    return tasks;
  }
  async function poll() {
    clearTimeout(pollTimer);
    try {
      const result = await api('task?id='+encodeURIComponent(taskId));
      if (!result.ok) {busy=false;waiting=false;controls();$('ai-agent-approval').hidden=true;$('ai-agent-status').textContent=result.error || '任务已失效，请重新提交';return;}
      render(result.task);
      if (busy || waiting) pollTimer=setTimeout(poll,1500); else await history();
    } catch(error) {
      if ([401,403,404].includes(error.status)) {busy=false;waiting=false;controls();$('ai-agent-approval').hidden=true;$('ai-agent-status').textContent='会话或任务已失效，请重新登录或提交任务';return;}
      $('ai-agent-status').textContent='状态读取失败，任务可能仍在运行：'+error.message;
      pollTimer=setTimeout(poll,5000);
    }
  }
  $('ai-agent-run').addEventListener('click',async() => {
    const question=$('ai-agent-question').value.trim();if(!question || busy || waiting)return;
    busy=true;taskId='';clearTimeout(pollTimer);controls();$('ai-agent-answer').textContent='';$('ai-agent-steps').replaceChildren();$('ai-agent-status').textContent='正在提交任务…';
    try {
      const result=await api('start',{question});if(!result.ok)throw Error(result.error || '任务启动失败');
      taskId=result.task.id;render(result.task);await poll();
    } catch(error) {busy=false;controls();$('ai-agent-status').textContent=error.message;}
  });
  $('ai-agent-stop').addEventListener('click',async() => {
    if(!taskId)return;
    try {const result=await api('cancel',{id:taskId});if(!result.ok)throw Error(result.error || '停止失败');render(result.task);await poll();}
    catch(error) {$('ai-agent-status').textContent='停止请求失败：'+error.message;}
  });
  $('ai-agent-approve').addEventListener('click',async() => {
    if(!taskId || !waiting)return;
    $('ai-agent-approve').disabled=true;
    try {const result=await api('confirm',{id:taskId});if(!result.ok)throw Error(result.error || '确认失败');render(result.task);await poll();}
    catch(error) {$('ai-agent-status').textContent=error.message;await poll();}
  });
  for (const button of document.querySelectorAll('[data-agent-example]')) {
    button.addEventListener('click',() => {if(!busy && !waiting){$('ai-agent-question').value=button.dataset.agentExample;$('ai-agent-question').focus();}});
  }
  // Refreshing the page recovers existing work; it never starts another model call.
  let restoring = false;
  async function restore() {
    if (restoring || busy || waiting) return;
    if (typeof isAdminReady === 'function' && !isAdminReady()) return;
    restoring = true;
    try {
      const tasks = await history();
      if (busy || waiting) return;
      const task = tasks.find(t=>['running','cancelling','waiting_confirmation'].includes(t.status)) || (!taskId && tasks[tasks.length-1]);
      if (task) {taskId=task.id;render(task);if(busy || waiting)poll();}
    } catch (_) { /* Authentication-ready or the next view entry retries this read. */ }
    finally {restoring=false;}
  }
  window.addEventListener('vistamirror:auth-ready', restore);
  document.addEventListener('adaptive:viewchange', restore);
  window.addEventListener('vistamirror:auth-lock', () => {
    clearTimeout(pollTimer);taskId='';busy=false;waiting=false;controls();
    $('ai-agent-approval').hidden=true;$('ai-agent-answer').textContent='';
    $('ai-agent-steps').replaceChildren();$('ai-agent-history').replaceChildren();
    $('ai-agent-status').textContent='请登录后查看任务';
  });
  restore();
})();
