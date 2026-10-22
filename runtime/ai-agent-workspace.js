/* Text-only task rendering. All approvals are owner-bound and consumed on the server. */
(() => {
  const $ = id => document.getElementById(id);
  let taskId = '', busy = false, pollTimer, waiting = false, currentQuestion = '';
  let recentTasks = [], lastStatus = '', authGeneration=0;
  let conversationId = '';
  try { conversationId=sessionStorage.getItem('vmAgentConversation') || ''; } catch (_) {}
  function selectConversation(id) {conversationId=id;try{sessionStorage.setItem('vmAgentConversation',id);}catch(_){} }
  const panel = $('ai-assistant-panel'), launcher = $('ai-assistant-launcher');
  const pet = $('ai-assistant'), positionKey = 'vmAssistantPosition';
  let drag = null, suppressClick = false, savedPosition = null, dockTimer, petHovered = false;
  function petSize() {
    const rect=launcher.getBoundingClientRect();
    return {width:rect.width || (window.innerWidth<=600?66:76),height:rect.height || (window.innerWidth<=600?82:94)};
  }
  function revealPet() {clearTimeout(dockTimer);pet.dataset.docked='false';}
  function scheduleDock() {
    clearTimeout(dockTimer);
    if(!panel.hidden || pet.hidden || drag || busy || waiting || petHovered)return;
    dockTimer=setTimeout(()=>{
      if(!panel.hidden || pet.hidden || drag || busy || waiting || petHovered)return;
      const rect=launcher.getBoundingClientRect(),size=petSize();
      positionPet(window.innerWidth-size.width,savedPosition?.y ?? rect.top);
      pet.dataset.docked='true';savePosition();
    },4000);
  }
  function positionPet(x,y) {
    const rect=launcher.getBoundingClientRect();
    const left=Math.max(0,Math.min(x,window.innerWidth-(rect.width || (window.innerWidth<=600?66:76))));
    const top=Math.max(0,Math.min(y,window.innerHeight-(rect.height || (window.innerWidth<=600?82:94))));
    Object.assign(pet.style,{left:left+'px',top:top+'px',right:'auto',bottom:'auto'});
    savedPosition={x:left,y:top};
  }
  function savePosition() {try{localStorage.setItem(positionKey,JSON.stringify(savedPosition));}catch(_){} }
  try {
    const stored=JSON.parse(localStorage.getItem(positionKey));
    if(stored && Number.isFinite(stored.x) && Number.isFinite(stored.y))positionPet(stored.x,stored.y);
  } catch(_){}
  launcher.addEventListener('pointerdown',event=>{
    if(event.button!==0 || !event.isPrimary)return;
    revealPet();
    const rect=launcher.getBoundingClientRect();
    drag={id:event.pointerId,x:event.clientX,y:event.clientY,left:rect.left,top:rect.top,moved:false};
    launcher.setPointerCapture(event.pointerId);
  });
  launcher.addEventListener('pointermove',event=>{
    if(!drag || drag.id!==event.pointerId)return;
    const dx=event.clientX-drag.x,dy=event.clientY-drag.y;
    if(!drag.moved && Math.hypot(dx,dy)<6)return;
    drag.moved=true;launcher.dataset.dragging='true';
    positionPet(drag.left+dx,drag.top+dy);
  });
  function finishDrag(event) {
    if(!drag || drag.id!==event.pointerId)return;
    if(drag.moved){suppressClick=true;savePosition();setTimeout(()=>{suppressClick=false;},0);}
    drag=null;delete launcher.dataset.dragging;
    if(launcher.hasPointerCapture(event.pointerId))launcher.releasePointerCapture(event.pointerId);
    scheduleDock();
  }
  launcher.addEventListener('pointerup',finishDrag);
  launcher.addEventListener('pointercancel',finishDrag);
  launcher.addEventListener('lostpointercapture',finishDrag);
  launcher.addEventListener('pointerenter',()=>{petHovered=true;revealPet();});
  launcher.addEventListener('pointerleave',()=>{petHovered=false;scheduleDock();});
  launcher.addEventListener('focus',revealPet);
  launcher.addEventListener('blur',scheduleDock);
  window.addEventListener('resize',()=>{if(savedPosition && panel.hidden){positionPet(pet.dataset.docked==='true'?window.innerWidth-petSize().width:savedPosition.x,savedPosition.y);savePosition();}});
  function available() { return typeof isAdminReady !== 'function' || isAdminReady(); }
  function visibility(open) {
    revealPet();
    panel.hidden = !open; launcher.hidden=open; launcher.setAttribute('aria-expanded',String(open));
    launcher.setAttribute('aria-label',open?'收起智能助手':'打开智能助手');
    if(open) {$('ai-assistant-badge').hidden=true;restore();if(!busy && !waiting)$('ai-agent-question').focus();}
    else {if(savedPosition)positionPet(savedPosition.x,savedPosition.y);launcher.focus();petHovered=false;scheduleDock();}
  }
  function scrollChat(force=false) {
    const chat=$('ai-assistant-chat');
    if(force || chat.scrollHeight-chat.scrollTop-chat.clientHeight<100) chat.scrollTop=chat.scrollHeight;
  }
  // Build formatting with text nodes only; model output is never interpreted as HTML.
  function replyText(node,text) {
    const value=String(text || '');node.replaceChildren();
    const pattern=/```(?:[\w+-]+\n)?([\s\S]*?)```|\*\*([^\n]+?)\*\*|`([^`\n]+)`/g;
    let offset=0,match;
    const append=(tag,content,className='')=>{const part=document.createElement(tag);part.textContent=content;part.className=className;node.append(part);};
    while((match=pattern.exec(value))) {
      if(match.index>offset)append('span',value.slice(offset,match.index));
      if(match[1]!==undefined)append('pre',match[1],'pet-code');
      else if(match[2]!==undefined)append('strong',match[2]);
      else append('code',match[3]);
      offset=pattern.lastIndex;
    }
    if(offset<value.length)append('span',value.slice(offset));
  }
  function renderPast() {
    const past=$('ai-assistant-past');past.replaceChildren();
    for(const task of recentTasks.filter(t=>t.id!==taskId && (t.conversationId || '')===conversationId)) {
      const user=document.createElement('div');user.className='pet-message pet-user';user.textContent=task.question || '任务';
      const reply=document.createElement('div');reply.className='pet-message pet-reply';replyText(reply,task.text || statuses[task.status] || '正在执行');
      past.append(user,reply);
    }
  }
  launcher.addEventListener('click',()=>{if(!suppressClick)visibility(panel.hidden);});
  $('ai-assistant-close').addEventListener('click',()=>visibility(false));
  panel.addEventListener('keydown',event=>{if(event.key==='Escape'){event.preventDefault();visibility(false);}});
  $('ai-agent-question').addEventListener('keydown',event=>{if(event.key==='Enter'&&!event.shiftKey&&!event.isComposing){event.preventDefault();$('ai-agent-run').click();}});
  const names = {list_docker_containers:'查询 Docker 容器',query_docker_resources:'采集容器 CPU 与内存',search_media:'识别影视作品',query_library_exists:'查询媒体库',query_library_directory:'查询媒体目录',query_media_detail:'读取影视详情',query_playback_history:'分析播放历史',query_missing_episodes:'核对缺集',search_hdhive_resource:'搜索影巢资源',moviepilot_search:'MoviePilot 搜索',moviepilot_capabilities:'检查 MoviePilot 工具',moviepilot_subscriptions:'查询订阅',moviepilot_tasks:'查询下载任务',diagnose_network:'检查网络连通性',list_server_tasks:'读取 Emby 任务状态',list_media_libraries:'读取媒体库列表',request_execution_confirmation:'等待操作确认',confirmed_operation:'执行已确认操作',unavailable_tool:'校验工具权限'};
  const statuses = {running:'正在执行',cancelling:'正在停止后续步骤',cancelled:'已停止',completed:'已完成',failed:'执行失败',limited:'达到执行上限，尚未全部完成',waiting_confirmation:'等待你确认操作',expired:'确认已过期'};
  const stepStates = {error:'返回错误',returned:'已返回',waiting_confirmation:'待确认'};
  function controls() {
    $('ai-agent-run').disabled = busy || waiting || !available();
    $('ai-agent-question').disabled = !available();
    $('ai-agent-question').placeholder = waiting?'请先确认或停止当前操作…':busy?'任务执行中，可以先输入下一条消息…':'询问小镜，或交给我一个任务…';
    $('ai-agent-stop').hidden=!(busy || waiting);
    $('ai-assistant-new').disabled=busy || waiting;
    $('ai-assistant-header-status').textContent=waiting?'等待确认':busy?'思考与执行中':'随时待命';
    $('ai-agent-stop').disabled = !(busy || waiting) || !taskId;
  }
  async function api(path,body) {
    const generation=authGeneration;
    const result=await inviteApiFetch('/api/ai/agent/'+path,body ? {method:'POST',body:JSON.stringify(body)} : {});
    if(generation!==authGeneration || !available()) {const error=Error('登录会话已变更');error.status=401;throw error;}
    return result;
  }
  function render(task) {
    const chat=$('ai-assistant-chat'), follow=chat.scrollHeight-chat.scrollTop-chat.clientHeight<100;
    currentQuestion=task.question || currentQuestion;
    $('ai-agent-current').hidden=false;
    $('ai-agent-user-question').textContent=currentQuestion;
    $('ai-agent-trace').hidden=!(task.steps || []).length;
    $('ai-agent-status').textContent = (statuses[task.status] || task.status) + (task.progress ? ' · '+task.progress : '');
    $('ai-agent-steps').replaceChildren();
    for (const row of task.steps || []) {
      const li = document.createElement('li');
      li.textContent = `${names[row.tool] || row.tool} · ${stepStates[row.status] || row.status} · ${row.elapsedMs} ms`;
      $('ai-agent-steps').append(li);
    }
    replyText($('ai-agent-answer'),task.text || '');
    const steps=task.steps || [];
    $('ai-agent-summary').hidden=!steps.length;
    $('ai-agent-summary').textContent=`${statuses[task.status] || task.status} · 调用了 ${steps.length} 次工具`;
    busy = ['running','cancelling'].includes(task.status);
    waiting = task.status === 'waiting_confirmation';
    $('ai-agent-approval').hidden = !waiting;
    $('ai-agent-approve').disabled = !waiting;
    $('ai-agent-approval-title').textContent = task.approval?.label || '';
    $('ai-agent-approval-summary').textContent = task.approval?.summary || '';
    controls();
    $('ai-assistant').dataset.state=waiting?'waiting':busy?'busy':'idle';
    $('ai-assistant').dataset.mood=task.status;
    if(busy || waiting)revealPet();else scheduleDock();
    if(panel.hidden && task.status!==lastStatus && !busy) {
      $('ai-assistant-badge').hidden=false;$('ai-assistant-badge').textContent=waiting?'!':'✓';
    }
    if(panel.hidden && busy) {$('ai-assistant-badge').hidden=false;$('ai-assistant-badge').textContent='…';}
    lastStatus=task.status;
    if(follow)scrollChat(true);
  }
  async function history() {
    const result = await api('task');
    if (!result.ok) throw Error(result.error || '读取任务失败');
    const tasks = result.tasks || [];
    recentTasks=tasks;renderPast();
    $('ai-assistant-welcome').hidden=tasks.some(t=>(t.conversationId || '')===conversationId);
    $('ai-agent-history').replaceChildren();
    for (const task of tasks.slice().reverse()) {
      const button = document.createElement('button'); button.type = 'button'; button.className = 'ghost-btn';
      button.textContent = `${statuses[task.status] || task.status} · ${task.question || '任务'}`;
      button.disabled = busy || waiting;
      button.addEventListener('click',() => {if(busy || waiting)return;clearTimeout(pollTimer);selectConversation(task.conversationId || '');taskId=task.id;$('ai-assistant-history-panel').hidden=true;$('ai-assistant-history-toggle').setAttribute('aria-expanded','false');$('ai-assistant-welcome').hidden=true;renderPast();render(task);scrollChat(true);if(busy || waiting)poll();});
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
    const question=$('ai-agent-question').value.trim();if(!question || busy || waiting || !available())return;
    currentQuestion=question;$('ai-agent-current').hidden=false;$('ai-agent-user-question').textContent=question;
    $('ai-assistant-welcome').hidden=true;$('ai-assistant-shortcuts').hidden=true;$('ai-assistant-shortcuts-toggle').setAttribute('aria-expanded','false');
    busy=true;$('ai-assistant').dataset.state='busy';$('ai-assistant').dataset.mood='running';taskId='';renderPast();scrollChat(true);clearTimeout(pollTimer);controls();$('ai-agent-answer').textContent='';$('ai-agent-summary').hidden=true;$('ai-agent-trace').hidden=true;$('ai-agent-approval').hidden=true;$('ai-agent-steps').replaceChildren();$('ai-agent-status').textContent='正在提交任务…';
    try {
      const result=await api('start',{question,conversationId});if(!result.ok)throw Error(result.error || '任务启动失败');
      taskId=result.task.id;$('ai-agent-question').value='';render(result.task);await poll();
    } catch(error) {busy=false;$('ai-assistant').dataset.state='idle';$('ai-assistant').dataset.mood='failed';controls();$('ai-agent-status').textContent='发送失败';$('ai-agent-answer').textContent=error.message;}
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
  $('ai-assistant-history-toggle').addEventListener('click',()=>{
    const historyPanel=$('ai-assistant-history-panel');historyPanel.hidden=!historyPanel.hidden;
    $('ai-assistant-history-toggle').setAttribute('aria-expanded',String(!historyPanel.hidden));
    if(!historyPanel.hidden)history().catch(error=>{$('ai-agent-status').textContent=error.message;});
  });
  $('ai-assistant-expand').addEventListener('click',()=>{
    const expanded=panel.dataset.expanded!=='true';panel.dataset.expanded=String(expanded);
    $('ai-assistant-expand').setAttribute('aria-pressed',String(expanded));
    $('ai-assistant-expand').setAttribute('aria-label',expanded?'退出全屏':'全屏显示');
    $('ai-assistant-expand').title=expanded?'退出全屏':'全屏显示';
  });
  $('ai-assistant-shortcuts-toggle').addEventListener('click',()=>{
    const shortcuts=$('ai-assistant-shortcuts');shortcuts.hidden=!shortcuts.hidden;
    $('ai-assistant-shortcuts-toggle').setAttribute('aria-expanded',String(!shortcuts.hidden));
  });
  $('ai-assistant-new').addEventListener('click',()=>{
    if(busy || waiting)return;
    // A separate server-side context, not just a visually empty chat.
    selectConversation('chat_'+Date.now().toString(36)+'_'+Math.random().toString(36).slice(2,10));
    clearTimeout(pollTimer);taskId='';currentQuestion='';lastStatus='';
    $('ai-assistant-past').replaceChildren();$('ai-agent-current').hidden=true;
    $('ai-assistant-welcome').hidden=false;$('ai-agent-question').value='';
    $('ai-assistant-history-panel').hidden=true;$('ai-assistant-history-toggle').setAttribute('aria-expanded','false');
    $('ai-agent-status').textContent='新会话 · 使用已保存的模型配置';controls();$('ai-agent-question').focus();
  });
  $('ai-agent-question').addEventListener('input',()=>{
    const input=$('ai-agent-question');input.style.height='auto';input.style.height=Math.min(108,input.scrollHeight)+'px';
  });
  const mascot=document.querySelector('.pet-mascot');
  if(mascot){
    const avatar=mascot.cloneNode(true);
    for(const gradient of avatar.querySelectorAll('[id]')) {
      const original=gradient.id;gradient.id=original+'-avatar';
      for(const node of avatar.querySelectorAll('[fill],[stroke]')) {
        for(const attribute of ['fill','stroke'])if(node.getAttribute(attribute)==='url(#'+original+')')node.setAttribute(attribute,'url(#'+gradient.id+')');
      }
    }
    $('ai-assistant-header-status').parentElement?.previousElementSibling?.append(avatar);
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
      const task = tasks.find(t=>['running','cancelling','waiting_confirmation'].includes(t.status)) || (!taskId && tasks.filter(t=>(t.conversationId || '')===conversationId).slice(-1)[0]);
      if (task) {selectConversation(task.conversationId || '');taskId=task.id;$('ai-assistant-history-panel').hidden=true;$('ai-assistant-history-toggle').setAttribute('aria-expanded','false');$('ai-assistant-welcome').hidden=true;renderPast();render(task);scrollChat(true);if(busy || waiting)poll();}
    } catch (_) { /* Authentication-ready or the next view entry retries this read. */ }
    finally {restoring=false;}
  }
  window.addEventListener('vistamirror:auth-ready',()=>{$('ai-assistant').hidden=!available();controls();restore();scheduleDock();});
  document.addEventListener('adaptive:viewchange', restore);
  window.addEventListener('vistamirror:auth-lock', () => {
    authGeneration++;clearTimeout(pollTimer);taskId='';busy=false;waiting=false;currentQuestion='';recentTasks=[];lastStatus='';
    revealPet();
    $('ai-assistant').dataset.state='idle';$('ai-assistant').dataset.mood='';selectConversation('');$('ai-assistant-history-panel').hidden=true;$('ai-assistant-shortcuts').hidden=true;launcher.hidden=false;
    $('ai-assistant').hidden=true;panel.hidden=true;launcher.setAttribute('aria-expanded','false');
    $('ai-assistant-past').replaceChildren();$('ai-agent-current').hidden=true;$('ai-agent-question').value='';controls();
    $('ai-agent-approval').hidden=true;$('ai-agent-answer').textContent='';
    $('ai-agent-steps').replaceChildren();$('ai-agent-history').replaceChildren();
    $('ai-agent-status').textContent='请登录后查看任务';
  });
  $('ai-assistant').hidden=!available();controls();restore();scheduleDock();
})();
