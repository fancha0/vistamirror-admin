/* 用户管理只展示现有资料；账号写入仍由原有业务入口完成。 */
(function (root) {
  'use strict';
  const text = value => String(value ?? '').trim();
  const esc = value => text(value).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const stamp = value => value && Number.isFinite(Date.parse(value)) ? Date.parse(value) : 0;
  function expiryDays(value, now = Date.now()) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(text(value))) return null;
    const [y,m,d] = value.split('-').map(Number), end = new Date(y,m-1,d), today = new Date(now);
    if (end.getFullYear() !== y || end.getMonth() !== m-1 || end.getDate() !== d) return null;
    return Math.round((Date.UTC(y,m-1,d)-Date.UTC(today.getFullYear(),today.getMonth(),today.getDate()))/86400000);
  }
  function permission(policy = {}) {
    const libraries = policy.EnableAllFolders === true ? '全部媒体库' : policy.EnableAllFolders === false && Array.isArray(policy.EnabledFolders) ? `可访问 ${new Set(policy.EnabledFolders.map(String)).size} 个库` : '库权限未读取';
    const download = policy.EnableContentDownloading === true ? '允许下载' : policy.EnableContentDownloading === false ? '不允许下载' : '下载权限未读取';
    const remote = policy.EnableRemoteAccess === true ? '允许远程' : policy.EnableRemoteAccess === false ? '仅本地访问' : '远程权限未读取';
    return {libraries,download,remote};
  }
  function buildRows(app = {}, now = Date.now()) {
    const sessions = Array.isArray(app.sessions) ? app.sessions : [], fresh = app.clientControlMeta?.sessionsOk === true;
    return (app.users || []).map(user => {
      const id = text(user.Id), policy = user.Policy || {}, renewal = app.renewals?.[id] || {}, expiry = text(renewal.expiry), days = expiryDays(expiry,now);
      const account = policy.IsDisabled === true ? 'disabled' : days !== null && days < 0 ? 'expired' : policy.IsDisabled === false ? 'normal' : 'unknown';
      const matching = sessions.filter(s => text(s.UserId) === id), playing = matching.filter(s => s.NowPlayingItem);
      const live = !fresh ? 'unknown' : playing.some(s => !s.PlayState?.IsPaused) ? 'playing' : playing.length ? 'paused' : matching.length ? 'session' : 'none';
      const rawLimit = policy.SimultaneousStreamLimit ?? policy.MaxActiveSessions;
      const limit = typeof rawLimit === 'number' && Number.isInteger(rawLimit) && rawLimit >= 0 ? rawLimit : null;
      return {id,key:id,name:text(user.Name)||'未命名用户',connectName:text(user.ConnectUserName),note:text(renewal.note),
        isAdmin:policy.IsAdministrator === true,roleKnown:typeof policy.IsAdministrator === 'boolean',
        isVip:/vip|高级|尊享|premium/i.test([renewal.plan,renewal.note].join(' ')) || /vip/i.test(text(user.ConnectUserName)),
        account,live,sessionCount:matching.length,permission:permission(policy),limit,
        concurrency:limit === null ? '未读取' : limit === 0 ? '不限' : `${limit} 路`,
        expiry,days,expiring:days !== null && days >= 0 && days <= 7,
        expiryLabel:!expiry?'长期有效':days === null?'日期无效':days < 0?`已过期 ${Math.abs(days)} 天`:days === 0?'今天到期':`剩余 ${days} 天`,
        login:text(user.LastLoginDate),activity:text(user.LastActivityDate)};
    });
  }
  function filterRows(rows, f = {}) {
    const keyword = text(f.search).toLocaleLowerCase();
    return rows.filter(r => (!keyword || [r.name,r.note,r.connectName,r.id].join(' ').toLocaleLowerCase().includes(keyword)) &&
      (!f.account || r.account === f.account) && (!f.role || (f.role === 'vip' ? r.isVip : f.role === 'admin' ? r.isAdmin : r.roleKnown && !r.isAdmin)) &&
      (!f.expiry || (f.expiry === 'permanent' ? !r.expiry : f.expiry === 'finite' ? r.days !== null : f.expiry === 'expiring' ? r.expiring : r.days !== null && r.days < 0)) &&
      (!f.live || r.live === f.live));
  }
  function sortRows(rows, order = 'recommend') {
    const name = (a,b) => a.name.localeCompare(b.name,'zh-CN',{numeric:true}) || a.id.localeCompare(b.id);
    return [...rows].sort((a,b) => {
      if (order === 'name') return name(a,b);
      if (order === 'expiry') return (a.days === null ? Infinity : a.days)-(b.days === null ? Infinity : b.days) || name(a,b);
      if (order === 'login' || order === 'activity') return stamp(b[order])-stamp(a[order]) || name(a,b);
      const rank = {normal:0,expired:1,disabled:2,unknown:3};
      if (order === 'status') return rank[a.account]-rank[b.account] || name(a,b);
      return Number(b.isAdmin)-Number(a.isAdmin) || Number(b.isVip)-Number(a.isVip) || rank[a.account]-rank[b.account] || stamp(b.login)-stamp(a.login) || name(a,b);
    });
  }
  function stats(rows) {
    return {all:rows.length,normal:rows.filter(r=>r.account === 'normal').length,vip:rows.filter(r=>r.isVip).length,
      playing:rows.filter(r=>r.live === 'playing').length,expiring:rows.filter(r=>r.expiring).length,
      expired:rows.filter(r=>r.account === 'expired').length,disabled:rows.filter(r=>r.account === 'disabled').length};
  }
  const time = value => stamp(value) ? new Date(value).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}) : '未记录';
  const accountText = {normal:'账号正常',expired:'已过期',disabled:'已禁用',unknown:'状态未读取'};
  const liveText = {playing:'播放中',paused:'已暂停',session:'有会话',none:'无播放',unknown:'播放状态未读取'};
  function rowHtml(r) {
    return `<article class="ucm-row" data-cc-key="${esc(r.id)}">
      <div class="ucm-identity"><span class="ucm-avatar" aria-hidden="true">${esc(Array.from(r.name)[0].toLocaleLowerCase())}</span><div class="ucm-name"><strong>${esc(r.name)}</strong><div class="ucm-tags"><span class="ucm-role ${r.isAdmin?'is-admin':''}">${r.isAdmin?'管理员':r.roleKnown?'普通用户':'角色未读取'}</span>${r.isVip?'<span class="ucm-role is-vip">VIP 会员</span>':''}</div><p title="${esc(r.note)}">${esc(r.note || '未填写备注')}</p></div></div>
      <div class="ucm-permission" data-label="访问权限"><strong>${esc(r.permission.libraries)}</strong><span>${esc(r.permission.download)} · ${esc(r.permission.remote)}</span><small>同时播放：${esc(r.concurrency)}</small></div>
      <div class="ucm-state" data-label="账号 / 播放"><span class="ucm-badge ${r.account}">${accountText[r.account]}</span><span class="ucm-live ${r.live}"><i aria-hidden="true"></i>${liveText[r.live]}${r.live !== 'none' && r.live !== 'unknown' && r.sessionCount > 1 ? ` · ${r.sessionCount} 个会话` : ''}</span></div>
      <div class="ucm-expiry ${r.expiring?'is-expiring':r.days !== null && r.days < 0?'is-expired':''}" data-label="本地有效期"><strong>${esc(r.expiryLabel)}</strong><span>${esc(r.expiry || '未设置到期日')}</span></div>
      <div class="ucm-activity" data-label="最近活动"><span>登录 ${time(r.login)}</span><small>活动 ${time(r.activity)}</small></div>
      <div class="ucm-actions"><button type="button" data-ucm-edit="${esc(r.id)}" aria-label="编辑用户 ${esc(r.name)}">编辑</button><button type="button" class="ucm-more" data-ucm-more="${esc(r.id)}" aria-label="${esc(r.name)} 的更多操作" aria-expanded="false" aria-controls="ucm-menu" aria-haspopup="menu">•••</button></div>
    </article>`;
  }
  const model = {expiryDays,permission,buildRows,filterRows,sortRows,stats,rowHtml};
  if (typeof module !== 'undefined' && module.exports) module.exports = model;
  if (typeof document === 'undefined') return;
  const $ = id => document.getElementById(id), host = $('user-workspace');
  if (!host) return;
  const state = {app:null,api:null,live:'',menu:null,busy:false};
  const refreshIcon = '<svg viewBox="0 0 24 24" fill="none" aria-hidden="true"><path d="M20 7v5h-5M20 12a8 8 0 1 0-2.3 5.7" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"/></svg>';
  host.innerHTML = `<div class="ucm-header page-toolbar" role="group" aria-label="用户管理操作"><div id="ucm-header-actions"></div></div>
    <div class="ucm-stats" id="ucm-stats" aria-label="点击统计筛选用户"></div>
    <section class="ucm-panel" aria-label="用户列表"><div class="ucm-toolbar">
      <label class="ucm-search"><span class="sr-only">搜索用户</span><input id="ucm-search" type="search" placeholder="搜索用户名、备注或账号编号"></label>
      <label><span class="sr-only">账号状态</span><select id="ucm-account"><option value="">全部状态</option><option value="normal">账号正常</option><option value="expired">已过期</option><option value="disabled">已禁用</option><option value="unknown">状态未读取</option></select></label>
      <label><span class="sr-only">用户角色</span><select id="ucm-role"><option value="">全部角色</option><option value="admin">管理员</option><option value="user">普通用户</option><option value="vip">VIP 会员</option></select></label>
      <label><span class="sr-only">有效期</span><select id="ucm-expiry"><option value="">全部有效期</option><option value="permanent">长期有效</option><option value="finite">有到期日</option><option value="expiring">7 天内到期</option><option value="expired">有效期已过</option></select></label>
      <label><span class="sr-only">排序方式</span><select id="ucm-sort"><option value="recommend">推荐排序</option><option value="expiry">到期时间优先</option><option value="activity">最近活动优先</option><option value="login">最近登录优先</option><option value="name">用户名排序</option><option value="status">账号状态排序</option></select></label>
      <button type="button" id="ucm-refresh">${refreshIcon}<span>刷新</span></button>
    </div><div class="ucm-list-caption"><span id="ucm-count" role="status" aria-live="polite"></span><div id="ucm-filters"></div><button type="button" id="ucm-reset" hidden>清除筛选</button></div>
    <div class="ucm-warning" id="ucm-warning" role="status" hidden></div>
    <div class="ucm-columns" aria-hidden="true"><span>用户资料</span><span>访问权限 / 并发</span><span>账号 / 播放</span><span>本地有效期</span><span>最近活动</span><span>操作</span></div>
    <div id="ucm-list"></div><p id="ucm-empty" class="ucm-empty" hidden></p>
    <footer class="ucm-foot">有效期为本地管理记录；账号开关、媒体库权限与并发限制来自媒体服务器。</footer></section>`;
  const actions = $('topbar-user-center-actions');
  if (actions) $('ucm-header-actions').append(actions);
  const menu = document.createElement('div');
  menu.id = 'ucm-menu'; menu.className = 'ucm-menu'; menu.hidden = true; menu.setAttribute('role','menu'); document.body.append(menu);
  const cache = new WeakMap();
  function update(node,html) {
    if (cache.get(node) === html) return;
    const template = document.createElement('template'); template.innerHTML = html;
    root.VMClientControl.reconcile(node,template.content); cache.set(node,html);
  }
  const filters = () => ({search:$('ucm-search').value,account:$('ucm-account').value,role:$('ucm-role').value,expiry:$('ucm-expiry').value,live:state.live});
  const statFilters = {all:{},normal:{account:'normal'},vip:{role:'vip'},playing:{live:'playing'},expiring:{expiry:'expiring'},expired:{account:'expired'},disabled:{account:'disabled'}};
  function closeMenu(restore = false) {
    if (!state.menu) return;
    const button = state.menu.button; button.setAttribute('aria-expanded','false'); state.menu = null; menu.hidden = true;
    if (restore && button.isConnected) button.focus();
  }
  function render(app,api) {
    state.app = app; state.api = api;
    const all = buildRows(app), f = filters(), selected = sortRows(filterRows(all,f),$('ucm-sort').value), counts = stats(all), ready = app.userCenterReady || all.length > 0;
    const labels = {all:'全部用户',normal:'账号正常',vip:'VIP 会员',playing:'正在播放',expiring:'7 天内到期',expired:'已过期',disabled:'已禁用'};
    update($('ucm-stats'),Object.entries(labels).map(([key,label]) => {
      const match = statFilters[key], active = !f.search && ['account','role','expiry','live'].every(k => (f[k]||'') === (match[k]||''));
      return `<button type="button" data-ucm-stat="${key}" class="ucm-stat ${key}" aria-pressed="${active}"><span>${label}</span><strong>${!ready || key === 'playing' && app.clientControlMeta?.sessionsOk !== true ? '—' : counts[key]}</strong></button>`;
    }).join(''));
    $('ucm-count').textContent = ready ? `显示 ${selected.length} / ${all.length} 位用户${app.userCenterLoading?' · 正在刷新…':''}` : app.userCenterLoading ? '正在读取用户资料…' : '等待同步用户资料';
    const labelsOf = [['account',$('ucm-account')],['role',$('ucm-role')],['expiry',$('ucm-expiry')]].filter(([,node])=>node.value).map(([key,node])=>[key,node.selectedOptions[0].textContent]);
    if (state.live) labelsOf.push(['live','正在播放']);
    update($('ucm-filters'),labelsOf.map(([key,label])=>`<button type="button" data-ucm-clear="${key}" aria-label="清除 ${esc(label)} 筛选">${esc(label)} ×</button>`).join(''));
    $('ucm-reset').hidden = !labelsOf.length && !f.search;
    const warnings = [];
    if (!app.config?.serverUrl || !app.config?.apiKey) warnings.push('请先连接媒体服务器');
    if (app.userCenterError) warnings.push(`读取失败：${app.userCenterError}${all.length?'，保留上次用户资料':''}`);
    if (app.clientControlMeta?.sessionsOk !== true) warnings.push('当前播放状态尚未读取或读取失败');
    $('ucm-warning').textContent = warnings.join('；'); $('ucm-warning').hidden = !warnings.length;
    update($('ucm-list'),selected.map(rowHtml).join(''));
    $('ucm-empty').hidden = Boolean(selected.length); $('ucm-empty').textContent = all.length ? '当前条件下没有用户，请调整筛选或清除条件。' : app.userCenterLoading || !ready && !app.userCenterError && app.config?.apiKey ? '正在读取用户资料…' : '暂无用户记录，连接媒体服务器后刷新。';
    const busy = state.busy || Boolean(app.userCenterLoading);
    $('ucm-refresh').disabled = busy; $('ucm-refresh').classList.toggle('is-loading',busy); $('ucm-refresh').setAttribute('aria-busy',String(busy));
    if (state.menu) {
      if (!state.menu.button.isConnected) closeMenu();
      else state.menu.button.setAttribute('aria-expanded','true');
    }
  }
  const rerender = () => state.app && render(state.app,state.api);
  function clear() { ['ucm-search','ucm-account','ucm-role','ucm-expiry'].forEach(id=>$(id).value=''); state.live=''; }
  ['ucm-account','ucm-role','ucm-expiry','ucm-sort'].forEach(id=>$(id).addEventListener('change',()=>{closeMenu();rerender();}));
  $('ucm-search').addEventListener('input',()=>{closeMenu();rerender();});
  $('ucm-reset').onclick = () => { clear(); closeMenu(); rerender(); };
  $('ucm-refresh').onclick = async () => {
    if (state.busy) return; state.busy = true; rerender();
    try { await state.api?.refresh(); } finally { state.busy = false; rerender(); }
  };
  host.addEventListener('click',event => {
    const stat = event.target.closest('[data-ucm-stat]');
    if (stat) { const active = stat.getAttribute('aria-pressed') === 'true'; clear(); if (!active) Object.entries(statFilters[stat.dataset.ucmStat]).forEach(([key,value])=>{if(key==='live')state.live=value;else $('ucm-'+key).value=value;}); closeMenu(); rerender(); }
    const chip = event.target.closest('[data-ucm-clear]');
    if (chip) { if(chip.dataset.ucmClear==='live')state.live='';else $('ucm-'+chip.dataset.ucmClear).value='';closeMenu();rerender(); }
    const edit = event.target.closest('[data-ucm-edit]'); if (edit) { closeMenu(); state.api?.edit(edit.dataset.ucmEdit); }
    const more = event.target.closest('[data-ucm-more]');
    if (more) {
      const same = state.menu?.button === more; closeMenu(); if (same) return;
      const row = buildRows(state.app).find(r=>r.id===more.dataset.ucmMore); if (!row) return;
      state.menu = {button:more,row}; more.setAttribute('aria-expanded','true');
      menu.innerHTML = `<p>${esc(row.name)}</p><button type="button" role="menuitem" data-ucm-action="history">查看播放历史</button><button type="button" role="menuitem" data-ucm-action="devices">查看设备明细</button><button type="button" role="menuitem" class="is-danger" data-ucm-action="remove">删除用户…</button>`;
      menu.hidden = false; const rect = more.getBoundingClientRect();
      menu.style.left = Math.max(8,Math.min(rect.right-menu.offsetWidth,innerWidth-menu.offsetWidth-8))+'px';
      menu.style.top = (rect.bottom+menu.offsetHeight+8>innerHeight ? Math.max(8,rect.top-menu.offsetHeight-4) : rect.bottom+4)+'px';
      menu.querySelector('button').focus();
    }
  });
  menu.addEventListener('click',event => {
    const action = event.target.closest('[data-ucm-action]'); if (!action || !state.menu) return;
    const {row} = state.menu; closeMenu(true); state.api?.[action.dataset.ucmAction]?.(row.id,row.name);
  });
  document.addEventListener('click',event=>{if(state.menu&&!menu.contains(event.target)&&!state.menu.button.contains(event.target))closeMenu();});
  document.addEventListener('keydown',event=>{
    if (!state.menu) return;
    if (event.key === 'Escape') { event.preventDefault(); closeMenu(true); }
    if (event.key === 'Tab') closeMenu(true);
    if (['ArrowDown','ArrowUp','Home','End'].includes(event.key) && menu.contains(document.activeElement)) {
      event.preventDefault(); const buttons = [...menu.querySelectorAll('button')], i = buttons.indexOf(document.activeElement);
      buttons[event.key === 'Home' ? 0 : event.key === 'End' ? buttons.length-1 : (i+(event.key === 'ArrowDown'?1:-1)+buttons.length)%buttons.length].focus();
    }
  });
  document.addEventListener('scroll',()=>closeMenu(),true); root.addEventListener('resize',()=>closeMenu());
  document.addEventListener('adaptive:viewchange',()=>closeMenu());
  root.VMUserCenter = {...model,render};
})(typeof window !== 'undefined' ? window : globalThis);
