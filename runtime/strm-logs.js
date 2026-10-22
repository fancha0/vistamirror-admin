/* STRM log console: bounded polling, literal text rendering, no playback secrets. */
(function (root) {
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  function levelOf(event) {
    if (event.level === 'error' || /_failed$/.test(event.action || '')) return 'error';
    return event.level === 'warning' ? 'warning' : 'info';
  }
  const actionLabels = {
    config_saved:'保存配置',config_unlocked:'解锁配置',file:'文件处理',scan:'扫描目录',progress:'同步进度',
    resolve_start:'开始解析',resolve_cache:'命中缓存',resolve_done:'解析完成',resolve_retry:'重新解析',resolve_verified:'读取校验通过',
    playback_redirect:'播放跳转',playback_failed:'播放失败',playback_read_failed:'视频读取失败',playback_test:'播放测试',
    sync_start:'开始同步',sync:'同步完成',sync_failed:'同步失败',sync_preview:'同步预览',
    scheduled_sync:'定时同步',scheduled_sync_failed:'定时同步失败',
    rewrite_start:'开始更新链接',rewrite_links:'更新链接',rewrite_failed:'更新链接失败',
    cleanup:'清理文件',cleanup_preview:'清理预览',cleanup_failed:'清理失败',
    emby_refresh:'刷新媒体库',emby_web_proxy_failed:'网页代理失败',entry_check:'入口检测',
    test_done:'测试完成',test_failed:'测试失败'
  };
  function actionOf(event) { return actionLabels[String(event.action || '').replace(/^strm115_/, '')] || '其他事件'; }
  function levelLabel(event) { return {info:'信息',warning:'警告',error:'错误'}[levelOf(event)]; }
  function timeOf(value) {
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? String(value || '—') : `${date.getMonth()+1}`.padStart(2,'0') + '-' + `${date.getDate()}`.padStart(2,'0') + ' ' + date.toLocaleTimeString('zh-CN', {hour12:false});
  }
  function detailOf(event) {
    const d = event.detail || {};
    const labels = {path:'路径',name:'文件',fileId:'文件编号',error:'原因',upstreamStatus:'上游状态',scanned:'扫描',videos:'视频',created:'新增',updated:'更新',unchanged:'未变化',missing:'文件不存在',failed:'失败',removed:'移除',remainingDirectories:'剩余目录',offset:'目录偏移',pages:'页数',elapsedMs:'耗时（毫秒）',readBytes:'读取字节',mode:'模式',cacheHit:'缓存命中',dryRun:'预览',complete:'本轮完成'};
    return Object.entries(labels).filter(([key]) => d[key] != null).map(([key,label]) => `${label}=${typeof d[key] === 'boolean' ? (d[key] ? '是' : '否') : String(key === 'mode' ? ({safe_incremental:'安全增量',full:'受控全量',quick_verify:'快速校验'}[d[key]] || d[key]) : d[key])}`).join(' · ');
  }
  function textOf(event) { return `${timeOf(event.time)} ${levelLabel(event)} [${actionOf(event)}] ${event.message || ''}${detailOf(event) ? ' · ' + detailOf(event) : ''}`.replace(/[\r\n]+/g,' '); }
  function categoryOf(event) {
    const action = String(event.action || '').replace(/^strm115_/, '');
    if (/^(resolve_|playback_|test_|emby_web_|entry_check)/.test(action)) return 'playback';
    if (/^(file|rewrite_|cleanup)/.test(action)) return 'file';
    if (/^(sync|scan|progress|scheduled_sync)/.test(action)) return 'sync';
    return 'other';
  }
  function newEventCount(previous, next) {
    const counts = new Map();
    previous.forEach(event => { const key = JSON.stringify(event); counts.set(key, (counts.get(key) || 0) + 1); });
    return next.reduce((total,event) => { const key = JSON.stringify(event), count = counts.get(key) || 0; if (count) { counts.set(key,count-1); return total; } return total+1; },0);
  }
  function filterEvents(events, level, keyword, category = 'all') {
    const needle = keyword.trim().toLocaleLowerCase();
    return events.filter(event => (category === 'all' || category === 'error' && levelOf(event) === 'error' || categoryOf(event) === category) && (level === 'all' || level === 'important' && (levelOf(event) !== 'info' || !['strm115_file','strm115_scan','strm115_progress'].includes(event.action)) || levelOf(event) === level) && (!needle || (textOf(event) + ' ' + (event.action || '')).toLocaleLowerCase().includes(needle)));
  }
  function create(fetchLogs, copyText) {
    const el = id => document.getElementById('strm115-log-' + id);
    const modal = el('modal'), list = el('list'), search = el('search'), level = el('level'), limit = el('limit'), follow = el('follow'), pause = el('pause'), wrap = el('wrap'), category = el('category'), newButton = el('new');
    let events = [], visible = [], timer = null, controller = null, serial = 0, active = false, paused = false, lastFingerprint = '', priorFocus, priorOverflow, unread = 0, hasSnapshot = false;
    const status = (message, failed = false) => { el('status').textContent = message; el('status').classList.toggle('is-error', failed); };
    const stop = () => { clearTimeout(timer); timer = null; serial++; if (controller) controller.abort(); controller = null; };
    const schedule = () => { clearTimeout(timer); if (active && !paused && !document.hidden) timer = setTimeout(() => refresh(), 2000); };
    function updateNewButton() { newButton.hidden = !unread; newButton.textContent = `新增 ${unread} 条 · 回到最新`; }
    function followLatest() { follow.checked = true; unread = 0; updateNewButton(); list.scrollTop = list.scrollHeight; }
    function render() {
      list.classList.toggle('is-wrapped', Boolean(wrap?.checked));
      const top = list.scrollTop, left = list.scrollLeft;
      visible = filterEvents(events, level.value, search.value, category.value);
      list.innerHTML = visible.length ? visible.map((event, index) => `<div class="strm115-terminal-row is-${levelOf(event)}"><span class="strm115-terminal-number">${index+1}</span><time title="${escape(event.time)}">${escape(timeOf(event.time))}</time><b>${levelLabel(event)}</b><span class="strm115-terminal-action" title="${escape(event.action || '')}">${escape(actionOf(event))}</span><span class="strm115-terminal-message">${escape(event.message || '')}${detailOf(event) ? '<span class="strm115-terminal-detail"> · ' + escape(detailOf(event)) + '</span>' : ''}</span></div>`).join('') : '<p class="strm115-terminal-empty">' + (events.length ? '没有匹配的日志，请调整关键词或级别。' : '暂无日志。同步、更新 STRM 或播放后，记录会出现在这里。') + '</p>';
      el('count').textContent = `显示 ${visible.length} / 已载入 ${events.length} 条`;
      list.scrollTop = follow.checked ? list.scrollHeight : top;
      list.scrollLeft = left;
    }
    async function refresh(force = false) {
      if (!active || document.hidden || (paused && !force) || controller) return;
      clearTimeout(timer);
      const request = ++serial;
      controller = new AbortController();
      const requestController = controller;
      const timeout = setTimeout(() => requestController.abort(), 15000);
      status('正在更新…');
      try {
        const data = await fetchLogs(`/api/drive115/strm/logs?limit=${limit.value}`, {signal:controller.signal});
        if (!active || request !== serial) return;
        const next = Array.isArray(data.events) ? data.events.slice(0, Number(limit.value)).reverse() : [];
        const fingerprint = JSON.stringify(next);
        if (fingerprint !== lastFingerprint) {
          if (hasSnapshot && !follow.checked) unread += newEventCount(filterEvents(events, level.value, search.value, category.value), filterEvents(next, level.value, search.value, category.value));
          if (follow.checked) unread = 0;
          events = next; lastFingerprint = fingerprint; render(); updateNewButton();
        }
        hasSnapshot = true;
        status(paused ? '已暂停 · 手动刷新完成' : `自动更新 · ${new Date().toLocaleTimeString('zh-CN', {hour12:false})}`);
        el('scope').textContent = data.limited ? `最近 ${limit.value} 条以内 · 搜索与导出仅限已载入日志` : '搜索与导出仅限已载入日志';
      } catch (error) {
        if (error.status === 401 && active && request === serial) { close(); return; }
        if (active && request === serial) status(error.name === 'AbortError' ? '更新超时，稍后自动重试' : `更新失败：${error.message || '连接异常'}`, true);
      } finally {
        clearTimeout(timeout);
        if (request === serial) { controller = null; schedule(); }
      }
    }
    function open() {
      if (active) return;
      active = true; paused = false; unread = 0; updateNewButton(); pause.textContent = '暂停'; pause.setAttribute('aria-pressed','false');
      priorFocus = document.activeElement; priorOverflow = document.body.style.overflow; document.body.style.overflow = 'hidden';
      modal.hidden = false; search.focus(); render(); refresh();
    }
    function close() {
      if (!active) return;
      active = false; stop(); modal.hidden = true; document.body.style.overflow = priorOverflow;
      if (priorFocus?.isConnected) priorFocus.focus();
    }
    const refilter = () => { unread = 0; updateNewButton(); render(); };
    search.addEventListener('input', refilter); level.addEventListener('change', refilter); category.addEventListener('change', refilter);
    newButton.addEventListener('click', followLatest);
    wrap?.addEventListener('change', render);
    limit.addEventListener('change', () => { unread = 0; hasSnapshot = false; updateNewButton(); stop(); refresh(true); });
    follow.addEventListener('change', () => { if (follow.checked) followLatest(); });
    list.addEventListener('scroll', () => { if (list.scrollHeight-list.clientHeight-list.scrollTop > 30) follow.checked = false; });
    pause.addEventListener('click', () => { paused = !paused; pause.textContent = paused ? '继续' : '暂停'; pause.setAttribute('aria-pressed', String(paused)); stop(); if (paused) status('已暂停'); else refresh(); });
    el('expand').addEventListener('click', () => { const expanded = modal.classList.toggle('is-expanded'); el('expand').textContent = expanded ? '还原' : '放大'; el('expand').setAttribute('aria-pressed', String(expanded)); });
    el('copy').addEventListener('click', async () => { try { if (!visible.length) { status('没有可复制的日志'); return; } const text = visible.map(textOf).join('\n'); await (copyText ? copyText(text) : navigator.clipboard.writeText(text)); el('copy').focus(); status(`已复制 ${visible.length} 条日志`); } catch { status('复制失败，可使用下载保存日志',true); } });
    el('download').addEventListener('click', () => { const url = URL.createObjectURL(new Blob([visible.map(textOf).join('\n')], {type:'text/plain;charset=utf-8'})); const link = document.createElement('a'); link.href=url; link.download=`strm-logs-${new Date().toISOString().slice(0,10)}.log`; link.click(); setTimeout(()=>URL.revokeObjectURL(url),1000); });
    document.addEventListener('visibilitychange', () => { if (!active) return; stop(); if (document.hidden) status('页面在后台，已暂停更新'); else if (!paused) refresh(); else status('已暂停'); });
    document.addEventListener('keydown', event => {
      if (!active) return;
      if (event.key === 'Escape') { event.preventDefault(); close(); }
      if (event.key === 'Tab') {
        const controls = [...modal.querySelectorAll('button,input,select,[tabindex="0"]')].filter(node=>!node.disabled && node.getClientRects().length);
        const first = controls[0], last = controls[controls.length-1];
        if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last?.focus(); }
        else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus(); }
      }
    });
    return {open, close, refresh, render};
  }
  const api = {create, categoryOf, newEventCount, actionOf, levelLabel, levelOf, detailOf, textOf, filterEvents};
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.StrmLogConsole = api;
})(globalThis);
