/* Missing workspace: the server owns strict episode conclusions; filters are local. */
let missingListRequest = 0;
let missingSearchTimer;
let missingPollActive = false;
let missingVisibleLimit = 36;
let missingObserver;
const missingNode = id => document.getElementById(id);
const missingText = (id, text) => { const node = missingNode(id); if (node) node.textContent = text; };

function missingNotice(message) { appState.missingNotice = message; renderMissing(); }
function missingConfirmedLabels(row) { return row.status === 'missing' ? row.missingLabels || [] : []; }
function missingSeasonGroups(row, kind = 'missing') {
  const labels = kind === 'missing' ? missingConfirmedLabels(row) : row.referenceMissingLabels || [];
  const groups = new Map();
  for (const label of labels) {
    const match = /^S(\d+)E(\d+)$/i.exec(String(label));
    if (match) { const season = Number(match[1]); if (!groups.has(season)) groups.set(season, []); groups.get(season).push(Number(match[2])); }
  }
  return [...groups].sort((a,b) => a[0]-b[0]).map(([season,episodes]) => ({season, episodes:[...new Set(episodes)].sort((a,b)=>a-b)}));
}
function missingRange(numbers) {
  const values = [...new Set(numbers)].sort((a,b)=>a-b), ranges = [];
  for (let i=0;i<values.length;i++) { const start=values[i]; let end=start; while(values[i+1]===end+1) end=values[++i]; ranges.push(start===end ? String(start) : `${start}–${end}`); }
  return ranges.join('、');
}
function missingWholeSeason(row) {
  return row.status === 'missing' && (row.seasonRows || []).some(s => {
    const aired = s.airedEpisodes || [], missing = new Set(s.missingEpisodes || []);
    return aired.length > 0 && aired.every(n => missing.has(n));
  });
}
function missingTotals(row) {
  const seasons = row.seasonRows || [];
  if (!seasons.length || row.status === 'match_failed') return {existing:null, aired:null};
  const sum = key => seasons.reduce((n,s)=>n+Number(s[key+'Count'] ?? s[key+'Episodes']?.length ?? 0),0);
  return {existing:sum('existing'), aired:sum('aired')};
}
function missingFilteredRows(rows, {query='',status='all',pattern='all',sort='priority'} = {}) {
  const q=query.trim().toLocaleLowerCase('zh-CN');
  const rank={missing:0,review:1,match_failed:2};
  return rows.map((row,index)=>({row,index})).filter(({row})=>
    (status==='all'||row.status===status) &&
    (pattern==='all'||(row.status==='missing' && missingWholeSeason(row)===(pattern==='whole'))) &&
    (!q || [row.seriesName,row.year,row.tmdbId,row.reason,...(row.missingLabels||[])].join(' ').toLocaleLowerCase('zh-CN').includes(q))
  ).sort((a,b)=> {
    const count=missingConfirmedLabels(a.row).length-missingConfirmedLabels(b.row).length;
    if (sort==='count_desc' && count) return -count;
    if (sort==='count_asc' && count) return count;
    if(sort==='priority') { const diff=(rank[a.row.status]??3)-(rank[b.row.status]??3); if(diff)return diff; }
    return String(a.row.seriesName||'').localeCompare(String(b.row.seriesName||''),'zh-CN',{numeric:true});
  });
}
function missingMoviePilotReady() {
  const config=appState.moviePilotConfig || {};
  return Boolean(config.enabled && config.baseUrl && (config.hasApiToken || config.apiToken));
}
function missingEmbyUrl(row) {
  const base=String(appState.config.serverUrl || '').replace(/\/emby\/?$/i,'').replace(/\/$/,'');
  return /^https?:\/\//i.test(base) && row.embySeriesId ? `${base}/web/index.html#!/item?id=${encodeURIComponent(row.embySeriesId)}` : '';
}
function missingActionMarkup(row, index, detail = false) {
  const esc=escapeHtml, tmdb=/^\d+$/.test(String(row.tmdbId||'')), mp=missingMoviePilotReady();
  const emby=missingEmbyUrl(row), busy=appState.missingLoading;
  return `<div class="missing-card-actions">
    ${!detail ? `<button type="button" data-missing-detail="${index}" aria-haspopup="dialog">查看详情</button>` : ''}
    <button type="button" class="missing-resource" data-missing-action="resource" data-missing-index="${index}" ${mp&&tmdb?'':'disabled'} title="${!tmdb?'作品身份未确认':!mp?'请先连接 MoviePilot':'按当前作品的 TMDB 身份搜索资源'}">搜索资源</button>
    <button type="button" data-missing-action="subscriptions" data-missing-index="${index}" ${mp&&tmdb?'':'disabled'}>查看订阅</button>
    ${emby ? `<a href="${esc(emby)}" target="_blank" rel="noopener noreferrer">打开 Emby ↗</a>` : ''}
    <button type="button" data-missing-action="recheck" data-missing-index="${index}" ${busy?'disabled':''}>${busy&&appState.missingScanStatus?.seriesId===row.embySeriesId?'核对中…':'重新核对'}</button>
  </div>`;
}
function renderMissingCard(row,index) {
  const esc=escapeHtml, totals=missingTotals(row), groups=missingSeasonGroups(row);
  const labels=missingConfirmedLabels(row), posterId=row.posterItemId||row.embySeriesId;
  const poster=posterId ? buildEmbyPrimaryPosterUrl(posterId,{maxWidth:220,quality:88,imageTag:row.posterImageTag||''}) : '';
  const label=({missing:'确认缺失',review:'需要复核',match_failed:'身份未确认'})[row.status] || '待核对';
  const reason=row.reason||row.mappingWarning||'';
  return `<article class="missing-media-card is-${esc(row.status||'review')}">
    <button type="button" class="missing-poster-wrap" data-missing-detail="${index}" aria-label="查看 ${esc(row.seriesName||'未命名剧集')} 缺集详情" aria-haspopup="dialog">${poster?`<img class="missing-poster" src="${esc(poster)}" alt="${esc(row.seriesName||'')} 海报" loading="lazy" onerror="this.hidden=true;this.parentElement.classList.add('is-empty')">`:''}<span class="missing-poster-fallback">暂无海报</span><span class="missing-poster-identity"><strong>${esc(row.seriesName||'未命名剧集')}</strong><small>${esc(String(row.year||''))}</small></span><span class="missing-poster-open">查看缺集详情 ↗</span></button>
    <div class="missing-card-main"><div class="missing-card-heading"><div><div class="missing-card-title-line"><h3>${esc(row.seriesName||'未命名剧集')}</h3><span>${esc(String(row.year||''))}</span></div><p>全剧本地 ${totals.existing??'—'} 集 / 已播 ${totals.aired??'—'} 集${groups.length?` · 涉及 ${groups.length} 季`:''}</p></div><span class="missing-status-label">${label}</span></div>
    <div class="missing-card-summary">${row.status==='missing'?`缺 ${labels.length} 集${missingWholeSeason(row)?'<small>包含整季缺失</small>':''}`:label}</div>
    ${groups.length?`<div class="missing-season-summary">${groups.map(g=>`<p><strong>第 ${g.season} 季</strong><span>缺第 ${esc(missingRange(g.episodes))} 集</span></p>`).join('')}</div>`:''}
    ${reason?`<p class="missing-card-warning">${esc(reason)}${row.unmappedCount?` · ${Number(row.unmappedCount)} 个本地条目未确认映射`:''}</p>`:''}
    ${row.status==='match_failed'?'<p class="missing-card-warning">请在 Emby 核对作品身份后，重新核对此作品。</p>':''}
    ${missingActionMarkup(row,index)}<small class="missing-card-time">核对于 ${esc(row.scannedAt?formatDate(row.scannedAt):'时间未记录')}</small></div></article>`;
}
function renderMissing() {
  if (!elements.missingList) return;
  const summary=appState.missingSummary || {}, rows=appState.missingRows || [], warnings=appState.missingWarnings || [];
  const busy=Boolean(appState.missingLoading), scanned=appState.missingScannedOnce, stale=Boolean(appState.missingStale);
  const counts=appState.missingStatusCounts || {missing:rows.filter(r=>r.status==='missing').length,review:rows.filter(r=>r.status==='review').length,match_failed:rows.filter(r=>r.status==='match_failed').length,missingEpisodes:rows.reduce((n,r)=>n+missingConfirmedLabels(r).length,0)};
  const text= n => scanned&&!stale ? String(n||0) : '—';
  missingText('missing-stat-missing-series',text(counts.missing));missingText('missing-stat-missing-episodes',text(counts.missingEpisodes));missingText('missing-stat-review',text(counts.review));missingText('missing-stat-unmatched',text(counts.match_failed));
  missingText('missing-stat-scanned',scanned?String(summary.scannedSeries??'—'):'—');
  missingText('missing-stat-matched',scanned?String(summary.matchedTmdbSeries??'—'):'—');
  missingText('missing-overview-state',busy?'巡检中':stale?'待更新':scanned?'已完成':'待巡检');
  const chips=missingNode('missing-status-chips');
  const chipKey=JSON.stringify([rows.length,counts.missing,counts.review,counts.match_failed,scanned,stale]);
  if(chips&&appState.missingChipsKey!==chipKey) {
    chips.innerHTML=[['all','全部待处理',rows.length],['missing','确认缺失',counts.missing],['review','需要复核',counts.review],['match_failed','身份未确认',counts.match_failed]].map(([value,label,count])=>`<button type="button" data-missing-filter="${value}">${label}<small>${text(count)}</small></button>`).join('');
    appState.missingChipsKey=chipKey;
  }
  if(elements.missingScanBtn){elements.missingScanBtn.disabled=busy;elements.missingScanBtn.textContent=busy?'核对中…':'开始巡检';}
  if(missingNode('missing-force-refresh-btn'))missingNode('missing-force-refresh-btn').disabled=busy;
  const state=appState.missingScanStatus || {}, progress=state.progress || {};
  const statusText=busy?`正在${state.mode==='single'?'核对单部作品':'巡检媒体库'} ${progress.total?`${progress.completed||0} / ${progress.total}`:'准备中'}${progress.currentTitle?` · ${progress.currentTitle}`:''}`:scanned?'上次完成结果 · 仅展示待处理作品':'尚未开始巡检';
  elements.missingFeedback.textContent=appState.missingNotice || statusText;
  const bar=missingNode('missing-progress');if(bar){bar.hidden=!busy;if(progress.total)bar.value=Math.min(100,(progress.completed||0)/progress.total*100);else bar.removeAttribute('value');}
  missingText('missing-cache-info',`${busy?'核对期间保留上次结果 · ':''}完整巡检：${summary.scannedAt?formatDate(summary.scannedAt):'尚未巡检'}${summary.lastCheckedAt?` · 最近单部核对：${formatDate(summary.lastCheckedAt)}`:''}`);
  missingText('missing-scan-summary',`已扫描 ${summary.scannedSeries||0} 部 · 身份确认 ${summary.matchedTmdbSeries||0} 部 · 结果为巡检快照，刷新结果不重新扫描。未来与未定档集不计缺失。`);
  const warn=missingNode('missing-warnings');if(warn){warn.hidden=!warnings.length;warn.querySelector('summary').textContent=`巡检警告（${warnings.length}）`;warn.querySelector('ul').innerHTML=warnings.map(w=>`<li>${escapeHtml(String(w))}</li>`).join('');}
  const filters={query:elements.missingSearch?.value||'',status:elements.missingStatus?.value||'all',pattern:missingNode('missing-pattern')?.value||'all',sort:missingNode('missing-sort')?.value||'priority'};
  const entries=missingFilteredRows(rows,filters), filtered=Boolean(filters.query.trim()||filters.status!=='all'||filters.pattern!=='all');
  missingText('missing-result-count',`${entries.length} 部待处理作品${filtered?` / 全部 ${rows.length} 部`:''}`);
  const layout=appState.missingLayout||'cards';elements.missingList.classList?.toggle('is-compact',layout==='compact');
  document.querySelectorAll?.('[data-missing-filter]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.missingFilter===filters.status)));
  document.querySelectorAll?.('[data-missing-pattern]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.missingPattern===filters.pattern)));
  document.querySelectorAll?.('[data-missing-layout]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.missingLayout===layout)));
  const key=JSON.stringify([rows,filters,layout,missingVisibleLimit,stale,scanned,busy,state.seriesId,missingMoviePilotReady()]);
  if(appState.missingRenderKey===key)return;appState.missingRenderKey=key;
  if(!entries.length){elements.missingList.innerHTML=`<div class="missing-empty-state"><strong>${filtered?'没有符合条件的结果':busy?'正在核对媒体库':stale?'旧版巡检结果需要更新':scanned?'未发现需要处理的缺集':'尚未开始缺集巡检'}</strong><span>${filtered?'调整关键词或切换状态后再试。':busy?'后台运行中，完成后自动更新结果。':stale?'请开始巡检，生成严格核对结果。':scanned?'已播集核对完成，未来未播集不计入缺失。':'点击开始巡检，核对已入库作品与已播集。'}</span></div>`;}
  else elements.missingList.innerHTML=entries.slice(0,missingVisibleLimit).map(({row,index})=>renderMissingCard(row,index)).join('');
  const more=missingNode('missing-load-more');if(more){more.hidden=entries.length<=missingVisibleLimit;more.textContent=`显示更多 · 已展示 ${Math.min(entries.length,missingVisibleLimit)} / ${entries.length} 部`;}
}
async function loadMissingList({quiet=true}={}) {
  if(typeof isAdminReady==='function'&&!isAdminReady())return [];
  const request=++missingListRequest;
  if(!quiet)missingNotice('正在读取上次巡检结果…');
  try {
    const payload=await inviteApiFetch('/api/missing/list?limit=5000&status=all');
    if(request!==missingListRequest)return [];
    appState.missingRows=Array.isArray(payload.rows)?payload.rows:[];
    appState.missingSummary=payload.summary || appState.missingSummary;
    appState.missingStatusCounts=payload.statusCounts || null;
    appState.missingWarnings=payload.warnings || [];appState.missingStale=Boolean(payload.stale);
    appState.missingScannedOnce=summaryHasScanData(appState.missingSummary);renderMissing();return appState.missingRows;
  }catch(error){if(request===missingListRequest)missingNotice(`读取结果失败：${error.message||'网络异常'}。上次结果已保留。`);throw error;}
}
function bindMissingWorkspace() {
  const root=missingNode('view-missing');if(!root||root.dataset.bound)return;root.dataset.bound='true';
  const filter=()=>{missingVisibleLimit=36;renderMissing();};
  elements.missingSearch?.addEventListener('input',()=>{window.clearTimeout(missingSearchTimer);missingSearchTimer=window.setTimeout(filter,180);});
  for(const id of ['missing-status','missing-pattern','missing-sort'])missingNode(id)?.addEventListener('change',filter);
  root.addEventListener('click',event=>{
    const btn=event.target.closest('button');if(!btn)return;
    if(btn.dataset.missingFilter){elements.missingStatus.value=btn.dataset.missingFilter;filter();}
    if(btn.dataset.missingPattern){missingNode('missing-pattern').value=btn.dataset.missingPattern;filter();}
    if(btn.id==='missing-reset-filters'){elements.missingSearch.value='';elements.missingStatus.value='all';missingNode('missing-pattern').value='all';missingNode('missing-sort').value='priority';filter();}
    if(btn.dataset.missingLayout){appState.missingLayout=btn.dataset.missingLayout;renderMissing();}
    if(btn.dataset.missingDetail!==undefined)openMissingDetail(appState.missingRows[Number(btn.dataset.missingDetail)]);
    if(btn.dataset.missingAction)handleMissingAction(btn.dataset.missingAction,appState.missingRows[Number(btn.dataset.missingIndex)]);
  });
  elements.missingScanBtn?.addEventListener('click',()=>scanMissingEpisodes());
  missingNode('missing-force-refresh-btn')?.addEventListener('click',()=>{root.querySelector('.missing-more').open=false;scanMissingEpisodes({forceRefresh:true});});
  missingNode('missing-refresh-results')?.addEventListener('click',async()=>{
    const btn=missingNode('missing-refresh-results');btn.disabled=true;btn.classList.add('is-loading');appState.missingNotice='';
    try{await loadMissingList();await resumeMissingScanIfRunning();}catch(_){}finally{btn.disabled=false;btn.classList.remove('is-loading');}
  });
  const more=missingNode('missing-load-more'), expand=()=>{missingVisibleLimit+=36;renderMissing();};more?.addEventListener('click',expand);
  if(more&&typeof IntersectionObserver!=='undefined'){missingObserver=new IntersectionObserver(entries=>{if(appState.activeView==='missing'&&entries.some(e=>e.isIntersecting)&&!more.hidden)expand();},{rootMargin:'120px'});missingObserver.observe(more);}
}
async function handleMissingAction(action,row) {
  if(!row)return;
  if(action==='recheck'){document.getElementById('missing-detail-dialog')?.close();await scanMissingEpisodes({seriesId:row.embySeriesId});return;}
  if(!missingMoviePilotReady() || !/^\d+$/.test(String(row.tmdbId||'')))return;
  document.getElementById('missing-detail-dialog')?.close();
  if(action==='resource')await openMoviePilotResources({title:row.seriesName,year:row.year,tmdbId:row.tmdbId,mediaType:'tv'},{tmdbId:row.tmdbId});
  if(action==='subscriptions')await openMissingSubscriptions(row);
}
function missingSubscriptionTmdbId(row) {
  const source=String(row.media_source||row.mediaSource||'').toLowerCase();
  const id=String(row.tmdb_id||row.tmdbId||row.tmdbid||(['tmdb','themoviedb'].includes(source)?row.media_id||row.mediaId||'':''));
  return /^\d+$/.test(id)?id:'';
}
async function openMissingSubscriptions(row) {
  document.getElementById('missing-subscriptions-dialog')?.remove();
  const dialog=document.createElement('dialog');dialog.id='missing-subscriptions-dialog';dialog.className='missing-detail-dialog';dialog.setAttribute('aria-labelledby','missing-subscriptions-title');
  dialog.innerHTML=`<header><div><p class="missing-eyebrow">MoviePilot 订阅</p><h2 id="missing-subscriptions-title">${escapeHtml(row.seriesName)}</h2></div><button type="button" data-close aria-label="关闭订阅">×</button></header><div class="md-body"><p data-feedback role="status"></p><div data-subscriptions></div></div><footer><p>按 TMDB 编号核对订阅，翻页继续查看。此处不会创建或修改订阅。</p><div><button type="button" data-prev>上一页</button><span data-page></span><button type="button" data-next>下一页</button><button type="button" data-tasks>订阅与任务 ↗</button></div></footer>`;
  document.body.append(dialog);dialog.querySelector('[data-close]').onclick=()=>dialog.close();dialog.addEventListener('close',()=>dialog.remove());
  dialog.querySelector('[data-tasks]').onclick=()=>{dialog.close();appState.moviePilotWorkbench.tab='subscriptions';switchView('task-center');};
  let page=1, loading=false, lastFingerprint='';
  async function load(){if(loading)return;loading=true;const previous=dialog.querySelector('[data-prev]'),next=dialog.querySelector('[data-next]');previous.disabled=next.disabled=true;dialog.querySelector('[data-feedback]').textContent='正在读取订阅…';dialog.querySelector('[data-subscriptions]').innerHTML='';
    try{const payload=await inviteApiFetch('/api/moviepilot/subscriptions/query',{method:'POST',body:JSON.stringify({page,status:'all',mediaType:'tv'})});
      if(!dialog.isConnected)return;const all=moviePilotBusinessRows(payload.subscriptions),rows=all.filter(r=>missingSubscriptionTmdbId(r)===String(row.tmdbId));
      const fingerprint=JSON.stringify(all.map(r=>[r.id,r.season,missingSubscriptionTmdbId(r)]));
      const repeated=page>1&&fingerprint===lastFingerprint;if(repeated)page--;lastFingerprint=fingerprint;
      const unknown=all.filter(r=>!missingSubscriptionTmdbId(r)).length;
      dialog.querySelector('[data-feedback]').textContent=(rows.length?`找到 ${rows.length} 条对应订阅`:'当前读取范围没有匹配的 TMDB 订阅。')+(unknown?` · ${unknown} 条订阅使用其他来源或未提供可核对身份。`:'')+(repeated?' · 当前服务已返回全部订阅。':'');
      dialog.querySelector('[data-subscriptions]').innerHTML=rows.map(r=>`<article class="md-subscription"><strong>${escapeHtml(r.name||r.title||row.seriesName)}</strong><p>第 ${Number(r.season)||1} 季 · ${{S:'已暂停',R:'进行中'}[String(r.state||'').toUpperCase()]||'状态未提供'}</p>${r.lack_episode!=null?`<small>MoviePilot 记录缺 ${escapeHtml(String(r.lack_episode))} 集</small>`:''}</article>`).join('');next.disabled=!all.length||repeated;
    }catch(error){dialog.querySelector('[data-feedback]').textContent=`读取订阅失败：${error.message||'网络异常'}`;next.disabled=true;}finally{loading=false;previous.disabled=page<=1;dialog.querySelector('[data-page]').textContent=`第 ${page} 页`;}}
  dialog.querySelector('[data-prev]').onclick=()=>{if(!loading&&page>1){page--;load();}};dialog.querySelector('[data-next]').onclick=()=>{if(!loading){page++;load();}};dialog.showModal();await load();
}

function summaryHasScanData(summary) {
  if (!summary || typeof summary !== "object") {
    return false;
  }
  return Boolean(summary.scannedAt || Number(summary.scannedSeries || 0) > 0);
}

async function scanMissingEpisodes({ forceRefresh = false, seriesId = "" } = {}) {
  if (appState.missingLoading) {
    return;
  }
  if (!appState.config.serverUrl || !appState.config.apiKey) {
    if (elements.missingFeedback) {
      elements.missingFeedback.textContent = "请先在媒体库配置里配置 Emby 连接。";
    }
    return;
  }
  const tmdbToken = String(appState.config.tmdbToken || "").trim();
  if (!tmdbToken) {
    if (elements.missingFeedback) {
      elements.missingFeedback.textContent = "请先在“网络与服务 → TMDB 海报兜底”填写并保存 Token。";
    }
    return;
  }

  appState.missingNotice = "";
  appState.missingLoading = true;
  appState.missingScanStatus = {mode: seriesId ? "single" : "full", seriesId};
  renderMissing();
  const forceButton = document.getElementById("missing-force-refresh-btn");
  if (forceButton) forceButton.disabled = true;
  if (elements.missingScanBtn) {
    elements.missingScanBtn.disabled = true;
    elements.missingScanBtn.textContent = "巡检中...";
  }
  if (elements.missingFeedback) {
    elements.missingFeedback.textContent = "正在核对 Emby 已入库季与 TMDB 已播出单集...";
  }

  try {
    const started = await inviteApiFetch("/api/missing/scan", {
      method: "POST",
      body: JSON.stringify({
        tmdbToken,
        tmdbLanguage: appState.config.tmdbLanguage || "zh-CN",
        tmdbRegion: appState.config.tmdbRegion || "CN",
        scanLimit: 2000,
        forceRefresh,
        seriesId,
      }),
    });
    appState.missingScanStatus = started?.status || null;
    await pollMissingScanStatus();
  } catch (error) {
    appState.missingLoading = false;
    if (elements.missingScanBtn) {
      elements.missingScanBtn.disabled = false;
      elements.missingScanBtn.textContent = "开始巡检";
    }
    if (elements.missingFeedback) {
      appState.missingNotice = `缺集巡检失败：${error.message || "未知错误"}。可刷新结果重新检查后台状态。`;
    }
    addSyncEvent("缺集巡检失败", String(error?.message || "未知错误"), "danger");
    renderMissing();
  }
}

async function pollMissingScanStatus() {
  if (missingPollActive) return;
  missingPollActive = true;
  try {
    const timeoutAt = Date.now() + 20 * 60 * 1000;
    while (Date.now() < timeoutAt) {
      const payload = await inviteApiFetch("/api/missing/scan/status");
      const status = payload?.status || {};
      appState.missingScanStatus = status;
      appState.missingLoading = Boolean(status.running);
      renderMissing();
      if (!status.running) {
        if (status.error) missingNotice(`巡检失败：${status.error}。上次完成结果已保留。`);
        else {
          await loadMissingList({ quiet: true });
          missingNotice(status.mode === "single" ? "单部核对完成，已更新对应作品；补齐后自动移出待处理列表。" : "巡检完成，结果已更新。完整作品不会列入待处理列表。");
        }
        return;
      }
      await new Promise(resolve => window.setTimeout(resolve, 1500));
    }
    missingNotice("巡检仍在后台运行。点击“刷新结果”继续查看进度。");
  } catch (error) {
    missingNotice(`暂时无法获取巡检状态：${error.message || "网络异常"}。点击“刷新结果”重试。`);
  } finally {
    missingPollActive = false;
  }
}

async function resumeMissingScanIfRunning() {
  if(typeof isAdminReady==='function'&&!isAdminReady())return;
  if (missingPollActive) return;
  try {
    const payload = await inviteApiFetch("/api/missing/scan/status");
    const status = payload?.status || {};
    appState.missingScanStatus = status;
    appState.missingLoading = Boolean(status.running);
    if (status.error) appState.missingNotice = `巡检失败：${status.error}。上次完成结果已保留。`;
    renderMissing();
    if (status.running) await pollMissingScanStatus();
  } catch (error) {
    missingNotice(`暂时无法获取巡检状态：${error.message || "网络异常"}。可刷新结果重试。`);
  }
}
