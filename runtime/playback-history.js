/* Playback history presents log records, never inferred live playback or completion. */
(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const stamp = value => value ? Date.parse(value) : NaN;
  const userKey = value => {
    const raw=String(value||'').trim(), compact=raw.replaceAll('-','');
    return /^[0-9a-f]{32}$/i.test(compact)?compact.toLowerCase():raw;
  };
  const day = value => { const d = new Date(value); return Number.isFinite(d.getTime()) ? `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-${String(d.getDate()).padStart(2,'0')}` : ''; };
  const clock = value => Number.isFinite(stamp(value)) ? new Date(value).toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit',hour12:false}) : '未记录';
  const durationText = seconds => seconds == null ? '时长未记录' : seconds < 60 ? `${Math.round(seconds)} 秒` : seconds < 3600 ? `${Math.floor(seconds/60)} 分 ${Math.round(seconds%60)} 秒` : `${Math.floor(seconds/3600)} 小时 ${Math.floor(seconds%3600/60)} 分`;
  function rangeOf(row) {
    const start = stamp(row.startTime), end = stamp(row.endTime);
    // Position ticks and runtime do not measure time actually watched.
    return Number.isFinite(start) && Number.isFinite(end) && end >= start ? {start,end,seconds:(end-start)/1000} : null;
  }
  function mediaName(row) {
    return String(row.raw?.SeriesName || row.title || row.mediaName || '未知媒体').split(/\s*-\s*S\d+\s*[,，]?\s*Ep\d+/i)[0].trim();
  }
  function filtered(rows, filters, now = Date.now()) {
    const today = new Date(now); today.setHours(0,0,0,0);
    const days = filters.range === 'today' ? 1 : Number(filters.range);
    const first = new Date(today); if (days > 0) first.setDate(first.getDate()-days+1);
    return rows.filter(row => {
      const time = stamp(row.time || row.date), date = day(time);
      if (days > 0 && (!Number.isFinite(time) || time < first.getTime() || time >= today.getTime()+86400000)) return false;
      if (filters.range === 'custom' && (!date || filters.start && date < filters.start || filters.end && date > filters.end)) return false;
      const user = String(row.user || row.userName || '未知用户'), client = String(row.client || row.player?.software || '未知客户端'), device = String(row.device || row.player?.device || '未知设备');
      const keyword = String(filters.search || '').trim().toLocaleLowerCase();
      // 部分 Emby 活动日志使用内部数字编号，不能与账号 GUID 直接比较。
      const comparableIds = filters.userId && row.userId && !(/^[0-9a-f]{32}$/i.test(userKey(filters.userId)) && !/^[0-9a-f]{32}$/i.test(userKey(row.userId)));
      const matchesUser = comparableIds ? userKey(row.userId) === userKey(filters.userId) : !filters.user || filters.user === user;
      return matchesUser && (!filters.client || filters.client === client) && (!filters.device || filters.device === device) && (!keyword || [row.title,user,client,device].join(' ').toLocaleLowerCase().includes(keyword));
    });
  }
  function sorted(rows, order) {
    return rows.slice().sort((a,b) => {
      if (['long','short'].includes(order)) {
        const x=a.__members?(metrics(a.__members).known?metrics(a.__members).seconds:null):rangeOf(a)?.seconds, y=b.__members?(metrics(b.__members).known?metrics(b.__members).seconds:null):rangeOf(b)?.seconds;
        if (x==null || y==null) return x==null && y==null ? 0 : x==null ? 1 : -1;
        return order==='long' ? y-x : x-y;
      }
      return ((stamp(a.time||a.date)||0)-(stamp(b.time||b.date)||0))*(order==='old'?1:-1);
    });
  }
  function metrics(rows) {
    // Union overlapping intervals per user: the same period is counted once.
    const byUser = new Map();
    rows.forEach(row => { const r=rangeOf(row); if (!r) return; const key=row.userId || row.user || row.userName || '未知用户'; if (!byUser.has(key)) byUser.set(key,[]); byUser.get(key).push(r); });
    let seconds=0;
    byUser.forEach(ranges => { ranges.sort((a,b)=>a.start-b.start); let previous; ranges.forEach(r=>{ if(previous && r.start<=previous.end) previous.end=Math.max(previous.end,r.end); else { if(previous) seconds+=(previous.end-previous.start)/1000; previous={...r}; } }); if(previous) seconds+=(previous.end-previous.start)/1000; });
    return {records:rows.length,users:new Set(rows.map(r=>r.userId||r.user||r.userName).filter(Boolean)).size,works:new Set(rows.map(r=>r.raw?.SeriesId||mediaName(r))).size,seconds,known:rows.filter(r=>rangeOf(r)).length};
  }
  function grouped(rows) {
    const groups=new Map();
    rows.forEach(row=>{const key=JSON.stringify([row.userId||row.user||row.userName,mediaName(row),row.device||row.player?.device]);if(!groups.has(key))groups.set(key,[]);groups.get(key).push(row);});
    return [...groups.values()].map(members=>({ ...sorted(members,'new')[0], __members:members }));
  }
  async function lookupArt(row, api) {
    const fields='Type,ImageTags,SeriesId,SeriesPrimaryImageTag,ParentId,ParentPrimaryImageTag,PrimaryImageItemId';
    let item;
    if(row.itemId) {
      // Emby supports global item lookup via Ids; /Items/{id} is not universal.
      const result=await api.fetch(`/Items?Ids=${encodeURIComponent(row.itemId)}&Fields=${fields}`);
      item=(result?.Items||[]).find(i=>String(i.Id)===String(row.itemId));
    }
    if(!item) {
      const name=mediaName(row), result=await api.fetch(`/Items?Recursive=true&IncludeItemTypes=Movie,Series&SearchTerm=${encodeURIComponent(name)}&Fields=${fields}&Limit=30`);
      const exact=(result?.Items||[]).filter(i=>String(i.Name||'').trim()===name);
      // Ambiguous titles have a neutral placeholder; never pick an unrelated poster.
      if(exact.length!==1) return null; item=exact[0];
    }
    return api.poster(item,{maxWidth:180});
  }
  const actionText = row => ({start:'开始播放',stop:'结束播放',pause:'暂停事件',resume:'恢复事件'}[row.action] || '播放事件');
  function fullTime(value) {
    const ms=stamp(value);
    if(!Number.isFinite(ms))return '未记录';
    const d=new Date(ms);
    return `${day(ms)} ${[d.getHours(),d.getMinutes(),d.getSeconds()].map(n=>String(n).padStart(2,'0')).join(':')}`;
  }
  function eventCopy(row) {
    const action=['start','stop','pause','resume'].includes(row.action)?row.action:'unknown';
    if(row.__members)return `<div class="ph-event-copy"><span class="ph-event-badge is-group">作品聚合</span><span class="ph-event-note">最近事件 ${esc(fullTime(row.time||row.date))}</span><span class="ph-event-note">原始事件在下方全部展示</span></div>`;
    return `<div class="ph-event-copy"><span class="ph-event-badge is-${action}">${actionText(row)}</span><dl>${[['事件',row.time||row.date],['开始',row.startTime],['结束',row.endTime]].map(([label,value])=>`<div><dt>${label}</dt><dd>${esc(fullTime(value))}</dd></div>`).join('')}</dl></div>`;
  }
  function userCopy(row) {
    return `<div class="ph-user-copy"><b>${esc(row.user||row.userName||'未知用户')}</b><span><em>客户端</em>${esc(row.client||row.player?.software||'未知客户端')}</span><span><em>设备</em>${esc(row.device||row.player?.device||'未知设备')}</span></div>`;
  }
  function timeCopy(row) {
    if(row.__members) { const m=metrics(row.__members);return `<div class="ph-time-copy"><strong>${m.known?esc(durationText(m.seconds)):'时长未记录'}</strong><span>${row.__members.length} 条事件 · ${m.known} 条配对</span></div>`; }
    const range=rangeOf(row);
    return `<div class="ph-time-copy"><strong class="${range?'':'is-unknown'}">${esc(durationText(range?.seconds))}</strong><span>${range?`${day(row.startTime)!==day(row.endTime)?'跨日 · ':''}${clock(row.startTime)} — ${clock(row.endTime)}`:row.action==='start'?'结束时间未记录':'开始时间未记录'}</span></div>`;
  }
  function groupCopy(row) {
    if(!row.__members)return '';
    return `<section class="ph-group-events" aria-label="全部原始事件"><h5>原始事件 <span>${row.__members.length} 条 · 默认全部显示</span></h5>${sorted(row.__members,'new').map(r=>`<div class="ph-group-event"><div class="ph-group-title">${esc(r.title||r.mediaName||'未知媒体')}</div>${userCopy(r)}${eventCopy(r)}${timeCopy(r)}</div>`).join('')}</section>`;
  }
  const model = {rangeOf,filtered,sorted,metrics,mediaName,durationText,grouped,lookupArt,fullTime,eventCopy,userCopy,groupCopy};
  if (typeof module !== 'undefined' && module.exports) module.exports=model;
  if (typeof document === 'undefined' || !$('playback-workspace')) return;
  const state={mode:'timeline',shown:50,hour:null,app:null,api:null,rows:[],displayRows:[],filtered:[],signature:'',posterCache:new Map(),posterBusy:0,posterQueue:[],scope:'',requestedUser:null};
  const filters = () => ({search:$('log-search').value,user:$('log-user-filter').value,userId:state.requestedUser?.name===$('log-user-filter').value?state.requestedUser.id:'',range:$('ph-range').value,client:$('ph-client').value,device:$('ph-device').value,start:$('ph-start').value,end:$('ph-end').value});
  function options(id, rows, key, empty) {
    const node=$(id), values=[...new Set([...rows.map(key),...(id==='log-user-filter'&&state.requestedUser?[state.requestedUser.name]:[])])].filter(Boolean).sort((a,b)=>a.localeCompare(b,'zh-CN'));
    const signature=values.join('\u0000'); if(node.dataset.options===signature) return;
    const previous=node.value; node.innerHTML=`<option value="">${empty}</option>${values.map(v=>`<option value="${esc(v)}">${esc(v)}</option>`).join('')}`; node.value=values.includes(previous)?previous:id==='log-user-filter'&&state.requestedUser?state.requestedUser.name:''; node.dataset.options=signature;
  }
  function artKey(row) { return row.itemId ? `id:${row.itemId}` : `name:${mediaName(row)}`; }
  function art(row) {
    const key=artKey(row), source=state.posterCache.get(key)?.url;
    return `<span class="ph-poster" data-ph-art="${esc(key)}"><span aria-hidden="true">${esc(mediaName(row).slice(0,2))}</span>${source?`<img src="${esc(source)}" alt="" loading="lazy" onerror="this.remove()">`:''}</span>`;
  }
  function hydrate(rows) {
    rows.forEach(row=>{const key=artKey(row);if(state.posterCache.has(key))return;state.posterCache.set(key,null);state.posterQueue.push({key,row,scope:state.scope});});
    while(state.posterBusy<2 && state.posterQueue.length) {
      const job=state.posterQueue.shift(); state.posterBusy++;
      lookupArt(job.row,state.api).then(result=>{
        if(job.scope!==state.scope)return;
        state.posterCache.set(job.key,result);
        if(!result?.url)return;
        document.querySelectorAll('[data-ph-art]').forEach(node=>{if(node.dataset.phArt!==job.key||node.querySelector('img'))return;node.dataset.imageSource=result.source||'';node.dataset.imageItemId=result.itemId||'';const img=document.createElement('img');img.src=result.url;img.alt='';img.loading='lazy';img.onerror=()=>img.remove();node.append(img);});
      }).catch(()=>{if(job.scope===state.scope)state.posterCache.set(job.key,null);}).finally(()=>{state.posterBusy--;hydrate([]);});
    }
  }
  function rowCopy(row) {
    const title=String(row.title||row.mediaName||'未知媒体'), name=mediaName(row), episode=title.startsWith(name)?title.slice(name.length).replace(/^\s*-\s*/,''):'';
    return `<div class="ph-media-copy"><strong>${esc(name)}</strong><span>${row.__members?`作品聚合 · ${row.__members.length} 条记录`:esc(episode||'电影 / 媒体记录')}</span></div>`;
  }
  function render(app, api) {
    state.app=app;state.api=api;
    const scope=`${app.config.serverUrl}|${app.config.apiKey}`;
    if(scope!==state.scope){state.scope=scope;state.posterCache.clear();state.posterQueue=[];}
    const all=Array.isArray(app.playbackHistoryRows)?app.playbackHistoryRows:[];
    state.rows=all;
    options('log-user-filter',all,r=>String(r.user||r.userName||'未知用户'),'全部用户');
    options('ph-client',all,r=>String(r.client||r.player?.software||'未知客户端'),'全部客户端');
    options('ph-device',all,r=>String(r.device||r.player?.device||'未知设备'),'全部设备');
    const f=filters(), signature=JSON.stringify({...f,hour:state.hour,sort:$('ph-sort').value,group:$('ph-group').checked});
    if(signature!==state.signature){state.signature=signature;state.shown=50;}
    const base=filtered(all,f), selected=state.hour==null?base:base.filter(r=>new Date(r.time||r.date).getHours()===state.hour);
    state.filtered=sorted($('ph-group').checked?grouped(selected):selected,$('ph-sort').value);
    state.displayRows=state.filtered;
    const m=metrics(selected);
    $('ph-metrics').innerHTML=[['播放记录',m.records,'条','当前筛选结果'],['活跃用户',m.users,'位','产生播放事件的用户'],['日志区间累计',m.known?durationText(m.seconds):'—','','事件间隔合计 · 非观看净时长'],['涉及作品',m.works,'部','剧集按作品归类']].map(([label,value,unit,hint])=>`<div class="ph-metric"><span>${label}</span><strong>${esc(value)}<small>${unit}</small></strong><p>${hint}</p></div>`).join('');
    const hours=Array(24).fill(0);base.forEach(r=>{const date=new Date(r.time||r.date);if(Number.isFinite(date.getTime()))hours[date.getHours()]++;});
    const max=Math.max(1,...hours);
    $('ph-hours').innerHTML=hours.map((count,h)=>`<button type="button" data-ph-hour="${h}" aria-label="${h} 点，${count} 条记录" aria-pressed="${state.hour===h}" title="${h}:00—${h}:59 · ${count} 条"><span style="--ph-height:${count?Math.max(8,count/max*100):3}%"></span></button>`).join('');
    $('ph-hour-clear').hidden=state.hour==null;
    $('ph-custom-dates').hidden=f.range!=='custom';
    $('ph-record-count').textContent=$('ph-group').checked?`${state.filtered.length} 组 · ${selected.length} 条`:`${selected.length} 条`;
    $('ph-basis').textContent=`当前已读取 ${all.length} 条 · ${m.known} 条含配对时段 · 缺失时长不计入统计${selected.some(r=>(rangeOf(r)?.seconds||0)>43200)?' · 存在超过 12 小时的配对时段，请核对日志':''}`;
    const dateInvalid=f.range==='custom' && f.start && f.end && f.start>f.end;
    const warning=dateInvalid?'开始日期不能晚于结束日期。':app.playbackHistoryError?`刷新失败：${app.playbackHistoryWarning}。${all.length?'当前保留上次记录。':''}`:app.playbackHistoryWarning||'';
    $('ph-warning').textContent=warning;$('ph-warning').hidden=!warning;
    $('ph-updated').textContent=app.playbackHistoryLoading?'正在读取记录…':app.playbackHistoryUpdatedAt?`更新于 ${clock(new Date(app.playbackHistoryUpdatedAt).toISOString())}`:'等待同步';
    const button=$('log-query-btn');button.disabled=Boolean(app.playbackHistoryLoading);button.classList.toggle('is-loading',Boolean(app.playbackHistoryLoading));button.setAttribute('aria-busy',String(Boolean(app.playbackHistoryLoading)));
    $('ph-fetch-more').disabled=Boolean(app.playbackHistoryLoading)||all.length>=1000;
    $('ph-fetch-more').hidden=all.length<(Number(app.playbackHistoryDebug?.limit)||300)||all.length>=1000;
    const visible=state.filtered.slice(0,state.shown);
    let lastDay='';
    $('ph-timeline').innerHTML=visible.map(row=>{
      const date=day(row.time||row.date); let heading='';
      if(date!==lastDay){lastDay=date;const yesterday=new Date();yesterday.setDate(yesterday.getDate()-1);const label=date===day(Date.now())?'今天':date===day(yesterday)?'昨天':date.replaceAll('-',' / ');heading=`<h4 class="ph-day">${label||'日期未记录'} <small>${date===day(Date.now())||date===day(yesterday)?date:''}</small></h4>`;}
      return `${heading}<article class="ph-record"><time>${clock(row.time||row.date)}</time><i class="ph-node" aria-hidden="true"></i>${art(row)}${rowCopy(row)}${userCopy(row)}${eventCopy(row)}${timeCopy(row)}${groupCopy(row)}</article>`;
    }).join('');
    $('log-list').innerHTML=state.mode==='table'?visible.map(row=>`<tr><td>${day(row.time||row.date)}<small>${clock(row.time||row.date)}</small></td><td><div class="ph-table-media">${art(row)}${rowCopy(row)}</div></td><td>${userCopy(row)}</td><td>${eventCopy(row)}</td><td>${timeCopy(row)}</td></tr>${row.__members?`<tr class="ph-table-group"><td colspan="5">${groupCopy(row)}</td></tr>`:''}`).join(''):'';
    $('ph-timeline').hidden=state.mode!=='timeline';$('ph-table-wrap').hidden=state.mode!=='table';
    document.querySelectorAll('[data-ph-mode]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.phMode===state.mode)));
    $('ph-empty').hidden=Boolean(selected.length);$('ph-empty').textContent=app.playbackHistoryLoading?'正在加载播放历史…':all.length?'当前筛选条件下没有记录，可调整筛选或点击重置。':app.playbackHistoryError?'未能读取播放历史，请检查连接后重试。':'暂无播放记录，连接媒体服务器并产生播放行为后显示。';
    $('playback-workspace').classList.toggle('is-first-loading',Boolean(app.playbackHistoryLoading&&!all.length));
    $('ph-loaded').textContent=`已显示 ${visible.length} / ${state.filtered.length} ${$('ph-group').checked?'组':'条'} · 来自本次读取范围`;
    $('ph-more').hidden=visible.length>=state.filtered.length;
    if(app.config.serverUrl&&app.config.apiKey)hydrate(visible);
  }
  const rerender=()=>state.app&&render(state.app,state.api);
  ['ph-range','ph-client','ph-device','ph-sort','ph-start','ph-end','ph-group'].forEach(id=>$(id).addEventListener('change',rerender));
  $('playback-workspace').addEventListener('click',e=>{
    const hour=e.target.closest('[data-ph-hour]');if(hour){const h=Number(hour.dataset.phHour);state.hour=state.hour===h?null:h;rerender();}
    const mode=e.target.closest('[data-ph-mode]');if(mode){state.mode=mode.dataset.phMode;rerender();}
  });
  $('ph-hour-clear').addEventListener('click',()=>{state.hour=null;rerender();});
  $('log-user-filter').addEventListener('change',()=>{state.requestedUser=null;rerender();});
  $('ph-reset').addEventListener('click',()=>{['log-search','log-user-filter','ph-client','ph-device','ph-start','ph-end'].forEach(id=>$(id).value='');$('ph-range').value='all';$('ph-sort').value='new';$('ph-group').checked=false;state.hour=null;state.requestedUser=null;state.api?.search('');rerender();});
  const more=()=>{if(state.shown<state.filtered.length){state.shown+=50;rerender();}};
  $('ph-more').addEventListener('click',more);
  $('ph-fetch-more').addEventListener('click',()=>state.api?.refresh(Math.min(1000,(Number(state.app?.playbackHistoryDebug?.limit)||300)+300)));
  if(typeof IntersectionObserver!=='undefined')new IntersectionObserver(entries=>{if(entries.some(e=>e.isIntersecting)&&$('view-logs').classList.contains('active'))more();},{root:document.querySelector('.main-content'),rootMargin:'120px'}).observe($('ph-sentinel'));
  function showUser(id,name) {
    state.requestedUser={id:String(id),name:String(name)};
    ['log-search','log-user-filter','ph-client','ph-device','ph-start','ph-end'].forEach(key=>$(key).value='');
    $('ph-range').value='all';$('ph-sort').value='new';$('ph-group').checked=false;state.hour=null;state.api?.search('');
    rerender();$('log-user-filter').value=state.requestedUser.name;rerender();
  }
  window.VMPlaybackHistory={render,showUser};
})();
