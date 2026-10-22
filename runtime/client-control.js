(function (root) {
  'use strict';
  const text = v => String(v ?? '').trim();
  const esc = v => text(v).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const stamp = v => { const n = Date.parse(v); return Number.isFinite(n) ? n : 0; };
  const unique = values => [...new Set(values.filter(Boolean))];
  function normalize(value) {
    const rows = Array.isArray(value) ? value : value?.Items ?? value?.Devices;
    if (!Array.isArray(rows) || rows.some(r => !r || typeof r !== 'object' || Array.isArray(r))) throw new Error('设备或会话数据格式无效');
    return rows;
  }
  function applyRefresh(previous, results, now) {
    const meta = {...previous.meta};
    const next = {...previous, meta};
    ['devices','sessions'].forEach((key,i) => {
      const ok = results[i].status === 'fulfilled';
      meta[key+'Ok'] = ok;
      if (ok) { next[key] = results[i].value; meta[key+'At'] = now; }
    });
    return next;
  }
  function buildRows(devices = [], sessions = [], users = [], meta = {}) {
    const rows = [], byId = new Map(), registeredKeys = new Set(), sessionRows = new Map();
    const names = new Map(users.map(u => [text(u.Id),text(u.Name)]));
    devices.forEach((d,i) => {
      // Emby 的 Id 是设备库记录编号；会话使用的是 ReportedDeviceId。
      const id = text(d.DeviceId || d.ReportedDeviceId || d.Id), recordId = text(d.Id);
      const key = recordId ? 'device:'+recordId : 'registered:'+i;
      if (registeredKeys.has(key)) return;
      registeredKeys.add(key);
      const row = {key, id, recordId, registered:true,
        name:text(d.Name || d.DeviceName) || '未命名设备',
        users:[text(d.LastUserName || d.UserName) || names.get(text(d.LastUserId || d.UserId)) || '未记录用户'],
        client:text(d.AppName || d.Client) || '未知客户端', version:text(d.AppVersion || d.Version),
        last:d.LastActivityDate || d.DateLastActivity || d.LastLoginDate || '', sessions:[]};
      rows.push(row); if (id) byId.set(id,[...(byId.get(id)||[]),row]);
    });
    sessions.forEach((s,i) => {
      const id = text(s.DeviceId), key = id || 'session:'+text(s.Id || i);
      const candidates = byId.get(key) || [];
      const matchingClient = candidates.filter(r => r.client === text(s.Client));
      let row = candidates.length === 1 ? candidates[0] : matchingClient.length === 1 ? matchingClient[0] : sessionRows.get(key);
      if (!row) {
        row = {key:'session:'+key,id,registered:false,name:text(s.DeviceName || s.Client) || '未命名设备',users:[],client:text(s.Client) || '未知客户端',version:text(s.ApplicationVersion),last:'',sessions:[]};
        rows.push(row); sessionRows.set(key,row);
      }
      row.sessions.push(s);
      row.users.push(text(s.UserName || s.User?.Name) || names.get(text(s.UserId)) || '未记录用户');
      const last = s.LastActivityDate || s.StartDate || '';
      if (stamp(last) > stamp(row.last)) row.last = last;
    });
    return rows.map(row => {
      row.users = unique(row.users).filter(v => v !== '未记录用户').sort((a,b)=>a.localeCompare(b,'zh-CN'));
      if (!row.users.length) row.users = ['未记录用户'];
      // 心跳时间持续变化，不用它重新排列同一设备内的会话。
      row.sessions.sort((a,b) => sessionKey(a).localeCompare(sessionKey(b)));
      const playing = row.sessions.filter(s => s.NowPlayingItem);
      row.status = meta.sessionsOk !== true ? 'unknown' : playing.some(s => !s.PlayState?.IsPaused) ? 'playing' : playing.length ? 'paused' : row.sessions.length ? 'session' : 'none';
      row.statusText = {unknown:'状态未知',playing:'播放中',paused:'已暂停',session:'有会话',none:'无当前会话'}[row.status];
      row.clients = unique([row.client,...row.sessions.map(s => text(s.Client))]);
      return row;
    });
  }
  function filterRows(rows, filters = {}) {
    const search = text(filters.search).toLocaleLowerCase();
    return rows.filter(r => (!filters.user || r.users.includes(filters.user)) &&
      (!filters.client || r.clients.includes(filters.client)) && (!filters.status || r.status === filters.status) &&
      (!filters.device || r.name === filters.device) &&
      (!search || [r.name,r.id,...r.users,...r.clients,r.version,...r.sessions.map(s=>s.NowPlayingItem?.Name)].join(' ').toLocaleLowerCase().includes(search)));
  }
  function sortRows(rows, order = 'recent') {
    return [...rows].sort((a,b) => {
      if (order === 'name') return a.name.localeCompare(b.name,'zh-CN',{numeric:true}) || a.key.localeCompare(b.key);
      if (order === 'user') return a.users.join().localeCompare(b.users.join(),'zh-CN') || a.name.localeCompare(b.name,'zh-CN');
      if (order === 'status') {
        const rank = {playing:0,paused:1,session:2,none:3,unknown:4};
        return rank[a.status]-rank[b.status] || stamp(b.last)-stamp(a.last);
      }
      if (!stamp(a.last) || !stamp(b.last)) return Boolean(stamp(b.last))-Boolean(stamp(a.last));
      return (order === 'old' ? 1 : -1)*(stamp(a.last)-stamp(b.last)) || a.key.localeCompare(b.key);
    });
  }
  function distribution(rows) {
    const counts = new Map();
    rows.forEach(r => counts.set(r.client,(counts.get(r.client)||0)+1));
    return [...counts].map(([name,count])=>({name,count})).sort((a,b)=>b.count-a.count || a.name.localeCompare(b.name));
  }
  function stableRows(rows, previous, order, reset = false) {
    const sorted=sortRows(rows,order);
    if(reset || !previous.length)return sorted;
    const remaining=new Map(sorted.map(r=>[r.key,r]));
    const result=[];
    previous.forEach(r=>{if(remaining.has(r.key)){result.push(remaining.get(r.key));remaining.delete(r.key);}});
    return result.concat([...remaining.values()]);
  }
  const sessionKey=s=>text(s.Id) || [s.DeviceId,s.UserId,s.Client,s.ApplicationVersion,s.StartDate].map(text).join('|');
  const nodeKey=node=>node.getAttribute?.('data-cc-key') || '';
  const sameNode=(a,b)=>a.nodeType===b.nodeType && a.nodeName===b.nodeName && nodeKey(a)===nodeKey(b);
  // 保留现有行、按钮和进度条，只更新变化的文字、属性与会话节点。
  function reconcile(parent, desired) {
    const old=[...parent.childNodes], used=new Set(), keyed=new Map(old.filter(nodeKey).map(n=>[nodeKey(n),n]));
    let cursor=parent.firstChild;
    [...desired.childNodes].forEach(fresh=>{
      const key=nodeKey(fresh);
      let node=key?keyed.get(key):old.find(n=>!used.has(n)&&sameNode(n,fresh));
      if(node && (used.has(node)||!sameNode(node,fresh)))node=null;
      if(!node)node=fresh.cloneNode(true);
      else if(node.nodeType===1){
        const preserveCopy=node.hasAttribute('data-cc-copy') && node.getAttribute('data-cc-copy')===fresh.getAttribute('data-cc-copy');
        [...node.attributes].forEach(a=>{if(!fresh.hasAttribute(a.name))node.removeAttribute(a.name);});
        [...fresh.attributes].forEach(a=>{if(node.getAttribute(a.name)!==a.value)node.setAttribute(a.name,a.value);});
        if(!preserveCopy)reconcile(node,fresh);
      }else if(node.nodeValue!==fresh.nodeValue)node.nodeValue=fresh.nodeValue;
      used.add(node);
      if(node!==cursor)parent.insertBefore(node,cursor);
      cursor=node.nextSibling;
    });
    old.forEach(n=>{if(!used.has(n))n.remove();});
  }
  function captureAnchor(list,scroller,keys) {
    if(!scroller || !scroller.scrollTop)return null;
    const viewport=scroller.getBoundingClientRect(), allowed=new Set(keys);
    const node=[...list.children].find(n=>{
      const box=n.getBoundingClientRect();
      return allowed.has(nodeKey(n))&&box.bottom>viewport.top&&box.top<viewport.bottom;
    });
    return node?{node,scroller,top:node.getBoundingClientRect().top,scrollTop:scroller.scrollTop}:null;
  }
  function restoreAnchor(anchor) {
    if(anchor?.node.isConnected && anchor.scroller.scrollTop===anchor.scrollTop){
      const delta=anchor.node.getBoundingClientRect().top-anchor.top;
      if(Math.abs(delta)>.5)anchor.scroller.scrollTop+=delta;
    }
  }
  function historyRanks(events = []) {
    const counts = new Map();
    events.forEach(e => {const name=text(e.device || e.player?.device);if(name && name !== '未知设备') counts.set(name,(counts.get(name)||0)+1);});
    return [...counts].map(([name,count])=>({name,count})).sort((a,b)=>b.count-a.count || a.name.localeCompare(b.name)).slice(0,10);
  }
  function time(value) { return stamp(value) ? new Date(value).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false}) : '未记录'; }
  function relative(value, now = Date.now()) {
    if (!stamp(value)) return '未记录活动时间';
    const seconds = Math.max(0,(now-stamp(value))/1000);
    return seconds<60?'刚刚':seconds<3600?Math.floor(seconds/60)+' 分钟前':seconds<86400?Math.floor(seconds/3600)+' 小时前':Math.floor(seconds/86400)+' 天前';
  }
  function playback(s, stale = false) {
    const item=s.NowPlayingItem;
    if (!item) return `<div class="cc-session-note" data-cc-key="${esc(sessionKey(s))}">${esc(s.Client || '未知客户端')}${s.ApplicationVersion ? ' · '+esc(s.ApplicationVersion) : ''} · 会话未返回播放内容</div>`;
    const ticks=Number(item.RunTimeTicks), pos=Number(s.PlayState?.PositionTicks);
    const known=Number.isFinite(ticks)&&ticks>0&&Number.isFinite(pos)&&pos>=0;
    const percent=known?Math.round(Math.min(1,pos/ticks)*100):null;
    const method={DirectPlay:'直接播放',DirectStream:'直接串流',Transcode:'转码播放'}[s.PlayState?.PlayMethod] || '播放方式未返回';
    const title=item.Type==='Episode' && item.SeriesName ? `${item.SeriesName} · 第 ${item.ParentIndexNumber ?? '—'} 季 第 ${item.IndexNumber ?? '—'} 集 · ${item.Name || ''}` : item.Name || '未记录影片名称';
    return `<div class="cc-playback" data-cc-key="${esc(sessionKey(s))}"><strong>${esc(title)}</strong><span>${stale?'上次会话信息 · ':''}${s.PlayState?.IsPaused?'已暂停 · ':''}${esc(method)}${percent!=null?' · '+percent+'%':' · 进度未返回'}</span>${known?`<div class="cc-progress" aria-label="播放进度 ${percent}%"><i style="width:${percent}%"></i></div>`:''}</div>`;
  }
  const paths={device:'<rect x="3" y="4" width="18" height="13" rx="2"/><path d="M8 21h8m-4-4v4"/>',sessions:'<path d="M5 12a7 7 0 0 1 14 0M2 12a10 10 0 0 1 20 0M8 12a4 4 0 0 1 8 0"/><circle cx="12" cy="17" r="1"/>',play:'<path d="m9 5 11 7-11 7z"/>',apps:'<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>',search:'<circle cx="10" cy="10" r="6"/><path d="m15 15 5 5"/>',copy:'<rect x="8" y="8" width="12" height="13" rx="2"/><path d="M15 8V3H3v12h5"/>'};
  const icon = name => `<svg viewBox="0 0 24 24" aria-hidden="true">${paths[name] || paths.device}</svg>`;
  function rowHtml(r, stale) {
    return `<article class="cc-device" data-cc-key="${esc(r.key)}" data-state="${r.status}"><span class="cc-device-icon">${icon('device')}</span><div class="cc-identity"><strong>${esc(r.name)}</strong><span>${r.registered?'登记设备':'仅有会话记录'}</span><span class="cc-device-id">编号 ${esc(r.id || '未返回')}${r.id?`<button type="button" data-cc-copy="${esc(r.id)}" aria-label="复制 ${esc(r.name)} 的设备编号" title="复制编号">${icon('copy')}</button>`:''}</span></div><div class="cc-user"><strong>${esc(r.users.join('、'))}</strong><span>${esc(r.client)}${r.version?' · '+esc(r.version):''}</span>${r.sessions.length>1?`<span>${r.sessions.length} 条当前会话</span>`:''}</div><div class="cc-session"><span class="cc-state is-${r.status}"><i></i>${r.statusText}</span>${r.sessions.length?r.sessions.map(s=>playback(s,stale)).join(''):`<span class="cc-session-note">${stale?'会话读取失败，当前状态无法确认':'会话列表未返回此设备'}</span>`}</div><div class="cc-last"><strong>${relative(r.last)}</strong><time>${esc(time(r.last))}</time></div></article>`;
  }
  const exported={normalize,applyRefresh,buildRows,filterRows,sortRows,stableRows,reconcile,captureAnchor,restoreAnchor,distribution,historyRanks,relative,playback,rowHtml};
  if(typeof module==='object'&&module.exports){module.exports=exported;return;}
  const workspace=document.getElementById('client-workspace');if(!workspace)return;
  workspace.innerHTML=`<section class="cc-overview" aria-label="终端统计"><div class="page-toolbar cc-overview-toolbar"><span class="page-toolbar-note">设备记录与会话状态</span><div class="cc-sync"><span id="cc-updated" role="status">等待同步</span><button id="cc-refresh" class="vm-refresh-btn" type="button">刷新设备</button></div></div><div id="cc-metrics" class="cc-metrics"></div><div class="cc-source"><span id="cc-source">等待连接媒体服务器</span><span>会话不代表设备始终在线</span></div></section><div class="cc-charts"><section class="cc-chart"><header><div><h3>客户端分布</h3><p>按设备记录统计 · 点击图例筛选</p></div><span id="cc-client-count"></span></header><div class="cc-distribution"><div id="cc-donut"></div><div id="cc-legend"></div></div></section><section class="cc-chart"><header><div><h3>设备活跃排行</h3><p id="cc-rank-basis">按已读取播放事件、设备名称归类</p></div><span>前 10 名</span></header><div id="cc-ranks" class="cc-ranks"></div></section></div><section class="cc-records"><div class="cc-toolbar"><label class="cc-search">${icon('search')}<input id="cc-search" type="search" aria-label="搜索用户、设备或客户端" placeholder="搜索用户、设备、编号或客户端"></label><select id="cc-user" aria-label="筛选用户"><option value="">全部用户</option></select><select id="cc-client" aria-label="筛选客户端"><option value="">全部客户端</option></select><select id="cc-status" aria-label="筛选会话状态"><option value="">全部状态</option><option value="playing">播放中</option><option value="paused">已暂停</option><option value="session">有会话</option><option value="none">无当前会话</option><option value="unknown">状态未知</option></select><select id="cc-sort" aria-label="设备排序"><option value="recent">最近活动优先</option><option value="old">最早活动优先</option><option value="name">设备名称排序</option><option value="user">用户名称排序</option><option value="status">播放状态优先</option></select><button id="cc-reset" type="button">重置</button></div><div id="cc-filters" class="cc-filters"></div><div id="cc-warning" class="cc-warning" role="status" hidden></div><header class="cc-list-head"><div><h3>设备明细 <span id="cc-count"></span></h3><p>会话按设备编号关联；自动刷新保持顺序，手动刷新重新排序</p></div><span id="cc-shown"></span></header><div class="cc-columns" aria-hidden="true"><span>设备名称 / 编号</span><span>关联用户 / 客户端</span><span>会话状态 / 播放内容</span><span>最后活动</span></div><div id="cc-list"></div><div id="cc-empty" class="cc-empty" hidden></div><footer><span id="cc-foot"></span><button id="cc-more" type="button" hidden>显示更多设备</button></footer><div id="cc-sentinel"></div></section>`;
  const $=id=>document.getElementById(id);
  const state={app:null,api:null,device:'',shown:50,signature:'',rows:[],selected:[],reorderOnRefresh:false,deviceSnapshot:false,requestedUser:''};
  const htmlCache=new WeakMap();
  function updateHtml(id,html){
    const node=$(id);if(htmlCache.get(node)===html)return;
    const template=document.createElement('template');template.innerHTML=html;
    reconcile(node,template.content);htmlCache.set(node,html);
  }
  function options(id,values,label) {
    if(id==='cc-user' && state.requestedUser)values=unique([...values,state.requestedUser]).sort((a,b)=>a.localeCompare(b,'zh-CN'));
    const node=$(id), value=node.value, signature=JSON.stringify(values);
    if(node.dataset.options===signature)return;
    node.dataset.options=signature;node.innerHTML=`<option value="">${label}</option>`+values.map(v=>`<option value="${esc(v)}">${esc(v)}</option>`).join('');node.value=values.includes(value)?value:'';
  }
  const palette=['#608aef','#9181dd','#43bfa7','#e0ac62','#7bacd1','#b392ca','#92a6c2'];
  function charts(rows,app) {
    const dist=distribution(rows), total=rows.length;
    $('cc-client-count').textContent=dist.length+' 类';
    let offset=0;
    const segments=dist.map((d,i)=>{const start=offset;offset+=d.count/Math.max(total,1)*100;return `${palette[i%palette.length]} ${start}% ${offset}%`;});
    updateHtml('cc-donut',`<div class="cc-ring" style="--cc-ring:${segments.length?'conic-gradient('+segments.join(',')+')':'#e9eff8'}" role="img" aria-label="${total} 条设备记录，${dist.length} 类客户端"><div><strong>${total}</strong><span>设备记录</span></div></div>`);
    updateHtml('cc-legend',dist.map((d,i)=>`<button type="button" data-cc-client="${esc(d.name)}" aria-pressed="${$('cc-client').value===d.name}"><i style="background:${palette[i%palette.length]}"></i><span>${esc(d.name)}</span><b>${d.count}</b><small>${total?Math.round(d.count/total*100):0}%</small></button>`).join('')||'<p class="cc-muted">尚无客户端数据</p>');
    const events=app.playbackHistoryRows||[], ranks=historyRanks(events), max=Math.max(1,...ranks.map(r=>r.count));
    $('cc-rank-basis').textContent=`已读取 ${events.length} 条播放事件 · 按设备名称归类${app.playbackHistoryError?' · 上次记录':''}`;
    updateHtml('cc-ranks',ranks.map((r,i)=>`<button type="button" data-cc-device="${esc(r.name)}" aria-pressed="${state.device===r.name}"><em>${String(i+1).padStart(2,'0')}</em><span><strong>${esc(r.name)}</strong><i><b style="width:${r.count/max*100}%"></b></i></span><small>${r.count} 条事件</small></button>`).join('')||'<p class="cc-muted">暂无可归类的播放事件</p>');
  }
  function render(app,api) {
    state.app=app;state.api=api;
    const meta=app.clientControlMeta||{}, rows=buildRows(app.devices,app.sessions,app.users,meta);state.rows=rows;
    const f={search:$('cc-search').value,user:$('cc-user').value,client:$('cc-client').value,status:$('cc-status').value,device:state.device};
    options('cc-user',unique(rows.flatMap(r=>r.users)).sort((a,b)=>a.localeCompare(b,'zh-CN')),'全部用户');
    options('cc-client',unique(rows.flatMap(r=>r.clients)).sort(),'全部客户端');
    f.user=$('cc-user').value;f.client=$('cc-client').value;
    const signature=JSON.stringify({...f,sort:$('cc-sort').value}), changed=signature!==state.signature;
    if(changed){state.signature=signature;state.shown=50;}
    const manual=state.reorderOnRefresh&&!app.clientControlLoading;
    if(manual)state.reorderOnRefresh=false;
    // 首次设备库返回后完成初始排序；后续会话心跳保持阅读顺序。
    const firstSnapshot=!state.deviceSnapshot&&Boolean(meta.devicesAt);
    state.deviceSnapshot=state.deviceSnapshot||Boolean(meta.devicesAt);
    state.selected=stableRows(filterRows(rows,f),state.selected,$('cc-sort').value,changed||manual||firstSnapshot);
    const visible=state.selected.slice(0,state.shown);
    const anchor=!changed&&!manual?captureAnchor($('cc-list'),document.querySelector('.main-content'),visible.map(r=>r.key)):null;
    const registered=new Set(rows.filter(r=>r.registered).map(r=>r.key)).size;
    const playing=(app.sessions||[]).filter(s=>s.NowPlayingItem&&!s.PlayState?.IsPaused).length;
    const clients=distribution(rows).filter(d=>d.name!=='未知客户端').length;
    updateHtml('cc-metrics',[['登记设备',meta.devicesAt?registered:'—','device','来自媒体服务器设备库'],['当前会话',meta.sessionsOk?(app.sessions||[]).length:'—','sessions','会话数 · 不等于在线设备数'],['正在播放',meta.sessionsOk?playing:'—','play','正在播放且未暂停的会话'],['客户端种类',(meta.devicesAt || meta.sessionsAt)?clients:'—','apps','按软件名称归类']].map(([label,value,name,hint])=>`<article class="cc-metric">${icon(name)}<div><span>${label}</span><strong>${value}</strong><small>${hint}</small></div></article>`).join(''));
    $('cc-source').textContent=meta.devicesOk?(meta.sessionsOk?'来源：媒体服务器设备库与会话':'来源：媒体服务器设备库'):meta.devicesAt?'保留上次设备记录':meta.sessionsOk?(meta.devicesOk===false?'设备库暂不可用 · 显示会话记录':'正在读取设备库 · 已返回会话记录'):'等待读取设备与会话';
    $('cc-updated').textContent=app.clientControlLoading?'正在刷新…':meta.sessionsAt?`会话更新于 ${new Date(meta.sessionsAt).toLocaleTimeString('zh-CN',{hour12:false})}`:'等待同步';
    $('cc-refresh').disabled=Boolean(app.clientControlLoading);$('cc-refresh').classList.toggle('is-loading',Boolean(app.clientControlLoading));$('cc-refresh').setAttribute('aria-busy',String(Boolean(app.clientControlLoading)));
    const warnings=[];
    if(meta.devicesOk===false)warnings.push('设备库读取失败，已保留上次设备记录');
    if(meta.sessionsOk===false)warnings.push('会话读取失败，当前状态无法确认；播放信息为上次返回内容');
    if(!app.config?.serverUrl||!app.config?.apiKey)warnings.push('请先在媒体库配置中连接服务器');
    $('cc-warning').textContent=warnings.join('。')+(warnings.length?'。':'');$('cc-warning').hidden=!warnings.length;
    charts(rows,app);
    const chips=[['user',f.user],['client',f.client],['status',f.status?$('cc-status').selectedOptions[0].textContent:''],['device',f.device]];
    updateHtml('cc-filters',chips.filter(([,v])=>v).map(([key,value])=>`<button type="button" data-cc-clear="${key}" aria-label="清除筛选 ${esc(value)}">${esc(value)} <span>×</span></button>`).join(''));
    $('cc-count').textContent=`${state.selected.length} 条`;$('cc-shown').textContent=`显示 ${visible.length} / ${state.selected.length}`;
    updateHtml('cc-list',visible.map(r=>rowHtml(r,meta.sessionsOk!==true)).join(''));
    $('cc-empty').hidden=Boolean(visible.length);$('cc-empty').textContent=app.clientControlLoading?'正在读取设备…':rows.length?'当前筛选条件下没有设备，可清除条件或重置。':'暂无设备记录，连接媒体服务器后点击刷新设备。';
    $('cc-foot').textContent=`${registered} 条登记设备 · ${rows.filter(r=>!r.registered).length} 条仅有会话记录${meta.devicesAt?' · 设备库更新于 '+new Date(meta.devicesAt).toLocaleTimeString('zh-CN',{hour12:false}):''}`;
    $('cc-more').hidden=visible.length>=state.selected.length;
    restoreAnchor(anchor);
  }
  const rerender=()=>state.app&&render(state.app,state.api);
  ['cc-user','cc-client','cc-status','cc-sort'].forEach(id=>$(id).addEventListener('change',rerender));
  $('cc-search').addEventListener('input',rerender);
  $('cc-user').addEventListener('change',()=>{state.requestedUser='';});
  $('cc-reset').onclick=()=>{['cc-user','cc-client','cc-status','cc-search'].forEach(id=>$(id).value='');$('cc-sort').value='recent';state.device='';state.signature='';state.requestedUser='';rerender();};
  $('cc-refresh').onclick=()=>{state.reorderOnRefresh=true;state.api?.refresh();};
  const more=()=>{if(state.shown<state.selected.length){state.shown+=50;rerender();}};
  $('cc-more').onclick=more;
  workspace.addEventListener('click',async e=>{
    const client=e.target.closest('[data-cc-client]');if(client){$('cc-client').value=$('cc-client').value===client.dataset.ccClient?'':client.dataset.ccClient;rerender();}
    const device=e.target.closest('[data-cc-device]');if(device){state.device=state.device===device.dataset.ccDevice?'':device.dataset.ccDevice;rerender();}
    const clear=e.target.closest('[data-cc-clear]');if(clear){if(clear.dataset.ccClear==='device')state.device='';else $('cc-'+clear.dataset.ccClear).value='';rerender();}
    const copy=e.target.closest('[data-cc-copy]');if(copy){try{if(navigator.clipboard?.writeText)await navigator.clipboard.writeText(copy.dataset.ccCopy);else{const input=document.createElement('textarea');input.value=copy.dataset.ccCopy;workspace.append(input);input.select();const ok=document.execCommand('copy');input.remove();if(!ok)throw new Error('复制失败');}copy.innerHTML='<span>已复制</span>';setTimeout(()=>{if(copy.isConnected)copy.innerHTML=icon('copy');},1600);}catch{copy.innerHTML='<span>请手动复制</span>';}}
  });
  if(typeof IntersectionObserver!=='undefined')new IntersectionObserver(entries=>{if(entries.some(e=>e.isIntersecting)&&document.getElementById('view-client-control').classList.contains('active'))more();},{root:document.querySelector('.main-content'),rootMargin:'100px'}).observe($('cc-sentinel'));
  function showUser(name) {
    state.requestedUser=text(name);
    ['cc-user','cc-client','cc-status','cc-search'].forEach(id=>$(id).value='');
    state.device='';state.signature='';$('cc-sort').value='recent';
    rerender();$('cc-user').value=state.requestedUser;rerender();
  }
  root.VMClientControl={...exported,render,showUser};
})(typeof window !== 'undefined' ? window : globalThis);
