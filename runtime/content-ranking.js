/* Content ranking owns its view; the existing authenticated backend owns aggregation. */
(function (root, factory) {
  const api = factory();
  if (typeof module === 'object' && module.exports) module.exports = api;
  else api.mount();
})(typeof window === 'undefined' ? globalThis : window, function () {
  'use strict';
  const number = value => Number.isFinite(Number(value)) ? Math.max(0, Number(value)) : 0;
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  function normalize(item) {
    return {...item, id:String(item.id || item.itemId || ''), name:String(item.name || item.title || '未命名作品'),
      playCount:number(item.playCount), duration:number(item.duration ?? item.totalDurationMinutes), estimatedPlayCount:number(item.estimatedPlayCount)};
  }
  function ranked(items, sortBy, query = '') {
    const key = query.trim().toLocaleLowerCase();
    const primary = sortBy === 'duration' ? 'duration' : 'playCount';
    const secondary = primary === 'duration' ? 'playCount' : 'duration';
    return items.map(normalize).sort((a,b) => b[primary]-a[primary] || b[secondary]-a[secondary] || a.id.localeCompare(b.id))
      .map((item,index) => ({...item,rank:index+1})).filter(item => !key || item.name.toLocaleLowerCase().includes(key));
  }
  function detailSelection(items, sortBy, query, id) {
    const matches=ranked(items,sortBy,query);
    const rows=matches.some(item=>item.id===id)?matches:ranked(items,sortBy);
    return {items:rows,index:rows.findIndex(item=>item.id===id)};
  }
  function embyDetailUrl(base, item) {
    const id=String(item.itemId || item.id || '');
    if(!id || /^(title|movie|series):/.test(id))return '';
    try {
      const url=new URL(base);
      if(!['http:','https:'].includes(url.protocol))return '';
      url.pathname=url.pathname.replace(/\/emby\/?$/i,'').replace(/\/$/,'')+'/web/index.html';
      url.search='';url.hash='!/item?id='+encodeURIComponent(id);return url.href;
    } catch(_){return '';}
  }
  function dailySeries(rows, days=30, minDate='') {
    const valid=(rows||[]).filter(row=>/^\d{4}-\d{2}-\d{2}$/.test(row.date||'')&&Number.isFinite(Date.parse(row.date+'T00:00:00Z'))).sort((a,b)=>a.date.localeCompare(b.date));
    if(!valid.length)return [];
    const end=Date.parse(valid.at(-1).date+'T00:00:00Z'),byDate=new Map(valid.map(row=>[row.date,row]));
    return Array.from({length:days},(_,i)=>{const date=new Date(end-(days-1-i)*86400000).toISOString().slice(0,10);return {date,playCount:0,durationMinutes:0,...byDate.get(date)};}).filter(row=>!minDate||row.date>=minDate.slice(0,10));
  }
  function posterAccent(pixels) {
    const bins=new Map();
    for(let i=0;i<pixels.length;i+=4){const [r,g,b,a]=pixels.slice(i,i+4),max=Math.max(r,g,b),min=Math.min(r,g,b);if(a<180||max<35||min>225||max-min<18)continue;
      const key=[r>>5,g>>5,b>>5].join(','),entry=bins.get(key)||{weight:0,r:0,g:0,b:0},weight=(max-min)/255;
      entry.weight+=weight;entry.r+=r*weight;entry.g+=g*weight;entry.b+=b*weight;bins.set(key,entry);
    }
    const best=[...bins.values()].sort((a,b)=>b.weight-a.weight)[0],rgb=best?['r','g','b'].map(k=>Math.round(best[k]/best.weight)):[76,127,222];
    const scale=best?Math.max(145/Math.max(...rgb),Math.min(1,220/Math.max(...rgb))):1;const toned=best?rgb.map(c=>Math.min(220,Math.round(c*scale))):rgb;
    return {rgb:toned.join(' '),ink:toned.map(c=>Math.round(c*.55)).join(' ')};
  }
  function createLoader(fetcher) {
    let generation = 0, controller;
    return {
      async load(url, accept, reject, finish) {
        const current = ++generation;
        controller?.abort(); controller = new AbortController();
        try {
          const response = await fetcher(url, {signal:controller.signal,cache:'no-store',headers:{Accept:'application/json'}});
          const payload = await response.json();
          if (!response.ok || !payload.ok) throw new Error(payload.error || '读取榜单失败');
          if (current === generation) accept(payload);
        } catch (error) { if (current === generation && error.name !== 'AbortError') reject(error); }
        finally { if (current === generation) finish(); }
      },
      cancel() { generation++; controller?.abort(); }
    };
  }
  function mount() {
    const host = document.getElementById('view-content-ranking');
    if (!host) return;
    const old = host.querySelector('.dashboard-grid'); if (old) old.hidden = true;
    const app = document.createElement('div');app.id='cr-app';host.append(app);
    app.innerHTML = `
      <div class="cr-workspace-toolbar"><div class="cr-workspace-caption"><i aria-hidden="true"></i>内容排行面板 <small>发现值得重温的作品</small></div><div class="cr-refresh-area"><span id="cr-updated">等待同步</span><button id="cr-refresh" class="vm-refresh-btn" type="button"><span>刷新榜单</span></button></div></div>
      <p id="cr-status" class="cr-status" role="status" aria-live="polite"></p>
      <div class="cr-workspace-grid"><aside class="cr-sidebar" aria-label="榜单统计概况">
        <section class="cr-overview"><div><span>上榜作品</span><small id="cr-period-label">已采集记录</small></div><strong id="cr-total-works">—</strong><p id="cr-scope-label">全部用户</p><div class="cr-overview-stats"><div><span>播放事件</span><strong id="cr-total-plays">—</strong></div><div><span>累计时长</span><strong id="cr-total-duration">—</strong></div></div><p class="cr-stat-note">累计时长可能含媒体片长估算，非实际观看时长。</p></section>
        <section class="cr-side-context"><strong>当前榜单</strong><p id="cr-context"></p><p>电影按作品、剧集按系列汇总。搜索与海报墙仅覆盖接口返回的榜单作品。</p></section>
        <details class="cr-method" open><summary>统计范围与数据说明 <span id="cr-coverage-short"></span></summary><div id="cr-coverage"></div></details>
      </aside><div class="cr-results-panel">
        <section class="cr-controls" aria-label="排行榜筛选"><div class="cr-segment" role="group" aria-label="媒体类型"><i aria-hidden="true"></i><button data-category="global" aria-pressed="true" type="button">全部</button><button data-category="movie" aria-pressed="false" type="button">电影</button><button data-category="series" aria-pressed="false" type="button">剧集</button></div><div class="cr-selectors"><label><span>统计范围</span><select id="cr-period"><option value="all">已采集记录</option><option value="7d">近 7 天</option><option value="30d">近 30 天</option><option value="year">本年</option></select></label><label><span>观看用户</span><select id="cr-scope"><option value="all">全部用户</option></select></label><label><span>排序依据</span><select id="cr-sort"><option value="playCount">播放次数</option><option value="duration">累计时长</option></select></label><button id="cr-reset" type="button">重置筛选</button></div></section>
        <section id="cr-spotlight" class="cr-spotlight" aria-label="榜单前三名"></section>
        <section class="cr-catalog"><header class="cr-catalog-head"><div><h2>完整榜单 <small id="cr-count"></small></h2></div><div class="cr-catalog-tools"><label class="cr-search"><svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="10" cy="10" r="6"/><path d="m15 15 5 5"/></svg><input id="cr-search" type="search" placeholder="搜索当前榜单作品…" aria-label="搜索当前榜单作品"></label><div class="cr-layout-toggle" role="group" aria-label="榜单展示方式"><button data-cr-layout="cards" type="button" aria-pressed="true">海报墙</button><button data-cr-layout="compact" type="button" aria-pressed="false">紧凑列表</button></div></div></header><div class="cr-columns" aria-hidden="true"><span>排名 / 作品</span><span>播放次数</span><span>累计时长</span><span>最近播放</span><span></span></div><div id="cr-list"></div><footer class="cr-pagination"><span id="cr-page-label"></span><div><button id="cr-prev" type="button" aria-label="上一页">←</button><button id="cr-next" type="button" aria-label="下一页">→</button></div></footer></section>
      </div></div>`;
    const $ = id => app.querySelector('#cr-'+id);
    const state = {layout:'cards',visibleLimit:36,category:'global',period:'all',scope:'all',sortBy:'playCount',query:'',page:1,items:[],payload:null,loading:false,error:'',key:'',server:'',active:false,first:true,timer:0,dialogItem:null};
    const cache=new Map(), loader=createLoader(window.fetch.bind(window));
    const reduced=()=>window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const count=value=>number(value).toLocaleString('zh-CN');
    const duration=value=>value>=60?`${(value/60).toFixed(1)} 小时`:`${Math.round(value)} 分钟`;
    const date=value=>value&&Number.isFinite(Date.parse(value))?new Date(value).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}):'暂无记录';
    const type=item=>item.type==='movie'?'电影':item.type==='series'?'剧集':'其他';
    const periodLabel=()=>({'all':'已采集记录','7d':'近 7 天','30d':'近 30 天','year':'本年'})[state.period];
    function image(item, extra='', deferred=false) {
      const url=String(item.imageUrl || item.posterUrl || '');
      let safe='';try {const u=new URL(url,location.href);if(url&&['http:','https:'].includes(u.protocol))safe=u.href;}catch(_){}
      return `<span class="cr-poster ${extra}"><span class="cr-poster-fallback" aria-hidden="true">${esc(item.name.slice(0,1))}</span>${safe?`<img ${deferred?'data-artwork':'src'}="${esc(safe)}" alt="${esc(item.name)} 海报" loading="lazy" decoding="async" referrerpolicy="no-referrer">`:''}</span>`;
    }
    function imageFallback(container) {container.querySelectorAll('img:not([data-artwork])').forEach(img=>img.addEventListener('error',()=>img.remove(),{once:true}));}
    const all=()=>ranked(state.items,state.sortBy);
    function topCard(item,index) {
      return `<button type="button" class="cr-feature ${index===0?'cr-champion':'cr-runner'}" data-item="${esc(item.id)}"><span class="cr-feature-art">${image(item)}</span><span class="cr-feature-copy"><span class="cr-rank-label">${index===0?'TOP 01 · 本期焦点':`TOP ${String(index+1).padStart(2,'0')}`}</span><strong>${esc(item.name)}</strong><span class="cr-feature-meta">${type(item)}${item.year?' · '+esc(item.year):''}</span>${index===0?`<span class="cr-feature-description">${esc(item.overview || '从每一次播放中，发现值得重温的作品。')}</span>`:''}<span class="cr-feature-metrics"><span><b>${count(item.playCount)}</b> 次播放</span><span>${duration(item.duration)}</span></span><span class="cr-feature-open">查看作品详情 <i>↗</i></span></span><span class="cr-feature-number" aria-hidden="true">${String(index+1).padStart(2,'0')}</span></button>`;
    }
    let topSignature='';
    function renderTop() {
      const items=all().slice(0,3), signature=JSON.stringify(items);
      if(signature===topSignature)return;topSignature=signature;
      $('spotlight').innerHTML=items.length?topCard(items[0],0)+`<div class="cr-runners">${items.slice(1).map((item,i)=>topCard(item,i+1)).join('')}${items.length===1?'<div class="cr-quiet">下一部上榜作品，等待你的发现。</div>':''}</div>`:'';
      $('spotlight').hidden=!items.length;imageFallback($('spotlight'));
    }
    function tween(element, from, to) {
      if(reduced()||from===to)return;
      const start=performance.now();let frame;
      const step=now=>{if(!element.isConnected)return;const p=Math.min(1,(now-start)/260);element.textContent=count(Math.round(from+(to-from)*(1-Math.pow(1-p,3))));if(p<1)frame=requestAnimationFrame(step);};
      frame=requestAnimationFrame(step);
    }
    let posterObserver;
    function renderList() {
      posterObserver?.disconnect();
      app.dataset.layout=state.layout;
      app.querySelectorAll('[data-cr-layout]').forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.crLayout===state.layout)));
      const matching=ranked(state.items,state.sortBy,state.query),pageSize=20,pages=Math.max(1,Math.ceil(matching.length/pageSize));state.page=Math.min(state.page,pages);
      const items=matching.slice((state.page-1)*pageSize,state.page*pageSize);
      $('count').textContent=`${matching.length} 部${number(state.payload?.summary?.itemCount)>state.items.length?' · 展示前 '+state.items.length+' 名':''}`;
      if(state.layout==='cards' && matching.length) {
        const focused=document.activeElement?.closest('#cr-list [data-item]')?.dataset.item;
        const visible=matching.slice(0,state.visibleLimit);
        $('list').innerHTML=`<div class="cr-poster-grid">${visible.map(item=>`<button type="button" class="cr-poster-card" data-item="${esc(item.id)}" aria-label="第 ${item.rank} 名，${esc(item.name)}，查看详情" aria-haspopup="dialog">
          <span class="cr-card-art">${image(item)}<span class="cr-card-rank ${item.rank<=3?'is-podium':''}">${String(item.rank).padStart(2,'0')}</span><span class="cr-card-identity"><strong>${esc(item.name)}</strong><small>${type(item)}${item.year?' · '+esc(item.year):''}</small></span><span class="cr-card-open">查看作品详情 ↗</span></span>
          <span class="cr-card-metrics"><span><b>${count(item.playCount)}</b> 次播放</span><span>${duration(item.duration)}${item.estimatedPlayCount?' · 含估算':''}</span><small>最近 ${date(item.lastPlayed)}</small></span>
        </button>`).join('')}</div>${matching.length>visible.length?`<button type="button" class="cr-load-more" data-cr-more>继续加载 · ${visible.length} / ${matching.length} 部</button>`:`<p class="cr-list-end">已展示 ${matching.length} 部榜单作品</p>`}`;
        imageFallback($('list'));
        if(focused) [...$('list').querySelectorAll('[data-item]')].find(button=>button.dataset.item===focused)?.focus({preventScroll:true});
        const more=$('list').querySelector('[data-cr-more]');
        if(more && typeof IntersectionObserver!=='undefined') {
          posterObserver=new IntersectionObserver(records=>{
            if(state.active && more.isConnected && !dialog.open && records.some(record=>record.isIntersecting)) {state.visibleLimit+=36;renderList();}
          },{rootMargin:'160px'});posterObserver.observe(more);
        }
        return;
      }
      const focused=document.activeElement?.closest('#cr-list .cr-row')?.dataset.item;
      const previous=new Map([...$('list').querySelectorAll('.cr-row')].map(row=>[row.dataset.item,{row,rect:row.getBoundingClientRect(),value:number(row.dataset.value),meter:row.querySelector('.cr-meter i')?.style.width}]));
      const fragment=document.createDocumentFragment();const max=Math.max(1,...all().map(item=>state.sortBy==='duration'?item.duration:item.playCount));
      items.forEach((item,index)=>{
        const old=previous.get(item.id);const row=old?.row || document.createElement('button');row.type='button';row.className='cr-row';row.dataset.item=item.id;
        row.setAttribute('aria-label',`第 ${item.rank} 名，${item.name}，查看详情`);
        const markup=`<span class="cr-row-main"><span class="cr-position ${item.rank<=3?'is-podium':''}">${String(item.rank).padStart(2,'0')}</span>${image(item)}<span class="cr-row-title"><strong>${esc(item.name)}</strong><small>${type(item)}${item.year?' · '+esc(item.year):''}</small></span></span><span class="cr-plays"><b data-value>${count(item.playCount)}</b><small>次播放</small><span class="cr-meter"><i style="width:${Math.max(2,Math.round((state.sortBy==='duration'?item.duration:item.playCount)/max*100))}%"></i></span></span><span class="cr-duration">${duration(item.duration)}${item.estimatedPlayCount?'<small>含估算</small>':''}</span><span class="cr-date">${date(item.lastPlayed)}</span><span class="cr-row-arrow" aria-hidden="true">↗</span>`;
        const changed=row._markup!==markup;
        if(changed){row.innerHTML=markup;row._markup=markup;imageFallback(row);}
        row.dataset.value=item.playCount;fragment.append(row);
        row._old=old;row._index=index;row._changed=changed;
      });
      if(!items.length){const empty=document.createElement('div');empty.className='cr-empty';empty.innerHTML=state.loading&&!state.items.length?'<div class="cr-skeleton"></div><strong>正在整理播放榜单</strong><span>首次读取可能需要一点时间</span>':state.error&&!state.items.length?'<strong>暂时无法读取榜单</strong><span>请检查连接后重试，错误原因见上方提示。</span>':state.query?'<strong>没有匹配的作品</strong><span>试试其他片名，或清空搜索条件。</span>':'<strong>这个范围还没有播放记录</strong><span>可以切换时间范围或观看用户。</span>';fragment.append(empty);}
      $('list').replaceChildren(fragment);
      if(focused) [...$('list').children].find(row=>row.dataset.item===focused)?.focus({preventScroll:true});
      [...$('list').children].forEach(row=>{
        if(!row.classList.contains('cr-row')||reduced())return;
        const old=row._old,rect=row.getBoundingClientRect();
        if(old){const dy=old.rect.top-rect.top;if(Math.abs(dy)>1)row.animate([{transform:`translateY(${dy}px)`},{transform:'translateY(0)'}],{duration:260,easing:'cubic-bezier(.2,.8,.2,1)'});if(row._changed){tween(row.querySelector('[data-value]'),old.value,number(row.dataset.value));const meter=row.querySelector('.cr-meter i');const width=meter?.style.width;if(meter&&old.meter&&old.meter!==width){meter.style.width=old.meter;requestAnimationFrame(()=>{if(meter.isConnected)meter.style.width=width;});}}}
        else row.animate([{opacity:0,transform:'translateY(6px)'},{opacity:1,transform:'translateY(0)'}],{duration:220,delay:Math.min(row._index*25,125),fill:'backwards'});
        delete row._old;
      });
      $('page-label').textContent=matching.length?`第 ${state.page} / ${pages} 页 · 每页 ${pageSize} 部`:'基于已采集的播放记录';$('prev').disabled=state.page<=1;$('next').disabled=state.page>=pages;
    }
    function renderCoverage() {
      const c=state.payload?.coverage;
      $('coverage-short').textContent=c?.availableStart?`${date(c.availableStart)} — ${date(c.availableEnd)}`:'';
      $('coverage').innerHTML=`<p>统计来源为 Emby 活动日志，最多读取最近 ${count(c?.logLimit||2000)} 条。日志可能不完整，榜单不代表完整历史或实际完整观影次数。</p><p>当前范围：${periodLabel()}${c?.requestedStart?'，起始 '+esc(new Date(c.requestedStart).toLocaleString('zh-CN')):''}。${c?.partial?'已获取记录未覆盖整个所选时间段。':''}${c?.limitReached?'已达到日志采集上限。':''}</p><p>累计时长在日志缺少时长时使用媒体片长估算；不同于实际观看时长。电影按作品、剧集按系列汇总。${number(state.payload?.summary?.itemCount)>state.items.length?'接口仅返回当前排序的前 '+state.items.length+' 部，搜索限于这些作品。':''}</p>`;
    }
    function render() {
      app.dataset.sort=state.sortBy;app.setAttribute('aria-busy',String(state.loading));$('refresh').disabled=state.loading;$('refresh').classList.toggle('is-loading',state.loading);
      $('refresh').querySelector('span').textContent=state.loading?'更新中':'刷新榜单';
      $('status').textContent=state.error?(state.items.length?'更新失败，保留上次结果：':'读取失败：')+state.error:state.loading?'正在更新榜单…':state.payload?.warning||'';
      $('status').classList.toggle('is-error',!!state.error);$('status').hidden=!$('status').textContent;
      $('updated').textContent=state.payload?`${date(state.payload.generatedAt)} 更新${state.payload.cached?' · 缓存':''}`:'等待同步';
      const summary=state.payload?.summary;
      $('total-works').textContent=summary?count(summary.itemCount):'—';
      $('total-plays').textContent=summary?count(summary.playCount):'—';
      $('total-duration').textContent=summary?duration(number(summary.durationMinutes)):'—';
      $('period-label').textContent=periodLabel();
      $('scope-label').textContent=$('scope').selectedOptions[0]?.textContent||'全部用户';
      $('context').textContent=`${state.sortBy==='duration'?'按累计时长':'按播放次数'}排序 · 已载入 ${state.items.length} 部`;
      renderTop();renderList();renderCoverage();
    }
    function connected(){return typeof isAdminReady==='function'&&isAdminReady()&&!!appState.config?.serverUrl&&!!appState.config?.apiKey;}
    function queryKey(){return JSON.stringify([appState.config.serverUrl,state.period,state.scope,state.category,state.sortBy]);}
    async function refresh(manual=false) {
      if(!connected()){loader.cancel();state.loading=false;state.items=[];state.payload=null;state.error='请先在媒体库配置中连接服务器。';render();return;}
      const server=appState.config.serverUrl+'\n'+appState.config.apiKey;
      if(state.server!==server){cache.clear();extrasCache.clear();accentCache.clear();state.items=[];state.payload=null;state.server=server;}
      const key=queryKey();
      if(state.key!==key){const cached=cache.get(key);state.payload=cached||null;state.items=(cached?.items||[]).map(normalize);state.page=1;state.visibleLimit=36;state.key=key;}
      state.loading=true;state.error='';render();
      const params=new URLSearchParams({category:state.category,scope:state.scope,period:state.period,sortBy:state.sortBy,limit:'80',...(manual?{refresh:'1'}:{})});
      await loader.load('/api/ranking/annual?'+params,payload=>{
        state.payload=payload;state.items=(payload.items||[]).map(normalize);cache.set(key,payload);if(cache.size>16)cache.delete(cache.keys().next().value);
        const options=payload.scopeOptions||[{value:'all',label:'全部用户'}];$('scope').replaceChildren(...options.map(item=>{const option=document.createElement('option');option.value=item.value;option.textContent=item.value==='all'?'全部用户':item.label;return option;}));state.scope=payload.scope||state.scope;$('scope').value=state.scope;
        if(manual){$('refresh').classList.add('is-done');setTimeout(()=>$('refresh').classList.remove('is-done'),1100);}
      },error=>{state.error=error.message;},()=>{state.loading=false;render();});
    }
    // Keep result order and data scope stable while a work is being explored.
    const dialog=document.createElement('dialog');dialog.id='cr-detail-dialog';dialog.className='cr-dialog';dialog.setAttribute('aria-labelledby','cr-detail-title');document.body.append(dialog);
    let opener=null,detailSession=null,scrollPositions=[],restoreFocus=true,detailController=null,detailGeneration=0,disposeArtwork=()=>{};
    const extrasCache=new Map(),accentCache=new Map();
    const extrasKey=item=>item.id+'|'+(appState.selectedUserId||appState.users?.[0]?.Id||'');
    const currentItem=()=>detailSession?.items[detailSession.index];
    function artUrl(value){try{const url=new URL(value,location.href);if(!value||!['http:','https:'].includes(url.protocol))return '';if(url.hostname==='image.tmdb.org'&&typeof moviePilotListPosterUrl==='function'){const poster=moviePilotListPosterUrl({posterUrl:url.href});return /\/w185\//.test(url.pathname)?poster.replace('size=w342','size=w185'):poster;}return url.href;}catch(_){return '';}}
    const countryName=value=>({China:'中国','United States of America':'美国',Japan:'日本','South Korea':'韩国','United Kingdom':'英国',France:'法国',Germany:'德国',India:'印度',Thailand:'泰国',Canada:'加拿大',Australia:'澳大利亚',Italy:'意大利',Spain:'西班牙',Taiwan:'中国台湾','Hong Kong':'中国香港'}[value]||value);

    function openDetail(item,button){
      if(dialog.open)return;
      opener=button;restoreFocus=true;detailSession={...detailSelection(state.items,state.sortBy,state.query,item.id),period:periodLabel(),periodKey:state.period,scope:$('scope').selectedOptions[0]?.textContent||'全部用户',tab:'details',expanded:false,requestedStart:state.payload?.coverage?.requestedStart||''};
      if(detailSession.index<0)return;
      scrollPositions=[...new Set([document.scrollingElement,document.querySelector('.main-content')].filter(Boolean))].map(node=>({node,top:node.scrollTop,left:node.scrollLeft}));
      document.documentElement.classList.add('cr-detail-open');renderDetail();dialog.showModal();dialog.querySelector('[data-close]').focus({preventScroll:true});
    }
    function analysisMarkup(item){
      const analysis=item.analysis;if(!analysis)return '<p class="cr-detail-empty">当前缓存尚未提供分析数据，请关闭详情后刷新榜单。</p>';
      const days=dailySeries(analysis.daily,detailSession.periodKey==='7d'?7:30,detailSession.requestedStart),max=Math.max(1,...days.map(d=>number(d.playCount))),viewers=analysis.viewers||[],maxUser=Math.max(1,...viewers.map(u=>number(u.playCount)));
      return `<div class="cr-analysis-intro"><strong>当前榜单范围 · ${esc(detailSession.period)} · ${esc(detailSession.scope)}</strong><span>沿用榜单播放事件及估算口径，非完整观影历史。</span></div>
        <section class="cr-analysis-chart"><header><h3>播放趋势</h3><span>${days.length?`截至 ${esc(days.at(-1).date)} 的 ${days.length} 天`:'暂无有效日期'}</span></header>${days.length?`<div class="cr-analysis-bars" role="group" aria-label="按天播放事件数量">${days.map(d=>`<button type="button" data-day="${d.date}" aria-label="${d.date}，${count(d.playCount)} 次，查看播放记录" title="${d.date} · ${count(d.playCount)} 次"><i style="--bar-height:${Math.max(2,number(d.playCount)/max*100)}%" class="${d.playCount?'':'is-zero'}"></i></button>`).join('')}</div><div class="cr-analysis-axis"><span>${esc(days[0].date)}</span><span>${esc(days.at(-1).date)}</span></div><p>无柱日期表示当前已采集记录中未出现播放。点击日期可筛选历史记录。</p>`:'<p class="cr-detail-empty">当前记录缺少有效时间，无法绘制趋势。</p>'}</section>
        <div class="cr-analysis-grid"><section><h3>活跃观看用户 <small>${count(analysis.viewerCount)} 位</small></h3>${viewers.length?`<div class="cr-viewer-list">${viewers.map((u,i)=>`<div><span class="cr-viewer-avatar">${esc(String(u.name||'?').slice(0,1))}</span><span class="cr-viewer-name"><b>${esc(u.name)}</b><i style="width:${number(u.playCount)/maxUser*100}%"></i></span><strong>${count(u.playCount)}<small> 次</small></strong></div>`).join('')}</div>${analysis.viewerCount>viewers.length?'<p class="cr-analysis-note">展示次数最多的 12 位用户。</p>':''}`:'<p class="cr-detail-empty">暂无用户资料。</p>'}</section>
        <section><h3>最近播放事件</h3><div class="cr-recent-events">${(analysis.recentEvents||[]).map(e=>`<div><span><b>${esc(e.userName)}</b><time>${date(e.time)}</time></span><span>${e.durationMinutes?duration(e.durationMinutes):'时长未记录'}${e.estimated?'<small>片长估算</small>':''}</span></div>`).join('')||'<p class="cr-detail-empty">暂无可展示事件。</p>'}</div></section></div>
        <aside class="cr-detail-method"><strong>统计边界</strong><p>${count(item.estimatedPlayCount)} 条使用媒体片长估算；${count(analysis.missingDurationCount)} 条缺少时长；${count(analysis.unknownTimeCount)} 条缺少有效日期。历史页面仅筛选已加载记录，可在该页面继续读取更多。</p></aside>`;
    }
    function miniTrend(item){const days=dailySeries(item.analysis?.daily,14,detailSession?.requestedStart);if(!days.length)return '';const max=Math.max(1,...days.map(d=>number(d.playCount)));return `<svg class="cr-mini-trend" viewBox="0 0 98 25" aria-hidden="true"><polyline points="${days.map((d,i)=>`${i*7},${23-number(d.playCount)/max*21}`).join(' ')}"/></svg>`;}
    function neighbor(item,step){return `<button type="button" data-step="${step}" aria-label="${step<0?'上一部':'下一部'}" ${item?'':'disabled'} title="${item?esc(item.name):step<0?'已是第一部':'已是最后一部'}">${item?image(item):'<span class="cr-neighbor-placeholder" aria-hidden="true">'+(step<0?'←':'→')+'</span>'}<span><small>${step<0?'← 上一部':'下一部 →'}</small><strong>${item?esc(item.name):step<0?'已是第一部':'已是最后一部'}</strong></span></button>`;}
    function renderDetail(focusAction=''){
      const previousScroll=dialog.querySelector('.cr-detail-scroll')?.scrollTop||0;disposeArtwork();detailController?.abort();detailController=new AbortController();const generation=++detailGeneration;dialog._extras=null;
      const {items,index,period,scope}=detailSession,item=items[index];state.dialogItem=item.id;
      const emby=embyDetailUrl(appState.config?.serverUrl||'',item),mp=appState.moviePilotConfig||{},resources=typeof openMoviePilotResources==='function'&&mp.enabled&&mp.baseUrl&&(mp.hasApiToken||mp.apiToken)&&['movie','series'].includes(item.type);
      dialog.innerHTML=`<header class="cr-detail-toolbar"><span>榜单作品详情 <b>第 ${count(item.rank)} 名</b></span><button type="button" data-close aria-label="关闭详情">×</button></header>
        <div class="cr-detail-scroll" tabindex="0" aria-label="作品介绍与排行数据"><section class="cr-detail-hero"><div class="cr-detail-backdrop" aria-hidden="true"></div><div class="cr-detail-identity">${image(item)}<div class="cr-detail-title-copy"><span class="cr-detail-tags"><span>${type(item)}</span>${item.year?`<span>${esc(item.year)}</span>`:''}<span>排行 ${count(item.rank)}</span></span><h2 id="cr-detail-title">${esc(item.name)}</h2><p>${esc(period)} · ${esc(scope)}</p><div id="cr-detail-facts" class="cr-detail-facts"></div><div class="cr-detail-actions">${emby?`<a class="cr-detail-primary" href="${esc(emby)}" target="_blank" rel="noopener noreferrer">打开 Emby ↗</a>`:''}<button type="button" data-history>查看播放记录</button>${resources?'<button type="button" data-resource>搜索资源</button>':''}</div></div></div></section>
        <div class="cr-detail-content"><section class="cr-detail-stats" aria-label="作品排行统计"><button type="button" data-history title="按片名查看已加载播放记录"><span>播放次数 ↗</span><strong>${count(item.playCount)}<small> 次</small></strong>${miniTrend(item)}</button><button type="button" data-analysis title="查看时长与估算说明"><span>累计时长${item.estimatedPlayCount?' · 含估算':''} ↗</span><strong>${duration(item.duration)}</strong></button><div><span>最近播放</span><strong class="cr-detail-last">${date(item.lastPlayed)}</strong></div></section>
        <div class="cr-detail-tabs" role="tablist" aria-label="作品详情内容"><button id="cr-tab-details" role="tab" type="button" data-tab="details" aria-controls="cr-pane-details">作品详情</button><button id="cr-tab-analysis" role="tab" type="button" data-tab="analysis" aria-controls="cr-pane-analysis">观看分析</button></div>
        <section id="cr-pane-details" role="tabpanel" aria-labelledby="cr-tab-details"><section class="cr-detail-synopsis"><h3><span aria-hidden="true"></span>剧情简介</h3><p id="cr-detail-overview" class="is-clamped">${esc(item.overview||'媒体服务器暂未提供这部作品的简介。')}</p><button type="button" data-overview aria-expanded="false" hidden>展开全文</button></section><div id="cr-detail-enrichment" aria-live="polite"><p class="cr-detail-loading">正在读取演员与相关作品…</p></div><aside class="cr-detail-method"><strong>统计说明</strong><p>根据已采集的播放事件汇总，不代表完整观看历史或实际观看净时长。${item.estimatedPlayCount?'其中 '+count(item.estimatedPlayCount)+' 条记录使用媒体片长估算时长。':''}</p></aside></section>
        <section id="cr-pane-analysis" role="tabpanel" aria-labelledby="cr-tab-analysis">${analysisMarkup(item)}</section></div></div>
        <footer class="cr-detail-footer"><div class="cr-detail-navigation" aria-label="切换榜单作品">${neighbor(items[index-1],-1)}<span aria-live="polite">${index+1} / ${items.length}</span>${neighbor(items[index+1],1)}</div><button type="button" data-close>返回榜单</button></footer>`;
      imageFallback(dialog);setTab(detailSession.tab);updateOverview(item.overview||'');if(focusAction&&detailSession.tab==='analysis')dialog.querySelector('.cr-detail-scroll').scrollTop=previousScroll;
      const saved=extrasCache.get(extrasKey(item));if(saved)paintExtras(saved);else loadExtras(item,generation,detailController.signal);
      applyAccent(item,generation,detailController.signal);
      if(focusAction){const preferred=dialog.querySelector(`[data-step="${focusAction}"]`);(preferred?.disabled?dialog.querySelector(`[data-step="${-Number(focusAction)}"]`):preferred)?.focus({preventScroll:true});}
    }
    function setTab(tab,focus=false){detailSession.tab=tab;for(const name of ['details','analysis']){const button=dialog.querySelector(`[data-tab="${name}"]`),selected=name===tab;button.setAttribute('aria-selected',String(selected));button.tabIndex=selected?0:-1;dialog.querySelector('#cr-pane-'+name).hidden=!selected;if(selected&&focus)button.focus({preventScroll:true});}if(tab==='details')requestAnimationFrame(measureOverview);}
    function measureOverview(){const node=dialog.querySelector('#cr-detail-overview'),button=dialog.querySelector('[data-overview]');if(!detailSession||!node||!button||dialog.querySelector('#cr-pane-details')?.hidden)return;button.hidden=!detailSession.expanded&&node.scrollHeight<=node.clientHeight+1;}
    function updateOverview(text){const node=dialog.querySelector('#cr-detail-overview'),button=dialog.querySelector('[data-overview]');node.textContent=text||'媒体服务器暂未提供这部作品的简介。';node.classList.toggle('is-clamped',!detailSession.expanded);button.setAttribute('aria-expanded',String(detailSession.expanded));button.textContent=detailSession.expanded?'收起简介':'展开全文';requestAnimationFrame(measureOverview);}
    if(typeof ResizeObserver!=='undefined')new ResizeObserver(measureOverview).observe(dialog);
    async function applyAccent(item,generation,signal){
      const key=(item.imageItemId||item.id)+'|'+(item.imageTag||''),apply=value=>{if(generation!==detailGeneration||!detailSession)return;dialog.style.setProperty('--cr-accent',value.rgb);dialog.style.setProperty('--cr-accent-ink',value.ink);const backdrop=dialog.querySelector('.cr-detail-backdrop');if(backdrop)backdrop.style.backgroundImage=value.backdrop?`url(${value.backdrop})`:'';};
      apply(accentCache.get(key)||posterAccent([]));if(accentCache.has(key))return;
      if(!item.imageItemId||typeof getHeaders!=='function')return;
      try{const response=await fetch('/api/emby/Items/'+encodeURIComponent(item.imageItemId)+'/Images/Primary?maxWidth=48&quality=60&tag='+encodeURIComponent(item.imageTag||''),{signal,headers:{...getHeaders(),'X-Emby-Base-Url':appState.config.serverUrl,'X-Emby-Api-Key':appState.config.apiKey}});if(!response.ok)return;
        const bitmap=await createImageBitmap(await response.blob()),canvas=document.createElement('canvas');canvas.width=24;canvas.height=24;const context=canvas.getContext('2d',{willReadFrequently:true});context.drawImage(bitmap,0,0,24,24);const accent=posterAccent(context.getImageData(0,0,24,24).data);const backdrop=document.createElement('canvas');backdrop.width=96;backdrop.height=64;const background=backdrop.getContext('2d');background.filter='blur(5px)';background.drawImage(bitmap,-12,-12,120,88);bitmap.close();accent.backdrop=backdrop.toDataURL('image/jpeg',.65);accentCache.set(key,accent);if(accentCache.size>64)accentCache.delete(accentCache.keys().next().value);apply(accent);
      }catch(_){/* A neutral theme remains when image bytes are unavailable. */}
    }
    async function loadLibrarySimilar(item,signal){
      // Emby 4.10 returns HTTP 500 here without a user context, even with an API key.
      let userId=appState.selectedUserId||appState.users?.[0]?.Id;
      if(!userId){const users=await embyFetch('/Users',{signal});userId=users?.[0]?.Id;}
      if(!userId)throw new Error('未找到可用的 Emby 用户');
      const params=new URLSearchParams({Limit:'12',UserId:String(userId),Fields:'ImageTags,Type,SeriesId,SeriesPrimaryImageTag,ParentId,ParentPrimaryImageTag,PrimaryImageItemId,ProductionYear'});
      const payload=await embyFetch('/Items/'+encodeURIComponent(item.itemId)+'/Similar?'+params,{signal});
      return (payload?.Items||[]).map(row=>({embyId:String(row.Id),title:row.Name,year:row.ProductionYear,posterUrl:typeof getQualityPosterPayload==='function'?getQualityPosterPayload(row,{maxWidth:220})?.url||'':''}));
    }
    async function loadTMDBDetails(tmdbId,mediaType,signal){
      for(let attempt=0;attempt<2;attempt++){
        try{
          const result=await inviteApiFetch('/api/discovery/detail',{method:'POST',signal,body:JSON.stringify({tmdbId,mediaType})});
          return result.detail||{};
        }catch(error){
          if(signal.aborted||attempt||![429,502,503,504].includes(error.status))throw error;
          await new Promise((resolve,reject)=>{
            const cancel=()=>{clearTimeout(timer);reject(new DOMException('请求已取消','AbortError'));};
            const timer=setTimeout(()=>{signal.removeEventListener('abort',cancel);resolve();},400);
            signal.addEventListener('abort',cancel,{once:true});
            if(signal.aborted)cancel();
          });
        }
      }
    }
    async function loadExtras(item,generation,signal){
      const cacheKey=extrasKey(item);
      const data={genres:[],countries:[],directors:[],castMembers:[],recommendations:[],similar:[],tmdbId:item.tmdbId||'',notes:[]};
      const timer=setTimeout(()=>detailController?.signal===signal&&detailController.abort(),15000);
      try{
        if(item.itemId&&typeof embyFetch==='function')try{const payload=await embyFetch('/Items?Ids='+encodeURIComponent(item.itemId)+'&Fields=Genres,ProductionLocations,People,ProviderIds,CommunityRating,Overview',{signal}),raw=(payload?.Items||[]).find(row=>String(row.Id)===String(item.itemId));if(raw){data.genres=raw.Genres||[];data.countries=raw.ProductionLocations||[];data.directors=(raw.People||[]).filter(p=>p.Type==='Director').map(p=>p.Name);data.castMembers=(raw.People||[]).filter(p=>p.Type==='Actor').slice(0,24).map(p=>({name:p.Name,character:p.Role||'',profileUrl:p.Id&&p.PrimaryImageTag&&typeof buildEmbyPrimaryPosterUrl==='function'?buildEmbyPrimaryPosterUrl(p.Id,{maxWidth:160,imageTag:p.PrimaryImageTag}):''}));data.rating=raw.CommunityRating;data.overview=raw.Overview;data.tmdbId=raw.ProviderIds?.Tmdb||data.tmdbId;}}catch(_){data.notes.push('媒体库补充资料暂不可用');}
        if(data.tmdbId&&['movie','series'].includes(item.type)&&!signal.aborted)try{const more=await loadTMDBDetails(data.tmdbId,item.type==='series'?'tv':'movie',signal);
          for(const key of ['genres','countries','castMembers','recommendations','similar'])if(more[key]?.length)data[key]=more[key];data.directors=more.credits?.directors?.length?more.credits.directors:more.credits?.creators?.length?more.credits.creators:data.directors;data.rating=data.rating||more.rating;data.overview=data.overview||more.overview;
        }catch(_){data.notes.push('TMDB 演员及推荐资料暂不可用');}
        if(!data.similar.length&&item.itemId&&typeof embyFetch==='function'&&!signal.aborted)try{data.similar=await loadLibrarySimilar(item,signal);}catch(_){data.notes.push('媒体库相似作品暂不可用');}
        if(!data.tmdbId)data.notes.push('当前作品未提供 TMDB 编号，未按片名猜测推荐资料');
      }finally{clearTimeout(timer);if(generation===detailGeneration&&detailSession){if(!data.notes.length){if(extrasCache.size>=32)extrasCache.delete(extrasCache.keys().next().value);extrasCache.set(cacheKey,data);}paintExtras(data);}}
    }
    function paintExtras(data){
      const item=currentItem();if(!item)return;
      dialog.querySelector('#cr-detail-facts').innerHTML=[data.rating?`<span>★ ${Number(data.rating).toFixed(1)}</span>`:'',...data.genres.slice(0,4).map(g=>`<span>${esc(g)}</span>`)].join('');
      if(data.overview)updateOverview(item.overview||data.overview);
      const related=(rows,label,group)=>`<section class="cr-extra-section"><header><h3>${label}</h3><small>${rows.length?rows.length+' 部':''}</small></header>${rows.length?`<div class="cr-related-row">${rows.map((row,i)=>{const href=row.embyId?embyDetailUrl(appState.config.serverUrl,{id:row.embyId}):'';return `${href?`<a href="${esc(href)}" target="_blank" rel="noopener noreferrer">`:`<button type="button" data-related="${group}:${i}">`}${image({name:row.title||'未命名作品',posterUrl:artUrl(row.posterUrl)},'',true)}<strong>${esc(row.title)}</strong><small>${esc(row.year||'年份未提供')}</small>${href?'</a>':'</button>'}`;}).join('')}</div>`:'<p class="cr-detail-empty">当前来源暂无可展示的'+label+'。</p>'}</section>`;
      dialog.querySelector('#cr-detail-enrichment').innerHTML=`<dl class="cr-work-facts"><div><dt>类型</dt><dd>${esc(data.genres.join(' / ')||'未提供')}</dd></div><div><dt>地区</dt><dd>${esc(data.countries.map(countryName).join(' / ')||'未提供')}</dd></div><div><dt>导演／主创</dt><dd>${esc(data.directors.join(' / ')||'未提供')}</dd></div></dl>${data.notes.length?`<p class="cr-extra-note">${esc(data.notes.join('；'))}。<button type="button" data-retry-extras>重试资料</button></p>`:''}<section class="cr-extra-section"><header><h3>演员阵容</h3><small>${data.castMembers.length?data.castMembers.length+' 位':''}</small></header>${data.castMembers.length?`<div class="cr-cast-row">${data.castMembers.map(person=>`<article><span class="cr-person-image"><i aria-hidden="true">${esc(String(person.name||'?').slice(0,1))}</i>${artUrl(person.profileUrl)?`<img data-artwork="${esc(artUrl(person.profileUrl))}" alt="${esc(person.name)}" loading="lazy" decoding="async">`:''}</span><strong>${esc(person.name)}</strong><small>${esc(person.character||'角色未提供')}</small></article>`).join('')}</div>`:'<p class="cr-detail-empty">当前来源暂未提供演员资料。</p>'}</section>${related(data.recommendations,'推荐内容','recommendations')}${related(data.similar,'相似影视','similar')}`;
      disposeArtwork();const artworkRoot=dialog.querySelector('.cr-detail-scroll');if(window.VMDiscovery?.loadArtwork)disposeArtwork=window.VMDiscovery.loadArtwork(artworkRoot);else artworkRoot.querySelectorAll('img[data-artwork]').forEach(img=>{img.src=img.dataset.artwork;img.addEventListener('error',()=>img.remove(),{once:true});});imageFallback(dialog.querySelector('#cr-detail-enrichment'));dialog._extras=data;
    }
    function moveDetail(step){const next=detailSession.index+step;if(next<0||next>=detailSession.items.length)return;detailSession.index=next;detailSession.expanded=false;renderDetail(String(step));}
    function openHistory(item,day=''){
      dialog.close();switchView('logs');document.getElementById('ph-reset')?.click();const search=document.getElementById('log-search');
      if(day){for(const [id,value] of [['ph-range','custom'],['ph-start',day],['ph-end',day]]){const node=document.getElementById(id);if(node){node.value=value;node.dispatchEvent(new Event('change',{bubbles:true}));}}}
      if(search){search.value=item.name;search.dispatchEvent(new Event('input',{bubbles:true}));search.focus({preventScroll:true});}
    }
    dialog.addEventListener('click',event=>{
      if(event.target.closest('[data-close]')){dialog.close();return;}
      const step=event.target.closest('[data-step]');if(step&&!step.disabled){moveDetail(Number(step.dataset.step));return;}
      const tab=event.target.closest('[data-tab]');if(tab){setTab(tab.dataset.tab);return;}
      const item=currentItem();if(!item)return;
      if(event.target.closest('[data-analysis]')){setTab('analysis',true);return;}
      if(event.target.closest('[data-overview]')){detailSession.expanded=!detailSession.expanded;updateOverview(dialog.querySelector('#cr-detail-overview').textContent);return;}
      if(event.target.closest('[data-retry-extras]')){extrasCache.delete(extrasKey(item));detailController?.abort();detailController=new AbortController();detailGeneration++;dialog.querySelector('#cr-detail-enrichment').innerHTML='<p class="cr-detail-loading">正在重试资料…</p>';loadExtras(item,detailGeneration,detailController.signal);return;}
      if(event.target.closest('[data-history]')){openHistory(item);return;}
      const day=event.target.closest('[data-day]');if(day){openHistory(item,day.dataset.day);return;}
      if(event.target.closest('[data-resource]')){restoreFocus=false;dialog.close();openMoviePilotResources({title:item.name,year:item.year,tmdbId:dialog._extras?.tmdbId||item.tmdbId||'',mediaType:item.type==='series'?'tv':'movie'},{});return;}
      const related=event.target.closest('[data-related]');if(related){const [group,index]=related.dataset.related.split(':'),row=dialog._extras?.[group]?.[Number(index)];if(row&&window.VMDiscovery?.openDetail){restoreFocus=false;dialog.close();window.VMDiscovery.openDetail(row);}return;}
      if(event.target===dialog){const r=dialog.getBoundingClientRect();if(event.clientX<r.left||event.clientX>r.right||event.clientY<r.top||event.clientY>r.bottom)dialog.close();}
    });
    dialog.addEventListener('keydown',event=>{if(event.altKey||event.ctrlKey||event.metaKey||!detailSession)return;if(event.target.closest('[role="tab"]')&&['ArrowLeft','ArrowRight','Home','End'].includes(event.key)){event.preventDefault();setTab(event.key==='Home'||event.key==='ArrowLeft'?'details':'analysis',true);return;}if(['ArrowLeft','ArrowRight'].includes(event.key)&&!event.target.closest('input,textarea,select')){event.preventDefault();moveDetail(event.key==='ArrowLeft'?-1:1);}});
    dialog.addEventListener('close',()=>{
      disposeArtwork();detailController?.abort();detailGeneration++;state.dialogItem=null;detailSession=null;dialog._extras=null;document.documentElement.classList.remove('cr-detail-open');
      if(state.active){scrollPositions.forEach(({node,top,left})=>{node.scrollTop=top;node.scrollLeft=left;});if(restoreFocus){const target=opener?.isConnected?opener:[...app.querySelectorAll('[data-item]')].find(b=>b.dataset.item===opener?.dataset.item);(target||$('search')).focus({preventScroll:true});}}scrollPositions=[];
    });
    app.addEventListener('click',event=>{
      const layout=event.target.closest('[data-cr-layout]');if(layout){state.layout=layout.dataset.crLayout;state.page=1;state.visibleLimit=36;renderList();return;}
      if(event.target.closest('[data-cr-more]')){state.visibleLimit+=36;renderList();return;}
      const category=event.target.closest('[data-category]');
      if(category){state.category=category.dataset.category;app.querySelectorAll('[data-category]').forEach(b=>b.setAttribute('aria-pressed',String(b===category)));app.querySelector('.cr-segment').style.setProperty('--cr-tab',[...category.parentElement.querySelectorAll('button')].indexOf(category));refresh();}
      const button=event.target.closest('[data-item]');if(button){const item=all().find(item=>item.id===button.dataset.item);if(item)openDetail(item,button);}
    });
    $('refresh').addEventListener('click',()=>refresh(true));
    $('reset').addEventListener('click',()=>{
      Object.assign(state,{category:'global',period:'all',scope:'all',sortBy:'playCount',query:'',page:1,visibleLimit:36});
      for(const [id,value] of [['period','all'],['scope','all'],['sort','playCount'],['search','']])$(id).value=value;
      app.querySelectorAll('[data-category]').forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.category==='global')));
      app.querySelector('.cr-segment').style.setProperty('--cr-tab',0);refresh();
    });
    for(const [id,key] of [['period','period'],['scope','scope'],['sort','sortBy']])$(id).addEventListener('change',()=>{
      state[key]=$(id).value;
      // Reorder visible rows immediately while fetching the exact new top-80 selection.
      if(key==='sortBy'){renderTop();renderList();cache.set(queryKey(),{...state.payload,items:state.items});}
      refresh();
    });
    $('search').addEventListener('input',()=>{state.query=$('search').value;state.page=1;state.visibleLimit=36;renderList();});
    $('prev').addEventListener('click',()=>{state.page--;renderList();$('search').focus({preventScroll:true});});
    $('next').addEventListener('click',()=>{state.page++;renderList();$('search').focus({preventScroll:true});});
    function activeChanged(){
      const active=host.classList.contains('active')&&typeof isAdminReady==='function'&&isAdminReady();
      if(active===state.active)return;state.active=active;clearInterval(state.timer);
      if(active){if(state.first){app.classList.add('cr-enter');state.first=false;}refresh();state.timer=setInterval(()=>{if(!document.hidden&&!state.loading&&!dialog.open)refresh();},60000);}
      else{loader.cancel();posterObserver?.disconnect();state.loading=false;if(dialog.open)dialog.close();}
    }
    document.addEventListener('adaptive:viewchange',activeChanged);window.addEventListener('vistamirror:auth-ready',activeChanged);
    window.addEventListener('vistamirror:auth-lock',()=>{loader.cancel();cache.clear();extrasCache.clear();accentCache.clear();state.items=[];state.payload=null;state.key='';state.active=false;clearInterval(state.timer);if(dialog.open)dialog.close();render();});
    new MutationObserver(activeChanged).observe(host,{attributes:true,attributeFilter:['class']});activeChanged();
  }
  return {normalize,ranked,detailSelection,embyDetailUrl,dailySeries,posterAccent,createLoader,mount};
});
