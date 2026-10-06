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
      <header class="cr-header"><div><p class="cr-eyebrow">CINEMA / PLAYBACK CHARTS</p><h1>内容排行<span>每一次播放，都有回响。</span></h1></div><div class="cr-refresh-area"><span id="cr-updated">等待同步</span><button id="cr-refresh" type="button"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M20 8a8 8 0 0 0-14-3L3 8m0-5v5h5M4 16a8 8 0 0 0 14 3l3-3m0 5v-5h-5"/></svg><span>刷新榜单</span></button></div></header>
      <section class="cr-controls" aria-label="排行榜筛选"><div class="cr-segment" role="group" aria-label="媒体类型"><i aria-hidden="true"></i><button data-category="global" aria-pressed="true" type="button">全部</button><button data-category="movie" aria-pressed="false" type="button">电影</button><button data-category="series" aria-pressed="false" type="button">剧集</button></div><div class="cr-selectors"><label><span>统计范围</span><select id="cr-period"><option value="all">已采集记录</option><option value="7d">近 7 天</option><option value="30d">近 30 天</option><option value="year">本年</option></select></label><label><span>观看用户</span><select id="cr-scope"><option value="all">全部用户</option></select></label><label><span>排序依据</span><select id="cr-sort"><option value="playCount">播放次数</option><option value="duration">累计时长</option></select></label></div></section>
      <p id="cr-status" class="cr-status" role="status" aria-live="polite"></p>
      <section id="cr-spotlight" class="cr-spotlight" aria-label="榜单前三名"></section>
      <section class="cr-catalog"><header class="cr-catalog-head"><div><span class="cr-eyebrow">THE FULL CHART</span><h2>完整榜单 <small id="cr-count"></small></h2></div><label class="cr-search"><svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="10" cy="10" r="6"/><path d="m15 15 5 5"/></svg><input id="cr-search" type="search" placeholder="搜索当前榜单作品…" aria-label="搜索当前榜单作品"></label></header><div class="cr-columns" aria-hidden="true"><span>排名 / 作品</span><span>播放次数</span><span>累计时长</span><span>最近播放</span><span></span></div><div id="cr-list"></div><footer class="cr-pagination"><span id="cr-page-label"></span><div><button id="cr-prev" type="button" aria-label="上一页">←</button><button id="cr-next" type="button" aria-label="下一页">→</button></div></footer></section>
      <details class="cr-method"><summary>统计范围与数据说明 <span id="cr-coverage-short"></span></summary><div id="cr-coverage"></div></details>`;
    const $ = id => app.querySelector('#cr-'+id);
    const state = {category:'global',period:'all',scope:'all',sortBy:'playCount',query:'',page:1,items:[],payload:null,loading:false,error:'',key:'',server:'',active:false,first:true,timer:0,dialogItem:null};
    const cache=new Map(), loader=createLoader(window.fetch.bind(window));
    const reduced=()=>window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const count=value=>number(value).toLocaleString('zh-CN');
    const duration=value=>value>=60?`${(value/60).toFixed(1)} 小时`:`${Math.round(value)} 分钟`;
    const date=value=>value&&Number.isFinite(Date.parse(value))?new Date(value).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'}):'暂无记录';
    const type=item=>item.type==='movie'?'电影':item.type==='series'?'剧集':'其他';
    const periodLabel=()=>({'all':'已采集记录','7d':'近 7 天','30d':'近 30 天','year':'本年'})[state.period];
    function image(item, extra='') {
      const url=String(item.imageUrl || item.posterUrl || '');
      let safe='';try {const u=new URL(url,location.href);if(url&&['http:','https:'].includes(u.protocol))safe=u.href;}catch(_){}
      return `<span class="cr-poster ${extra}"><span class="cr-poster-fallback" aria-hidden="true">${esc(item.name.slice(0,1))}</span>${safe?`<img src="${esc(safe)}" alt="${esc(item.name)} 海报" loading="lazy" decoding="async" referrerpolicy="no-referrer">`:''}</span>`;
    }
    function imageFallback(container) {container.querySelectorAll('img').forEach(img=>img.addEventListener('error',()=>img.remove(),{once:true}));}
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
    function renderList() {
      const matching=ranked(state.items,state.sortBy,state.query),pageSize=20,pages=Math.max(1,Math.ceil(matching.length/pageSize));state.page=Math.min(state.page,pages);
      const items=matching.slice((state.page-1)*pageSize,state.page*pageSize);
      $('count').textContent=`${matching.length} 部${number(state.payload?.summary?.itemCount)>state.items.length?' · 展示前 '+state.items.length+' 名':''}`;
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
      renderTop();renderList();renderCoverage();
    }
    function connected(){return typeof isAdminReady==='function'&&isAdminReady()&&!!appState.config?.serverUrl&&!!appState.config?.apiKey;}
    function queryKey(){return JSON.stringify([appState.config.serverUrl,state.period,state.scope,state.category,state.sortBy]);}
    async function refresh(manual=false) {
      if(!connected()){loader.cancel();state.loading=false;state.items=[];state.payload=null;state.error='请先在媒体库配置中连接服务器。';render();return;}
      const server=appState.config.serverUrl+'\n'+appState.config.apiKey;
      if(state.server!==server){cache.clear();state.items=[];state.payload=null;state.server=server;}
      const key=queryKey();
      if(state.key!==key){const cached=cache.get(key);state.payload=cached||null;state.items=(cached?.items||[]).map(normalize);state.page=1;state.key=key;}
      state.loading=true;state.error='';render();
      const params=new URLSearchParams({category:state.category,scope:state.scope,period:state.period,sortBy:state.sortBy,limit:'80',...(manual?{refresh:'1'}:{})});
      await loader.load('/api/ranking/annual?'+params,payload=>{
        state.payload=payload;state.items=(payload.items||[]).map(normalize);cache.set(key,payload);if(cache.size>16)cache.delete(cache.keys().next().value);
        const options=payload.scopeOptions||[{value:'all',label:'全部用户'}];$('scope').replaceChildren(...options.map(item=>{const option=document.createElement('option');option.value=item.value;option.textContent=item.value==='all'?'全部用户':item.label;return option;}));state.scope=payload.scope||state.scope;$('scope').value=state.scope;
        if(manual){$('refresh').classList.add('is-done');setTimeout(()=>$('refresh').classList.remove('is-done'),1100);}
      },error=>{state.error=error.message;},()=>{state.loading=false;render();});
    }
    // Native dialog provides one scrim, a focus trap and Escape handling.
    const dialog=document.createElement('dialog');dialog.className='cr-dialog';dialog.setAttribute('aria-labelledby','cr-detail-title');document.body.append(dialog);
    let opener=null;
    function openDetail(item,button){
      opener=button;state.dialogItem=item.id;
      dialog.innerHTML=`<header><span>作品详情 / NO.${String(item.rank).padStart(2,'0')}</span><button type="button" data-close aria-label="关闭详情">×</button></header><div class="cr-detail-content"><div class="cr-detail-identity">${image(item)}<div><span class="cr-eyebrow">${type(item)} ${esc(item.year||'')}</span><h2 id="cr-detail-title">${esc(item.name)}</h2><p>${periodLabel()} · ${esc($('scope').selectedOptions[0]?.textContent||'全部用户')}</p></div></div><div class="cr-detail-stats"><div><span>播放次数</span><strong>${count(item.playCount)}<small> 次</small></strong></div><div><span>累计时长${item.estimatedPlayCount?' · 含估算':''}</span><strong>${duration(item.duration)}</strong></div></div><h3>作品简介</h3><p>${esc(item.overview||'媒体服务器未提供这部作品的简介。')}</p><dl><dt>最近播放</dt><dd>${date(item.lastPlayed)}</dd><dt>统计口径</dt><dd>根据已采集的播放事件汇总，不代表完整观看历史。${item.estimatedPlayCount?'其中 '+count(item.estimatedPlayCount)+' 条记录使用媒体片长估算时长。':''}</dd></dl></div><footer><button type="button" data-close>返回榜单</button></footer>`;
      imageFallback(dialog);dialog.showModal();dialog.querySelector('[data-close]').focus();
    }
    dialog.addEventListener('click',event=>{if(event.target.closest('[data-close]'))dialog.close();else if(event.target===dialog){const r=dialog.getBoundingClientRect();if(event.clientX<r.left||event.clientX>r.right||event.clientY<r.top||event.clientY>r.bottom)dialog.close();}});
    dialog.addEventListener('close',()=>{state.dialogItem=null;if(state.active){const target=opener?.isConnected?opener:[...app.querySelectorAll('[data-item]')].find(b=>b.dataset.item===opener?.dataset.item);(target||$('search')).focus({preventScroll:true});}});
    app.addEventListener('click',event=>{
      const category=event.target.closest('[data-category]');
      if(category){state.category=category.dataset.category;app.querySelectorAll('[data-category]').forEach(b=>b.setAttribute('aria-pressed',String(b===category)));app.querySelector('.cr-segment').style.setProperty('--cr-tab',[...category.parentElement.querySelectorAll('button')].indexOf(category));refresh();}
      const button=event.target.closest('[data-item]');if(button){const item=all().find(item=>item.id===button.dataset.item);if(item)openDetail(item,button);}
    });
    $('refresh').addEventListener('click',()=>refresh(true));
    for(const [id,key] of [['period','period'],['scope','scope'],['sort','sortBy']])$(id).addEventListener('change',()=>{
      state[key]=$(id).value;
      // Reorder visible rows immediately while fetching the exact new top-80 selection.
      if(key==='sortBy'){renderTop();renderList();cache.set(queryKey(),{...state.payload,items:state.items});}
      refresh();
    });
    $('search').addEventListener('input',()=>{state.query=$('search').value;state.page=1;renderList();});
    $('prev').addEventListener('click',()=>{state.page--;renderList();$('search').focus({preventScroll:true});});
    $('next').addEventListener('click',()=>{state.page++;renderList();$('search').focus({preventScroll:true});});
    function activeChanged(){
      const active=host.classList.contains('active')&&typeof isAdminReady==='function'&&isAdminReady();
      if(active===state.active)return;state.active=active;clearInterval(state.timer);
      if(active){if(state.first){app.classList.add('cr-enter');state.first=false;}refresh();state.timer=setInterval(()=>{if(!document.hidden&&!state.loading)refresh();},60000);}
      else{loader.cancel();state.loading=false;if(dialog.open)dialog.close();}
    }
    document.addEventListener('adaptive:viewchange',activeChanged);window.addEventListener('vistamirror:auth-ready',activeChanged);
    window.addEventListener('vistamirror:auth-lock',()=>{loader.cancel();cache.clear();state.items=[];state.payload=null;state.key='';state.active=false;clearInterval(state.timer);if(dialog.open)dialog.close();render();});
    new MutationObserver(activeChanged).observe(host,{attributes:true,attributeFilter:['class']});activeChanged();
  }
  return {normalize,ranked,createLoader,mount};
});
