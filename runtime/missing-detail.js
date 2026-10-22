/* Details keep an immutable snapshot while the workspace refreshes in the background. */
function missingDetailLabels(row, kind, season = 'all') {
  const raw = kind === 'missing' ? (row.status === 'missing' ? row.missingLabels || [] : []) :
    kind === 'future' ? row.futureLabels || [] : kind === 'unknown' ? row.unknownLabels || [] : row.referenceMissingLabels || [];
  return raw.filter(label => season === 'all' || Number(/^S(\d+)E/i.exec(String(label))?.[1]) === Number(season));
}
function missingDetailEpisodes(row) {
  const seasons=new Map();
  for(const s of row.seasonRows || []) seasons.set(Number(s.seasonNo),{...s});
  for(const kind of ['missing','future','reference','unknown'])for(const label of missingDetailLabels(row,kind)) {
    const match=/^S(\d+)E(\d+)$/i.exec(String(label));if(!match)continue;
    const season=Number(match[1]),number=Number(match[2]);if(!seasons.has(season))seasons.set(season,{seasonNo:season});
    const s=seasons.get(season),key=kind+'Labels';s[key]=[...(s[key]||[]),number];
  }
  return [...seasons.values()].sort((a,b)=>Number(a.seasonNo)-Number(b.seasonNo));
}
function missingDetailContent(row, season = 'all') {
  const esc=escapeHtml, reliable=row.status==='missing'||row.status==='complete';
  const seasons=missingDetailEpisodes(row).filter(s=>season==='all'||Number(s.seasonNo)===Number(season));
  if(!seasons.length)return '<p class="md-empty">暂无可核对的季数据。请先在 Emby 确认作品身份，再重新核对。</p>';
  return seasons.map(s=>{
    const existing=new Set(s.existingEpisodes||[]),aired=new Set(s.airedEpisodes||[]),missing=new Set(reliable?s.missingLabels||s.missingEpisodes||[]:[]),reference=new Set(s.referenceLabels||s.referenceMissingEpisodes||[]),future=new Set(s.futureLabels||s.futureEpisodes||[]),unknown=new Set(s.unknownLabels||s.unknownEpisodes||[]);
    const numbers=[...new Set([...existing,...aired,...missing,...reference,...future,...unknown])].sort((a,b)=>a-b);
    const local=s.existingCount??existing.size,expected=s.airedCount??aired.size;
    return `<section class="md-season"><div class="md-season-head"><strong>第 ${Number(s.seasonNo)} 季</strong><span>本地 ${local} / 已播 ${expected} · ${reliable?`确认缺失 ${missing.size} 集`:'待核对'}</span></div>
      ${numbers.length?`<div class="md-episode-grid">${numbers.map(n=>{
        let kind='unknown',label='待核对';
        if(missing.has(n)){kind='missing';label='确认缺失';}
        else if(reference.has(n)){kind='reference';label='待复核';}
        else if(existing.has(n)){kind=reliable?'existing':'unknown';label=reliable?'已入库':'本地待核对';}
        else if(future.has(n)){kind='future';label='未来未播';}
        const code=`S${String(s.seasonNo).padStart(2,'0')}E${String(n).padStart(2,'0')}`;
        return `<span class="md-episode md-${kind}" title="${esc(code)} · ${label}"><span>${esc(code)}</span><small>${label}</small></span>`;
      }).join('')}</div>`:'<p class="md-empty">当前资料未提供可核对的集号。</p>'}
      ${!reliable&&reference.size?'<p class="md-reference-note">参考差集仅供人工核对，不计入确认缺失，也不会用于补集结论。</p>':''}</section>`;
  }).join('');
}
function openMissingDetail(row) {
  if(!row)return;
  let dialog=document.getElementById('missing-detail-dialog');if(dialog?.open)return;
  const opener=document.activeElement;
  if(!dialog){dialog=document.createElement('dialog');dialog.id='missing-detail-dialog';dialog.className='missing-detail-dialog';dialog.setAttribute('aria-labelledby','missing-detail-title');document.body.append(dialog);
    dialog.addEventListener('click',e=>{if(e.target===dialog){const r=dialog.getBoundingClientRect();if(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom)dialog.close();}});
    dialog.addEventListener('close',()=>{if(dialog._opener?.isConnected)dialog._opener.focus({preventScroll:true});});
  }
  dialog._opener=opener;
  const snapshot=JSON.parse(JSON.stringify(row)),esc=escapeHtml,status=({missing:'确认缺失',review:'需要复核',match_failed:'身份未确认'})[row.status]||'待核对';
  const id=String(row.posterItemId||row.embySeriesId||''),poster=id?buildEmbyPrimaryPosterUrl(id,{maxWidth:160,quality:88,imageTag:row.posterImageTag||''}):'';
  const seasons=missingDetailEpisodes(snapshot),totals=missingTotals(snapshot),tmdb=/^\d+$/.test(String(row.tmdbId||''))?String(row.tmdbId):'';
  const index=(appState.missingRows||[]).findIndex(r=>String(r.embySeriesId)===String(row.embySeriesId));
  dialog.innerHTML=`<header><div class="md-identity">${poster?`<img src="${esc(poster)}" alt="" onerror="this.hidden=true">`:''}<div><p>缺集详情 · ${status}</p><h2 id="missing-detail-title">${esc(row.seriesName||'未命名剧集')}</h2><small>${esc(String(row.year||''))} · 核对于 ${esc(row.scannedAt?formatDate(row.scannedAt):'时间未记录')}</small></div></div><button type="button" data-md-close aria-label="关闭缺集详情" autofocus>×</button></header>
    <div class="md-overview"><span>全剧本地 <b>${totals.existing??'—'}</b></span><span>已播 <b>${totals.aired??'—'}</b></span><span>确认缺失 <b>${row.status==='match_failed'?'—':missingDetailLabels(snapshot,'missing').length}</b></span></div>
    ${row.reason||row.mappingWarning?`<p class="md-warning">${esc(row.reason||row.mappingWarning)}${row.unmappedCount?` · ${Number(row.unmappedCount)} 个本地条目未确认映射`:''}</p>`:''}
    <div class="md-filter"><label for="missing-detail-season">按季查看</label><select id="missing-detail-season"><option value="all">全部季 · 默认展开</option>${seasons.map(s=>`<option value="${Number(s.seasonNo)}">第 ${Number(s.seasonNo)} 季</option>`).join('')}</select><button type="button" data-md-copy>复制缺失集号</button></div>
    <div class="md-legend" aria-label="集号状态图例"><span class="md-existing">已入库</span><span class="md-missing">确认缺失</span><span class="md-future">未来未播</span><span class="md-reference">待复核</span><span>待核对</span></div>
    <div class="md-body" tabindex="0" aria-label="各季与集号详情"></div>
    <footer><p data-md-feedback role="status">结果为核对快照；未来未播与参考差集不计入确认缺失。</p>${missingActionMarkup(snapshot,index,true)}<div style="margin-top:10px">${tmdb?`<a href="https://www.themoviedb.org/tv/${tmdb}" target="_blank" rel="noopener noreferrer">打开 TMDB ↗</a>`:''}<button type="button" data-md-close>关闭</button></div></footer>`;
  const select=dialog.querySelector('select'),body=dialog.querySelector('.md-body'),copy=dialog.querySelector('[data-md-copy]'),feedback=dialog.querySelector('[data-md-feedback]');
  function update(){body.innerHTML=missingDetailContent(snapshot,select.value);body.scrollTop=0;copy.disabled=!missingDetailLabels(snapshot,'missing',select.value).length;feedback.textContent='未来未播与参考差集不会计入确认缺失。';}
  select.onchange=update;dialog.querySelectorAll('[data-md-close]').forEach(b=>b.onclick=()=>dialog.close());
  dialog.querySelectorAll('[data-missing-action]').forEach(b=>b.onclick=()=>handleMissingAction(b.dataset.missingAction,snapshot));
  copy.onclick=async()=>{const text=missingDetailLabels(snapshot,'missing',select.value).join(', ');try{if(navigator.clipboard?.writeText)await navigator.clipboard.writeText(text);else{const input=document.createElement('textarea');input.value=text;input.style.cssText='position:fixed;opacity:0';dialog.append(input);input.select();const ok=document.execCommand('copy');input.remove();copy.focus();if(!ok)throw Error();}feedback.textContent='已复制当前所选季的确认缺失集号。';}catch(_){feedback.textContent='复制失败，请选中集号手动复制。';}};
  update();dialog.showModal();
}
