const {test}=require('node:test');const assert=require('node:assert/strict');const vm=require('node:vm');const fs=require('node:fs');const path=require('node:path');
const source=fs.readFileSync(path.join(__dirname,'../runtime/dashboard.js'),'utf8');
function extract(start,end){return source.slice(source.indexOf(start),source.indexOf(end));}
test('recent works aggregate by series metadata and keep suspicious movies separate without rewriting types',()=>{
 const fn=vm.runInNewContext(extract('  function recentGroups(', '  function libraries(')+';recentGroups');
 const input=[{Id:'e1',Type:'Episode',SeriesId:'s',Name:'one'},{Id:'e2',Type:'Episode',SeriesId:'s',Name:'two'},{Id:'m1',Type:'Movie',Name:'Title - S01E01'},{Id:'m2',Type:'Movie',Name:'Same name'},{Id:'m3',Type:'Movie',Name:'Same name'}];
 const result=fn(input);assert.equal(result.works.length,3);assert.equal(result.works[0].addedEpisodes,2);assert.equal(result.review.length,1);assert.equal(result.review[0].Type,'Movie');assert.equal(input[2].needsReview,undefined);
});
test('poster walls keep series and episode detail targets, readable focus copy and safe metadata',()=>{
 const escape=vm.runInNewContext(extract('  const esc =','  const icons =')+';esc');
 const render=vm.runInNewContext(extract('  const itemTitle =','  function recent(')+';mediaCard',{
  esc:escape,cover:()=>'<div class="db-cover"></div>',watchProgress:()=>42,watchStatus:()=> '剩余 12 分钟',watchDate:()=> '10/14 09:00'
 });
 const item={Type:'Episode',Id:'episode',SeriesId:'series',SeriesName:'名称 <img onerror="bad">',ParentIndexNumber:2,IndexNumber:7,addedEpisodes:3};
 const recent=render(item,'poster'),resume=render(item,'history');
 assert(recent.includes('data-item="series"'));assert(resume.includes('data-item="episode"'));
 assert(recent.includes('db-poster-only'));assert(resume.includes('db-poster-only'));
 assert(recent.includes('db-poster-info'));assert(resume.includes('S02E07 · 剩余 12 分钟'));
 assert(resume.includes('已观看 42%'));assert(resume.includes('width:42%'));
 assert(!recent.includes('db-progress'));assert(!recent.includes('db-media-copy'));assert(!resume.includes('db-media-copy'));
 assert(recent.includes('&lt;img onerror=&quot;bad&quot;&gt;'));assert(!recent.includes('<img onerror='));
 const warning=render({Type:'Movie',Id:'review',Name:'待核对',needsReview:true},'poster');
 assert(warning.includes('分类待核对'));assert(warning.includes('Emby 原始分类：电影'));
 const library=render({Id:'library',Name:'媒体库',ChildCount:24},'library');
 assert(library.includes('db-media-copy'));assert(!library.includes('db-poster-only'));
});
test('resource warning thresholds have normal, warning and critical states',()=>{
 const fn=vm.runInNewContext(extract('  const metricTone =','  function metricAlert(')+';metricTone',{metricNumber:v=>typeof v==='number'&&Number.isFinite(v)});
 assert.notEqual(fn(60),fn(80));assert.notEqual(fn(80),fn(95));assert.equal(fn(null),fn(NaN));
});
test('trend separates movies and episodes, discloses partial counts and offers keyboard-accessible dates',()=>{
 const nodes=new Map(),node=id=>{if(!nodes.has(id))nodes.set(id,{querySelector:()=>null});return nodes.get(id)};
 const now=new Date(),date=`${now.getFullYear()}-${String(now.getMonth()+1).padStart(2,'0')}-${String(now.getDate()).padStart(2,'0')}`;
 const ctx={state:{days:7,chartMode:'bar',trendData:{partial:true,days:[{date,movies:3,episodes:5}]}},preview:false,root:{querySelectorAll:()=>[]},$:node,text:(id,s)=>node(id).text=s,html:(id,s)=>node(id).html=s,esc:String};
 vm.createContext(ctx);vm.runInContext(extract('  function trend()', '  const fields=')+';trend()',ctx);
 assert.equal(node('db-trend-0').text,8);assert.equal(node('db-trend-1').text,3);assert.equal(node('db-trend-2').text,5);
 assert.equal(node('db-trend-warning').hidden,false);assert(node('db-chart').html.includes('tabindex="0"'));assert(node('db-chart').html.includes('数量'));
 assert(node('db-trend-detail').text.includes('电影 3 部'));assert(node('db-trend-detail').text.includes('剧集 5 集'));
});
test('connection failures remove the connected indicator and partial task failures retain the successful cached side',async()=>{
 const nodes=new Map(),node=id=>{if(!nodes.has(id))nodes.set(id,{classList:{remove(c){this.removed=c}},hidden:false});return nodes.get(id)};
 const config={serverUrl:'emby',apiKey:'test'},appState={config,selectedUserId:'u'};
 const old={fileCount:18};const panels=Object.fromEntries(['db-movies','db-user','db-connection','db-recent','db-chart','db-libraries','db-tasks'].map(id=>[id,{at:0}]));
 const ctx={state:{panels,connectionKey:JSON.stringify(['emby','test','u']),taskData:{strm:old,operations:[]}},app:()=>appState,active:()=>true,isAdminReady:()=>true,preview:false,calendar(){},$:node,text:(id,v)=>node(id).text=v,animateMetric:(id,v)=>node(id).text=v,refreshFeedback(busy){node('db-refresh').disabled=busy;},panelStatus:(id,v)=>node(id).note=v,html(){},empty:String,readEmby:async p=>{if(p==='/System/Info')throw Error('offline');return p==='/Users'?[]:{}},users(){},rows:d=>d,loadWatching:async()=>{},recent(){},trend(){},libraries(){},fields:'',refreshResources:async()=>true,api:async p=>{if(p.includes('/strm/'))throw Error('offline');return {operations:[{status:'running'}],trend:{days:[]}}},tasks:(a,b)=>{ctx.taskResult={a,b}}};
 vm.createContext(ctx);vm.runInContext(extract('  async function refresh(', '  async function loadPreview(')+';this.run=refresh',ctx);await ctx.run();
 assert.equal(node('db-online-dot').classList.removed,'ok');assert.equal(node('db-connection').text,'状态已过期');assert.equal(ctx.taskResult.a,old);assert.equal(ctx.taskResult.b.length,1);assert(node('db-tasks').note.includes('保留'));
 assert.equal(ctx.state.taskData.media.status,'failed');assert.equal(ctx.state.taskData.strmUnavailable,true);assert.equal(ctx.state.taskData.operationsUnavailable,false);assert.equal(node('db-refresh').disabled,false);
});
