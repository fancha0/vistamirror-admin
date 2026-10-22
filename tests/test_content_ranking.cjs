const {test}=require('node:test');const assert=require('node:assert/strict');
const {ranked,normalize,detailSelection,embyDetailUrl,dailySeries,posterAccent,createLoader}=require('../runtime/content-ranking.js');
test('trend fills observed calendar gaps and ends on the last real event date',()=>{
 const days=dailySeries([{date:'2026-10-13',playCount:2},{date:'2026-10-16',playCount:3},{date:'broken',playCount:100}],7);
 assert.equal(days.length,7);assert.equal(days.at(-1).date,'2026-10-16');
 assert.equal(days.at(-2).playCount,0);assert.equal(days.reduce((n,d)=>n+d.playCount,0),5);
 assert.deepEqual(dailySeries([]),[]);
 assert.equal(dailySeries([{date:'2026-10-16',playCount:3}],7,'2026-10-14T00:00:00+08:00').length,3);
});
test('ranking artwork uses the existing image proxy path and thumbnail-size contract',()=>{
 const fs=require('node:fs'),vm=require('node:vm'),main=fs.readFileSync('runtime/script.js','utf8'),ranking=fs.readFileSync('runtime/content-ranking.js','utf8');
 const common=main.slice(main.indexOf('function moviePilotListPosterUrl(item)'),main.indexOf('\nfunction openMoviePilotSubscribeConfirm'));
 const artwork=ranking.slice(ranking.indexOf('    function artUrl(value)'),ranking.indexOf('    const countryName'));
 const context={URL,URLSearchParams,location:{href:'http://localhost/'}};vm.createContext(context);vm.runInContext(common+'\n'+artwork,context);
 const poster=new URL(context.artUrl('https://image.tmdb.org/t/p/original/abcdefghijk.jpg'),'http://localhost');
 assert.equal(poster.pathname,'/api/moviepilot/image');assert.equal(poster.searchParams.get('path'),'abcdefghijk.jpg');assert.equal(poster.searchParams.get('size'),'w342');assert.equal(poster.searchParams.has('url'),false);
 const portrait=new URL(context.artUrl('https://image.tmdb.org/t/p/w185/abcdefghijk.jpg'),'http://localhost');assert.equal(portrait.searchParams.get('size'),'w185');
 assert.equal(context.artUrl('javascript:alert(1)'),'');
});
test('poster accent ignores transparent and neutral pixels and falls back safely',()=>{
 const bytes=new Uint8ClampedArray([255,255,255,255,0,0,0,255,20,200,50,0,60,140,200,255,60,140,200,255]);
 assert.equal(posterAccent(bytes).rgb,'60 140 200');assert.equal(posterAccent(bytes).ink,'33 77 110');
 assert.equal(posterAccent([]).rgb,'76 127 222');
});
test('detail atmosphere is rasterized once per poster and stale works cannot repaint it',async()=>{
 const fs=require('node:fs'),vm=require('node:vm'),source=fs.readFileSync('runtime/content-ranking.js','utf8');
 let requests=0,draws=0,closed=0;const properties=new Map(),backdrop={style:{}};
 const context={posterAccent,detailGeneration:1,detailSession:{},accentCache:new Map(),getHeaders:()=>({}),appState:{config:{serverUrl:'http://emby',apiKey:'test'}},
  dialog:{style:{setProperty:(key,value)=>properties.set(key,value)},querySelector:()=>backdrop},
  fetch:async url=>{requests++;assert.match(url,/maxWidth=48/);return {ok:true,blob:async()=>({})};},
  createImageBitmap:async()=>({close:()=>closed++}),document:{createElement:()=>({getContext:()=>({drawImage:()=>draws++,getImageData:()=>({data:new Uint8ClampedArray([60,140,200,255])})}),toDataURL:()=> 'data:image/jpeg;base64,test'})}};
 vm.createContext(context);vm.runInContext(source.slice(source.indexOf('    async function applyAccent('),source.indexOf('    async function loadExtras(')),context);
 const item={id:'series',imageItemId:'primary',imageTag:'v1'};
 await context.applyAccent(item,1,{});await context.applyAccent(item,1,{});
 assert.equal(requests,1);assert.equal(draws,2);assert.equal(closed,1);
 assert.equal(backdrop.style.backgroundImage,'url(data:image/jpeg;base64,test)');
 properties.clear();context.detailGeneration=2;await context.applyAccent(item,1,{});assert.equal(properties.size,0);
});
test('library similarity always supplies the current user, resolving one before the request if needed',async()=>{
 const fs=require('node:fs'),vm=require('node:vm'),source=fs.readFileSync('runtime/content-ranking.js','utf8'),calls=[];
 const context={URLSearchParams,appState:{selectedUserId:'selected-user',users:[{Id:'other-user'}]},getQualityPosterPayload:()=>({url:'/series-primary.jpg'}),
  embyFetch:async(path,options)=>{calls.push({path,options});return path==='/Users'?[{Id:'resolved-user'}]:{Items:[{Id:2,Name:'相似作品',ProductionYear:2026}]};}};
 vm.createContext(context);vm.runInContext(source.slice(source.indexOf('    async function loadLibrarySimilar('),source.indexOf('    async function loadExtras(')),context);
 const signal={};let rows=await context.loadLibrarySimilar({itemId:'123'},signal);
 assert.equal(new URL(calls[0].path,'http://localhost').searchParams.get('UserId'),'selected-user');
 assert.equal(calls[0].options.signal,signal);assert.equal(rows[0].posterUrl,'/series-primary.jpg');
 context.appState={users:[]};calls.length=0;await context.loadLibrarySimilar({itemId:'123'},signal);
 assert.equal(calls[0].path,'/Users');assert.equal(new URL(calls[1].path,'http://localhost').searchParams.get('UserId'),'resolved-user');
 context.embyFetch=async()=>[];await assert.rejects(context.loadLibrarySimilar({itemId:'123'},signal),/Emby 用户/);
});
test('TMDB details retry one transient gateway failure, but never retry cancellation or permanent errors',async()=>{
 const fs=require('node:fs'),vm=require('node:vm'),source=fs.readFileSync('runtime/content-ranking.js','utf8');let calls=0;
 const gateway=Object.assign(new Error('gateway'),{status:502});
 const context={DOMException,setTimeout:callback=>setTimeout(callback,0),clearTimeout,
  inviteApiFetch:async(path,options)=>{calls++;assert.equal(JSON.parse(options.body).mediaType,'tv');if(calls===1)throw gateway;return {detail:{castMembers:[{name:'演员'}]}};}};
 vm.createContext(context);vm.runInContext(source.slice(source.indexOf('    async function loadTMDBDetails('),source.indexOf('    async function loadExtras(')),context);
 let result=await context.loadTMDBDetails('292575','tv',new AbortController().signal);assert.equal(calls,2);assert.equal(result.castMembers[0].name,'演员');
 calls=0;context.inviteApiFetch=async()=>{calls++;throw gateway;};await assert.rejects(context.loadTMDBDetails('292575','tv',new AbortController().signal),/gateway/);assert.equal(calls,2);
 calls=0;context.inviteApiFetch=async()=>{calls++;throw Object.assign(new Error('not found'),{status:404});};await assert.rejects(context.loadTMDBDetails('292575','tv',new AbortController().signal),/not found/);assert.equal(calls,1);
 calls=0;const controller=new AbortController();context.inviteApiFetch=async()=>{calls++;controller.abort();throw gateway;};await assert.rejects(context.loadTMDBDetails('292575','tv',controller.signal),/gateway/);assert.equal(calls,1);
});
test('detail navigation follows filtered ranking across catalog pages without renumbering',()=>{
 const rows=Array.from({length:30},(_,i)=>({id:String(i),name:i%2?'剧集 '+i:'电影 '+i,playCount:30-i,duration:i}));
 const selection=detailSelection(rows,'playCount','剧集','21');
 assert.equal(selection.index,10);assert.equal(selection.items[10].rank,22);
 assert.equal(selection.items[11].id,'23');assert.equal(selection.items[9].id,'19');
 rows[21].playCount=100;rows[21].name='已更新';
 assert.equal(selection.items[10].playCount,9);assert.equal(selection.items[10].name,'剧集 21');
});
test('podium details remain accessible when a search only matches other works',()=>{
 const rows=[{id:'a',name:'甲',playCount:2},{id:'b',name:'乙',playCount:1}];
 assert.deepEqual(detailSelection(rows,'playCount','乙','a').items.map(x=>x.id),['a','b']);
 assert.equal(detailSelection(rows,'playCount','','missing').index,-1);
});
test('Emby detail links accept only HTTP servers and discard query credentials',()=>{
 assert.equal(embyDetailUrl('http://nas:8096/emby/?api_key=private',{id:'12'}),'http://nas:8096/web/index.html#!/item?id=12');
 assert.equal(embyDetailUrl('https://nas/emby',{id:'a&b'}),'https://nas/web/index.html#!/item?id=a%26b');
 assert.equal(embyDetailUrl('javascript:alert(1)',{id:'12'}),'');
 assert.equal(embyDetailUrl('http://nas',{id:'title:series:missing'}),'');
});
test('complete chart includes the podium and search retains actual ranking positions',()=>{
 const rows=Array.from({length:30},(_,i)=>({id:String(i),name:'片名 '+i,playCount:30-i,duration:i}));
 assert.deepEqual(ranked(rows,'playCount').slice(0,5).map(x=>x.rank),[1,2,3,4,5]);
 assert.equal(ranked(rows,'playCount','片名 20')[0].rank,21);
 assert.equal(ranked(rows,'duration')[0].id,'29');
});
test('numeric fields are normalized and equal scores use deterministic ordering',()=>{
 assert.equal(normalize({playCount:-4,duration:'12'}).playCount,0);
 const rows=[{id:'b',playCount:4},{id:'a',playCount:4}];assert.deepEqual(ranked(rows,'playCount').map(x=>x.id),['a','b']);
});
test('late replies cannot replace the latest filter, even if transport ignores abort',async()=>{
 const pending=[];const loader=createLoader(()=>new Promise(resolve=>pending.push(resolve)));const output=[];const done=[];
 const first=loader.load('old',p=>output.push(p.name),()=>{},()=>done.push('old'));
 const second=loader.load('new',p=>output.push(p.name),()=>{},()=>done.push('new'));
 pending[1]({ok:true,json:async()=>({ok:true,name:'new'})});await second;
 pending[0]({ok:true,json:async()=>({ok:true,name:'old'})});await first;
 assert.deepEqual(output,['new']);assert.deepEqual(done,['new']);
});
test('failed refresh reports the error without accepting empty data',async()=>{
 const loader=createLoader(async()=>({ok:false,json:async()=>({ok:false,error:'服务器超时'})}));let accepted=false,message,finished=false;
 await loader.load('x',()=>accepted=true,e=>message=e.message,()=>finished=true);
 assert.equal(accepted,false);assert.equal(message,'服务器超时');assert.equal(finished,true);
});
test('leaving a view cancels delivery and suppresses stale errors',async()=>{
 let resolve;const loader=createLoader(()=>new Promise(r=>resolve=r));let calls=0;
 const work=loader.load('x',()=>calls++,()=>calls++,()=>calls++);loader.cancel();resolve({ok:true,json:async()=>({ok:true})});await work;assert.equal(calls,0);
});

test('poster catalog batches matching works without changing their real ranks',()=>{
 const fs=require('node:fs'),vm=require('node:vm'),source=fs.readFileSync('runtime/content-ranking.js','utf8');
 const nodes=new Map();const node=id=>{if(!nodes.has(id))nodes.set(id,{innerHTML:'',textContent:'',querySelector:()=>null,querySelectorAll:()=>[]});return nodes.get(id)};
 const state={layout:'cards',items:Array.from({length:80},(_,i)=>({id:String(i),name:'作品'+i,playCount:80-i})),sortBy:'playCount',query:'',page:1,visibleLimit:36,payload:{summary:{itemCount:120}}};
 const ctx={state,ranked,number:value=>Number(value)||0,esc:s=>String(s).replaceAll('<','&lt;'),count:String,duration:String,date:String,type:()=> '电影',image:()=>'<span class="cr-poster"></span>',imageFallback(){},all:()=>ranked(state.items,state.sortBy),app:{dataset:{},querySelectorAll:()=>[]},document:{activeElement:null},$:node};
 vm.createContext(ctx);vm.runInContext('let posterObserver;'+source.slice(source.indexOf('    function renderList()'),source.indexOf('    function renderCoverage()'))+';this.render=renderList;',ctx);
 ctx.render();assert(node('list').innerHTML.includes('作品35'));assert(!node('list').innerHTML.includes('作品36'));assert(node('list').innerHTML.includes('data-cr-more'));assert(node('count').textContent.includes('展示前 80 名'));
 state.visibleLimit=72;ctx.render();assert(node('list').innerHTML.includes('作品71'));assert(!node('list').innerHTML.includes('作品72'));
 state.query='作品79';ctx.render();assert(node('list').innerHTML.includes('第 80 名'));assert(!node('list').innerHTML.includes('data-cr-more'));
});
