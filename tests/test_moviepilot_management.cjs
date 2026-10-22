const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const source=fs.readFileSync('runtime/script.js','utf8');
function setup() {
  const nodes=new Map();const node=k=>{
    if(!nodes.has(k))nodes.set(k,{hidden:false,innerHTML:'',value:'all',querySelectorAll:()=>[],classList:{toggle(){}},setAttribute(){}});
    return nodes.get(k);
  };
  const requests=[];
  const context={appState:{activeView:'task-center',taskCenterTab:'emby',moviePilotConfig:{enabled:true,baseUrl:'http://mp'},moviePilotWorkbench:{tab:'subscriptions',...Object.fromEntries(['subscriptions','downloads','organize'].map(k=>[k,{loading:false,payload:null,error:''}]))}},
    elements:new Proxy({}, {get:(_,k)=>node(k)}),isAdminReady:()=>true,escapeHtml:s=>String(s??''),inviteApiFetch:(url,options)=>new Promise((resolve,reject)=>requests.push({url,options,resolve,reject}))};
  vm.runInNewContext(source.slice(source.indexOf('function moviePilotBusinessRows('),source.indexOf('async function runMoviePilotWorkbenchAction(')),context);
  return {context,node,requests};
}
test('MoviePilot management only queries the visible task center panel and reuses loaded data',async()=>{
 const {context,node,requests}=setup();
 context.ensureMoviePilotManagementLoaded();assert.equal(requests.length,0);
 context.appState.taskCenterTab='moviepilot';context.ensureMoviePilotManagementLoaded();context.ensureMoviePilotManagementLoaded();
 assert.equal(requests.length,1);assert.equal(requests[0].url,'/api/moviepilot/subscriptions/query');
 assert.equal(node('taskCenterEmbyPanel').hidden,true);assert.equal(node('taskCenterMoviePilotPanel').hidden,false);
 requests[0].resolve({subscriptions:[{id:1,name:'验证订阅'}]});await new Promise(setImmediate);
 assert.match(node('moviePilotSubscriptionsList').innerHTML,/验证订阅/);
 context.ensureMoviePilotManagementLoaded();assert.equal(requests.length,1);
 context.appState.moviePilotWorkbench.tab='downloads';context.ensureMoviePilotManagementLoaded();
 assert.equal(requests[1].url,'/api/moviepilot/downloads/query');
 requests[1].resolve({tasks:[]});await new Promise(setImmediate);
 assert.match(node('moviePilotDownloadsList').innerHTML,/暂无匹配/);
 context.appState.moviePilotWorkbench.tab='organize';context.ensureMoviePilotManagementLoaded();
 assert.equal(requests[2].url,'/api/moviepilot/organize/query');
 requests[2].reject(new Error('整理数据读取失败'));await new Promise(setImmediate);
 assert.match(node('moviePilotOrganizeList').innerHTML,/整理数据读取失败/);
 assert.doesNotMatch(node('moviePilotOrganizeList').innerHTML,/暂无/);
});
test('Disconnected, hidden or locked management cannot make automatic requests',()=>{
 const {context,requests}=setup();context.appState.taskCenterTab='moviepilot';
 context.appState.moviePilotConfig.enabled=false;context.ensureMoviePilotManagementLoaded();
 context.appState.moviePilotConfig.enabled=true;context.appState.activeView='discover';context.ensureMoviePilotManagementLoaded();
 context.appState.activeView='task-center';context.isAdminReady=()=>false;context.ensureMoviePilotManagementLoaded();assert.equal(requests.length,0);
});
test('Migrated panels have unique IDs inside task center and shared resource functions remain available',()=>{
 const html=fs.readFileSync('runtime/index.html','utf8');
 assert.doesNotMatch(html,/data-view="moviepilot-search"|id="view-moviepilot-search"/);
 const start=html.indexOf('<section id="view-task-center"'),end=html.indexOf('<section id="view-drive-115"',start);
 for(const id of ['moviepilot-workbench-tabs','moviepilot-subscriptions-panel','moviepilot-downloads-panel','moviepilot-organize-panel']) {
   assert.equal(html.split(`id="${id}"`).length-1,1);assert(html.slice(start,end).includes(`id="${id}"`));
 }
 assert(source.includes('function openMoviePilotSubscribeConfirm('));assert(source.includes('function openMoviePilotResources('));
});
function resourceSetup() {
 const modal={innerHTML:''},requests=[];
 const context={document:{getElementById:()=>modal},escapeHtml:s=>String(s??''),inviteApiFetch:(url,options)=>new Promise((resolve,reject)=>requests.push({url,body:JSON.parse(options.body),resolve,reject}))};
 vm.runInNewContext(source.slice(source.indexOf('function moviePilotResourceFilters('),source.indexOf('async function loadHDHiveConfigFromServer(')),context);
 const state={title:'作品',year:'2024',tmdbId:'42',mediaType:'movie',items:[],selected:new Set(),activeFilters:{},filters:{},page:1,totalPages:1,totalCount:0,loading:false,searchError:''};
 return {modal,requests,context,state};
}
test('Resource pagination uses the cache and duplicate clicks cannot start concurrent requests',async()=>{
 const {modal,requests,context,state}=resourceSetup();
 context.loadMoviePilotResources(state,2,false);context.loadMoviePilotResources(state,2,false);
 assert.equal(requests.length,1);assert.equal(requests[0].body.refresh,false);assert.equal(requests[0].body.page,2);
 requests[0].resolve({items:[],page:2,totalPages:2});await new Promise(setImmediate);
 assert.equal(state.requesting,false);
 state.modal={};modal.innerHTML='当前弹窗';context.renderMoviePilotResources(state);assert.equal(modal.innerHTML,'当前弹窗');
});
test('A failed PT search cannot be presented as a zero-result success',async()=>{
 const {modal,requests,context,state}=resourceSetup();
 context.loadMoviePilotResources(state);requests[0].reject(new Error('站点搜索超时'));await new Promise(setImmediate);
 assert.match(modal.innerHTML,/资源搜索失败，请重试/);assert.match(modal.innerHTML,/站点搜索超时/);
 assert.doesNotMatch(modal.innerHTML,/找到 0 条资源|没有匹配的资源|正在展示此前的缓存/);
});
test('Resource sizes use readable units and missing activity is not displayed as zero',()=>{
 const {context}=resourceSetup();
 assert.equal(context.moviePilotResourceSize({sizeBytes:5465345884}),'5.09 GB');
 assert.equal(context.moviePilotResourceSize({sizeBytes:0}),'0 B');
 assert.equal(context.moviePilotResourceSize({size:'未知'}),'未知');
 assert.equal(context.moviePilotResourceCount({seedersCount:0},'seeders'),'0');
 assert.equal(context.moviePilotResourceCount({},'seeders'),'—');
 assert.equal(context.moviePilotResourceCount({peersCount:1200},'peers'),'1,200');
});
test('Selections survive cache sorting and pagination and all-page state is independent',async()=>{
 const {context,state,requests,modal}=resourceSetup();
 state.items=[{reference:'one',title:'第一条',sizeBytes:1024}];
 context.moviePilotResourceSelection(state,['one'],true);
 state.sort='size_asc';context.loadMoviePilotResources(state,2,false);
 assert.equal(requests[0].body.sort,'size_asc');assert.equal(requests[0].body.refresh,false);
 requests[0].resolve({items:[{reference:'two',title:'第二条'}],page:2,totalPages:2,totalCount:2});await new Promise(setImmediate);
 assert(state.selected.has('one'));assert.equal(state.selectedItems.get('one').sizeBytes,1024);
 assert.doesNotMatch(modal.innerHTML,/data-moviepilot-resource-select-all checked/);
 assert.match(modal.innerHTML,/已选 1 条/);assert.match(modal.innerHTML,/1 KB/);
});
test('Select-all never silently submits more resources than the download API accepts',()=>{
 const {context,state}=resourceSetup();
 state.items=Array.from({length:60},(_,i)=>({reference:String(i),title:String(i)}));
 context.moviePilotResourceSelection(state,state.items.map(r=>r.reference),true);
 assert.equal(state.selected.size,50);assert.equal(state.selectedItems.size,50);
 context.moviePilotResourceSelection(state,['0'],false);assert.equal(state.selected.size,49);
});
test('Partial download failure preserves failed choices and duplicate submissions are blocked',async()=>{
 const {context,state,requests}=resourceSetup();context.showToast=()=>{};
 state.items=[{reference:'one'},{reference:'two'}];context.moviePilotResourceSelection(state,['one','two'],true);
 context.downloadMoviePilotResources(state);context.downloadMoviePilotResources(state);
 assert.equal(requests.length,1);
 requests[0].resolve({successCount:1,failed:[{reference:'two',error:'失败'}]});await new Promise(setImmediate);
 assert.equal(state.downloading,false);assert.deepEqual([...state.selected],['two']);
 assert.match(state.downloadError,/保留选择/);assert.equal(state.searchError,'');
});
test('A row download submits only that resource while preserving other selected rows',async()=>{
 const {context,state,requests,modal}=resourceSetup();context.showToast=()=>{};
 state.items=[{reference:'one',title:'单条资源'},{reference:'two',title:'已勾选资源'}];
 context.moviePilotResourceSelection(state,['two'],true);
 context.downloadMoviePilotResources(state,'one');context.downloadMoviePilotResources(state,'one');context.downloadMoviePilotResources(state);
 assert.equal(requests.length,1);assert.deepEqual(JSON.parse(JSON.stringify(requests[0].body.references)),['one']);
 assert.equal(state.downloadingReference,'one');assert.match(modal.innerHTML,/正在添加…/);
 requests[0].resolve({successCount:1,failed:[]});await new Promise(setImmediate);
 assert.deepEqual([...state.selected],['two']);assert(state.addedResources.has('one'));assert.equal(state.downloading,false);
 assert.match(modal.innerHTML,/is-added[^>]*data-moviepilot-resource-single-download="one"[^>]*disabled>已添加/);
 context.downloadMoviePilotResources(state,'one');assert.equal(requests.length,1);
 context.moviePilotResourceSelection(state,['one'],true);assert.deepEqual([...state.selected],['two']);
});
test('An unsuccessful row download can be retried without touching batch choices',async()=>{
 const {context,state,requests,modal}=resourceSetup();context.showToast=()=>{};
 state.items=[{reference:'one',title:'单条资源'},{reference:'two',title:'已勾选资源'}];context.moviePilotResourceSelection(state,['two'],true);
 context.downloadMoviePilotResources(state,'missing');assert.equal(requests.length,0);
 context.downloadMoviePilotResources(state,'one');requests[0].resolve({successCount:0,failed:[{reference:'one',error:'下载器离线'}]});await new Promise(setImmediate);
 assert.equal(state.addedResources.has('one'),false);assert.match(state.downloadError,/下载器离线/);
 assert.match(modal.innerHTML,/重试添加/);assert.doesNotMatch(modal.innerHTML,/此前的缓存结果/);assert.deepEqual([...state.selected],['two']);
 context.downloadMoviePilotResources(state,'one');assert.equal(requests.length,2);
 requests[1].reject(new Error('连接超时'));await new Promise(setImmediate);
 assert.equal(state.downloading,false);assert.match(state.downloadError,/连接超时/);assert.deepEqual([...state.selected],['two']);
 context.downloadMoviePilotResources(state,'one');requests[2].resolve({successCount:1,failed:[]});await new Promise(setImmediate);
 assert.equal(state.downloadError,'');assert(state.addedResources.has('one'));assert.deepEqual([...state.selected],['two']);
});
