const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
function workspace() {
  const nodes=new Map();
  const node=id=>{if(!nodes.has(id))nodes.set(id,{textContent:'',classList:{toggle(){},remove(){},add(){}},removeAttribute(){},focus(){this.focused=true;}});return nodes.get(id);};
  const saved={enabled:true,publicBaseUrl:'http://example.test:8099',sourceCid:'123',updatedAt:'2026-10-06',includeFileName:true};
  const context={appState:{strm115Config:saved},normalizeStrm115Config:x=>({...x}),readStrm115ConfigFromInputs:()=>({...context.draft}),elements:{strm115PublicBaseUrl:{value:saved.publicBaseUrl},strm115SaveBtn:node('save')},document:{getElementById:node},escapeHtml:x=>String(x).replace(/</g,'&lt;'),URL,showToast:x=>context.toast=x,draft:{...saved,updatedAt:'',includeFileName:false}};
  vm.createContext(context);
  const source=fs.readFileSync('runtime/script.js','utf8');
  vm.runInContext(source.slice(source.indexOf('let strm115Busy = false;'),source.indexOf('let strm115LogConsole = null;')),context);
  return {context,node};
}
test('unsaved source changes block operations and focus save; saved form passes',()=>{
  const {context,node}=workspace();
  assert.equal(context.requireStrm115Saved(),true);
  context.draft.sourceCid='456';
  assert.equal(context.requireStrm115Saved(),false);
  assert.equal(node('strm115-draft-state').textContent,'有未保存的修改');
  assert.equal(node('save').focused,true);
  assert(context.toast.includes('先保存'));
  assert.equal(node('strm115-floating-save').hidden,false);
  context.draft.sourceCid='123';
  context.updateStrm115DraftState();
  assert.equal(node('strm115-floating-save').hidden,true);
});
test('Emby link accepts only HTTP services and rejects executable addresses',()=>{
  const {context,node}=workspace();
  context.updateStrm115DraftState();
  assert.equal(node('strm115-open-emby').href,'http://example.test:8099/web/index.html#!/home');
  context.elements.strm115PublicBaseUrl.value='javascript:alert(1)';
  context.updateStrm115DraftState();
  assert.equal(node('strm115-open-emby').hidden,true);
});
test('summary retains zero counts and remaining batch work',()=>{
  const {context}=workspace();
  const summary=context.strm115SummaryText({scanned:7,videos:2,created:0,failed:1,remainingDirectories:3,pages:1});
  assert(summary.includes('新增 0'));assert(summary.includes('失败 1'));assert(summary.includes('剩余 3 个目录'));
});
test('quick verification reports index and root check without inventing sync counts',()=>{
  const {context}=workspace();
  const summary=context.strm115SummaryText({mode:'quick_verify',rootItems:4,knownVideos:2,hasMore:true});
  assert(summary.includes('首页 4 项'));assert(summary.includes('已索引 2 个视频'));assert(summary.includes('不生成或删除'));assert(!summary.includes('扫描 0'));
});
test('first load stays masked until server data arrives; failure offers retry',async()=>{
  const nodes=new Map();
  const node=id=>{if(!nodes.has(id))nodes.set(id,{hidden:false,classList:{toggle(name,value){this[name]=value;}},setAttribute(name,value){this[name]=value;}});return nodes.get(id);};
  let resolve,reject;
  const context={isAdminReady:()=>true,document:{getElementById:node},appState:{},DEFAULT_STRM115_CONFIG:{},normalizeStrm115Config:x=>x,renderStrm115Samples(){},renderStrm115Console(){context.rendered=true;},inviteApiFetch:()=>new Promise((ok,no)=>{resolve=ok;reject=no;}),showToast(){}};
  vm.createContext(context);
  const source=fs.readFileSync('runtime/script.js','utf8');
  vm.runInContext('let strm115Loaded = false;\n'+source.slice(source.indexOf('function setStrm115LoadState('),source.indexOf('async function saveStrm115Config(')),context);
  let request=context.loadStrm115Config({silent:true});
  assert.equal(node('view-strm-115')['aria-busy'],'true');
  assert.equal(context.rendered,undefined);
  reject(Error('offline'));
  assert.equal(await request,false);
  assert.equal(node('strm115-load-retry').hidden,false);
  assert.equal(node('strm115-load-panel').hidden,false);
  request=context.loadStrm115Config();
  assert.equal(node('strm115-load-retry').hidden,true);
  resolve({strm115Config:{enabled:true},status:{fileCount:2}});
  assert.equal(await request,true);
  assert.equal(context.rendered,true);
  assert.equal(node('strm115-load-panel').hidden,true);
  assert.equal(node('view-strm-115')['aria-busy'],'false');
});

test('playback results distinguish read failure from resolution failure and advise next steps',()=>{
  const {context}=workspace();
  const passed=context.strm115PlaybackMarkup({resolveMs:2,readBytes:1024,rangeSupported:false,elapsedMs:6});
  assert(passed.includes('链路检测通过'));assert(passed.includes('分段读取未确认'));assert(passed.includes('完整')===false);assert(passed.includes('Emby 验证拖动'));
  const read=context.strm115PlaybackMarkup(null,{message:'<offline>',payload:{testStage:'read'}});
  assert(read.includes('地址解析成功'));assert(read.includes('视频读取失败'));assert(read.includes('&lt;offline>'));
  const resolve=context.strm115PlaybackMarkup(null,{message:'登录失效',payload:{testStage:'resolve'}});
  assert(resolve.includes('地址解析失败'));assert(resolve.includes('115 登录状态'));
});
test('progress reports measured counts, remaining directories and elapsed time',()=>{
  const {context}=workspace();
  const text=context.strm115ProgressText({action:'strm115_scan',detail:{path:'/电影',scanned:8,videos:2,pages:3,remainingDirectories:4}},65000);
  assert(text.includes('视频 2 个'));assert(text.includes('剩余 4 个目录'));assert(text.includes('65 秒'));assert(text.includes('等待当前目录返回'));assert(!text.includes('%'));
});
