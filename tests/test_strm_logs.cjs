const {test}=require('node:test');
const assert=require('node:assert/strict');
const {categoryOf,newEventCount,create,actionOf,levelLabel,levelOf,textOf,filterEvents}=require('../runtime/strm-logs.js');
test('historical failure events show as errors and retain concrete cause',()=>{
  const event={level:'warning',action:'strm115_sync_failed',time:'2026-09-21T01:00:00Z',message:'同步失败',detail:{error:'权限不足',failed:2}};
  assert.equal(levelOf(event),'error');assert(textOf(event).includes('原因=权限不足'));
  assert.equal(filterEvents([event],'error','权限').length,1);assert.equal(filterEvents([event],'info','').length,0);
});
test('export includes counts and zero values rather than labeling all info as completed',()=>{
  const event={level:'info',action:'strm115_scan',message:'扫描目录',detail:{cacheHit:false,updated:0,path:'/影片'}};
  assert(textOf(event).includes('更新=0'));assert(textOf(event).includes('缓存命中=否'));
  assert.equal(filterEvents([event],'all','/影片').length,1);
});
test('important view hides routine scanning but keeps failures and task results',()=>{
  const events=[{action:'strm115_scan',level:'info'},{action:'strm115_progress',level:'info'},{action:'strm115_file',level:'error',detail:{error:'无写入权限'}},{action:'strm115_sync',level:'info'}];
  assert.deepEqual(filterEvents(events,'important','').map(e=>e.action),['strm115_file','strm115_sync']);
  assert.equal(filterEvents(events,'all','').length,4);
  assert.equal(filterEvents(events,'important','权限').length,1);
});

test('Chinese labels are used in display and export; original action remains searchable',()=>{
  const event={action:'strm115_playback_redirect',level:'info',message:'播放跳转',detail:{fileId:'123',elapsedMs:322}};
  assert.equal(actionOf(event),'播放跳转');
  assert.equal(levelLabel(event),'信息');
  assert(textOf(event).includes('信息 [播放跳转]'));
  assert(textOf(event).includes('文件编号=123'));
  assert(textOf(event).includes('耗时（毫秒）=322'));
  assert.equal(filterEvents([event],'all','播放跳转').length,1);
  assert.equal(filterEvents([event],'all','playback_redirect').length,1);
  assert.equal(actionOf({action:'unknown'}),'其他事件');
});

test('category filters isolate playback, sync, files and errors',()=>{
  const events=[{action:'strm115_resolve_cache',level:'info'},{action:'strm115_sync',level:'info'},{action:'strm115_file',level:'error'}];
  assert.equal(categoryOf(events[0]),'playback');
  assert.equal(filterEvents(events,'all','','sync').length,1);
  assert.equal(filterEvents(events,'all','','file').length,1);
  assert.equal(filterEvents(events,'all','','error').length,1);
});
test('playback recovery and upstream rejection are readable Chinese playback events',()=>{
  const retry={action:'strm115_resolve_retry',level:'warning',detail:{upstreamStatus:403}};
  assert.equal(actionOf(retry),'重新解析');assert.equal(categoryOf(retry),'playback');assert(textOf(retry).includes('上游状态=403'));
  assert.equal(actionOf({action:'strm115_resolve_verified'}),'读取校验通过');
  assert.equal(actionOf({action:'strm115_playback_read_failed'}),'视频读取失败');
});
test('new log count handles duplicates and bounded-window rotation',()=>{
  const a={time:'1',message:'a'},b={time:'2',message:'b'},c={time:'3',message:'c'};
  assert.equal(newEventCount([a,b],[b,c]),1);
  assert.equal(newEventCount([a,a],[a,a,a]),1);
  assert.equal(newEventCount([a,b],[a,b]),0);
});
test('unread shortcut counts only new matching logs and resumes follow',async()=>{
  const nodes=new Map();
  function node(id) {
    if(!nodes.has(id)) nodes.set(id,{value:'',checked:false,hidden:false,scrollTop:0,scrollLeft:0,scrollHeight:1000,clientHeight:100,style:{},classList:{toggle(){}},handlers:{},addEventListener(type,fn){this.handlers[type]=fn;},setAttribute(){},focus(){},querySelectorAll(){return [];}});
    return nodes.get(id);
  }
  const prior=global.document;
  global.document={getElementById:node,hidden:false,activeElement:null,body:{style:{}},addEventListener(){}};
  node('strm115-log-level').value='all';node('strm115-log-category').value='playback';node('strm115-log-limit').value='100';node('strm115-log-follow').checked=true;
  const a={time:'2026-10-06T00:00:00Z',action:'strm115_resolve_cache',message:'缓存'};
  const b={time:'2026-10-06T00:01:00Z',action:'strm115_resolve_done',message:'完成'};
  let events=[a];
  const console=create(async()=>({events}),()=>{});
  try {
    console.open();await new Promise(resolve=>setImmediate(resolve));
    node('strm115-log-follow').checked=false;node('strm115-log-list').scrollTop=20;
    events=[{action:'strm115_scan',message:'目录'},b,a];await console.refresh(true);
    assert.equal(node('strm115-log-new').hidden,false);
    assert(node('strm115-log-new').textContent.includes('新增 1 条'));
    assert.equal(node('strm115-log-list').scrollTop,20);
    await console.refresh(true);assert(node('strm115-log-new').textContent.includes('新增 1 条'));
    node('strm115-log-new').handlers.click();
    assert.equal(node('strm115-log-follow').checked,true);
    assert.equal(node('strm115-log-new').hidden,true);
    assert.equal(node('strm115-log-list').scrollTop,1000);
  } finally {console.close();global.document=prior;}
});
