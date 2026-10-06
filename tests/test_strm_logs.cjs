const {test}=require('node:test');
const assert=require('node:assert/strict');
const {actionOf,levelLabel,levelOf,textOf,filterEvents}=require('../runtime/strm-logs.js');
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
