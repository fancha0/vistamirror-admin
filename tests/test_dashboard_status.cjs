const {test}=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const path=require('node:path');
const source=fs.readFileSync(path.join(__dirname,'../runtime/dashboard.js'),'utf8');
function slice(start,end){return source.slice(source.indexOf(start),source.indexOf(end));}
function taskModel(events=[],taskData={}){
  const context={state:{taskData},app:()=>({syncEvents:events}),timeLabel:v=>v||'尚未运行'};
  vm.createContext(context);vm.runInContext(slice('  function taskRows(', '  function tasks(')+';this.rows=taskRows;',context);
  return context;
}
test('running STRM batches keep their running state even when some files fail',()=>{
  const model=taskModel();const row=model.rows({running:true,progress:{scanned:45,failed:2,remainingDirectories:3}},[])[1];
  assert.equal(row.status,'running');assert.equal(row.label,'执行中');assert(row.detail.includes('2 项失败'));assert(row.detail.includes('3 个目录'));
});
test('STRM states distinguish incomplete batches, partial failure, completed and never run',()=>{
  const model=taskModel();
  assert.equal(model.rows({syncState:{pending:['a']}},[])[1].status,'queued');
  assert.equal(model.rows({lastSummary:{failed:2}},[])[1].status,'failed');
  assert.equal(model.rows({lastSyncedAt:'2026-10-06'},[])[1].status,'success');
  assert.equal(model.rows({lastSummary:{}},[])[1].status,'idle');
});
test('Docker queue and latest terminal result are distinct; old failures do not hide newer success',()=>{
  const model=taskModel();const completed=[{status:'failed',finishedAt:'2026-10-08T10:00:00Z'},{status:'success',finishedAt:'2026-10-09T10:00:00Z'}];
  assert.equal(model.rows(null,completed)[2].status,'success');
  const queued=model.rows(null,[{status:'queued'},...completed])[2];assert.equal(queued.status,'queued');assert.equal(queued.label,'排队中');
  assert.equal(model.rows(null,[{status:'running'},...completed])[2].status,'running');
  assert.equal(model.rows(null,[completed[0]])[2].label,'最近失败');
  assert.equal(model.rows(null,[])[2].status,'idle');assert.equal(model.rows(null,null)[2].status,'unknown');
});
test('unrelated sync events cannot become media sync errors; real media failure stays visible',()=>{
  const model=taskModel([{title:'通知配置保存未完成',tone:'danger'},{title:'数据同步完成',tone:'success'}]);
  assert.equal(model.rows(null,[])[0].status,'success');
  model.state.taskData.media={status:'failed',detail:'本次 1 项媒体读取失败'};
  assert.equal(model.rows(null,[])[0].label,'失败');
});
test('failed status reads stay unconfirmed even with previously successful cached results',()=>{
  const model=taskModel([],{strmUnavailable:true,operationsUnavailable:true});
  const rows=model.rows({lastSyncedAt:'2026-10-06'},[{status:'success'}]);
  assert.equal(rows[1].status,'unknown');assert.equal(rows[2].status,'unknown');assert(rows[1].detail.includes('保留上次记录'));
});
function animation(reduced=false){
  const nodes=new Map(),frames=new Map();let next=0;
  const node=id=>{if(!nodes.has(id))nodes.set(id,{textContent:''});return nodes.get(id);};
  const context={state:{numberTweens:new Map()},$:node,text:(id,value)=>node(id).textContent=value,metricNumber:v=>typeof v==='number'&&Number.isFinite(v),metricPercent:v=>v.toFixed(1)+'%',matchMedia:()=>({matches:reduced}),requestAnimationFrame(fn){const id=++next;frames.set(id,fn);return id;},cancelAnimationFrame:id=>frames.delete(id)};
  vm.createContext(context);vm.runInContext(slice('  function animateMetric(', '  function refreshFeedback(')+';this.update=animateMetric;',context);
  function frame(now){const pending=[...frames.values()];frames.clear();pending.forEach(fn=>fn(now));}
  return {context,node,frames,frame};
}
test('metric updates interpolate from the displayed value and settle exactly on the latest sample',()=>{
  const {context:c,node,frame,frames}=animation();c.update('cpu',10);assert.equal(node('cpu').textContent,'10.0%');assert.equal(frames.size,0);
  c.update('cpu',30);frame(0);frame(180);const displayed=parseFloat(node('cpu').textContent);assert(displayed>10&&displayed<30);
  c.update('cpu',40);frame(200);assert.equal(parseFloat(node('cpu').textContent),displayed);
  frame(560);assert.equal(node('cpu').textContent,'40.0%');assert.equal(frames.size,0);
});
test('source changes and missing metrics cancel older animation instead of showing mixed interface readings',()=>{
  const {context:c,node,frame,frames}=animation();c.update('rate',10,String,'eno1');c.update('rate',30,String,'eno1');frame(0);
  c.update('rate',5,String,'eno2');assert.equal(node('rate').textContent,'5');assert.equal(frames.size,0);
  c.update('rate',10,String,'eno2');c.update('rate',null,String,'eno2');frame(400);assert.equal(node('rate').textContent,'—');assert.equal(frames.size,0);
});
test('reduced motion and stale readings are immediate without starting a number animation',()=>{
  const reduced=animation(true);reduced.context.update('cpu',10);reduced.context.update('cpu',30);assert.equal(reduced.node('cpu').textContent,'30.0%');assert.equal(reduced.frames.size,0);
  const stale=animation();stale.context.update('cpu',10);stale.context.update('cpu',30,undefined,'',false);assert.equal(stale.node('cpu').textContent,'30.0%');assert.equal(stale.frames.size,0);
});
test('refresh feedback owns the busy icon state and clears success feedback before a new request',()=>{
  const classes=new Set();const button={setAttribute(k,v){this[k]=v;},classList:{toggle(k,v){v?classes.add(k):classes.delete(k);},remove:k=>classes.delete(k)}};
  const timers=new Map();let serial=0;
  const c={state:{},$:()=>button,clearTimeout:id=>timers.delete(id),setTimeout:fn=>{timers.set(++serial,fn);return serial;}};
  vm.createContext(c);vm.runInContext(slice('  function refreshFeedback(', '  function metricAlert(')+';this.feedback=refreshFeedback;',c);
  c.feedback(true);assert.equal(button['aria-busy'],'true');assert.equal(button.disabled,true);
  c.feedback(false,true);assert(classes.has('is-done'));assert.equal(button['aria-busy'],'false');
  c.feedback(true);assert(!classes.has('is-done'));assert.equal(timers.size,0);
  c.feedback(false,false);assert.equal(button.disabled,false);
});
