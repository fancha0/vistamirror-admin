const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
class El {
 constructor(){this.textContent='';this.children=[];this.listeners={};this.value='';this.disabled=false;this.hidden=false;}
 addEventListener(name,fn){this.listeners[name]=fn;}
 replaceChildren(){this.children=[];}
 append(node){this.children.push(node);}
 focus(){}
}
function setup(tasks, ready=true) {
 const els = new Map(), calls=[], events={}; let confirmed=false;
 const get=id=>{if(!els.has(id))els.set(id,new El());return els.get(id)};
 const context = {isAdminReady:()=>ready,window:{addEventListener:(name,fn)=>{events[name]=fn;}},document:{addEventListener:(name,fn)=>{events[name]=fn;},getElementById:get,createElement:()=>new El(),querySelectorAll:()=>[]},
 setTimeout:()=>1,clearTimeout:()=>{},inviteApiFetch:async(path,options)=>{calls.push({path,options});if(path==='/api/ai/agent/task')return {ok:true,tasks};if(path.includes('/confirm')){confirmed=true;return {ok:true,task:{id:'x',status:'running',steps:[],text:''}};}if(path.includes('/task?id='))return {ok:true,task:confirmed?{id:'x',status:'completed',steps:[],text:'done'}:tasks[0]};return {ok:true,task:{id:'x',status:'cancelled',steps:[],text:''}};}};
 vm.runInNewContext(fs.readFileSync('runtime/ai-agent-workspace.js','utf8'),context);
 return {get,calls,events,login:()=>{ready=true;events['vistamirror:auth-ready']();}};
}
const flush=()=>new Promise(resolve=>setImmediate(resolve));
test('restores an approval without another paid model request and renders text safely',async()=>{
 const {get,calls}=setup([{id:'x',status:'waiting_confirmation',question:'<img onerror=bad>',text:'review',steps:[],approval:{label:'扫描电影',summary:'指定库'}}]);
 await flush();
 assert.equal(calls.filter(x=>x.path.endsWith('/start')).length,0);
 assert.equal(get('ai-agent-approval-title').textContent,'扫描电影');
 assert.equal(get('ai-agent-run').disabled,true);
 assert.equal(get('ai-agent-history').children[0].textContent,'等待你确认操作 · <img onerror=bad>');
 await get('ai-agent-approve').listeners.click();
 assert.equal(JSON.parse(calls.find(x=>x.path.endsWith('/confirm')).options.body).id,'x');
 assert.equal(get('ai-agent-answer').textContent,'done');
});
test('cancel sends only server task id, never action payload',async()=>{
 const {get,calls}=setup([{id:'x',status:'waiting_confirmation',steps:[],approval:{label:'scan',summary:'scope'}}]);
 await flush();await get('ai-agent-stop').listeners.click();
 assert.deepEqual(JSON.parse(calls.find(x=>x.path.endsWith('/cancel')).options.body),{id:'x'});
});
test('waits for login before restoring pending work',async()=>{
 const {get,calls,login}=setup([{id:'x',status:'waiting_confirmation',steps:[],approval:{label:'scan',summary:'scope'}}],false);
 await flush();assert.equal(calls.length,0);
 login();await flush();
 assert.equal(get('ai-agent-approval').hidden,false);
 assert.equal(calls.some(x=>x.path.endsWith('/start')),false);
});
