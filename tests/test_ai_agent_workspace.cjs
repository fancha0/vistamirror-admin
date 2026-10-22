const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
class El {
 constructor(){this.textContent='';this.children=[];this.listeners={};this.value='';this.disabled=false;this.hidden=false;this.dataset={};this.attrs={};this.style={};this.scrollHeight=400;this.scrollTop=300;this.clientHeight=200;}
 addEventListener(name,fn){this.listeners[name]=fn;}
 set textContent(value){this._text=value;this.children=[];}
 get textContent(){return this._text + this.children.map(c=>c.textContent).join('');}
 replaceChildren(){this.children=[];this._text='';}
 append(...nodes){this.children.push(...nodes);}
 setAttribute(k,v){this.attrs[k]=v;}
 click(){if(!this.disabled)return this.listeners.click?.();}
 getBoundingClientRect(){return {left:924,top:506,width:76,height:94};}
 setPointerCapture(id){this.pointer=id;}
 hasPointerCapture(id){return this.pointer===id;}
 releasePointerCapture(){this.pointer=null;}
 focus(){}
}
function setup(tasks, ready=true, storedPosition=null) {
 const els = new Map(), calls=[], events={}, timers=new Map(); let confirmed=false,timerId=0;
 const get=id=>{if(!els.has(id))els.set(id,new El());return els.get(id)};
 get('ai-assistant-panel').hidden=true;
 const context = {isAdminReady:()=>ready,localStorage:{getItem:()=>storedPosition,setItem:(key,value)=>{storedPosition=value;}},window:{innerWidth:1000,innerHeight:700,addEventListener:(name,fn)=>{events[name]=fn;}},document:{addEventListener:(name,fn)=>{events[name]=fn;},getElementById:get,createElement:()=>new El(),querySelectorAll:()=>[],querySelector:()=>null},
 setTimeout:(fn,delay)=>{timers.set(++timerId,{fn,delay});return timerId;},clearTimeout:id=>timers.delete(id),inviteApiFetch:async(path,options)=>{calls.push({path,options});if(path==='/api/ai/agent/task')return {ok:true,tasks};if(path.endsWith('/start'))return {ok:true,task:{id:'x',status:'running',steps:[],text:''}};if(path.includes('/confirm')){confirmed=true;return {ok:true,task:{id:'x',status:'running',steps:[],text:''}};}if(path.includes('/task?id='))return {ok:true,task:confirmed?{id:'x',status:'completed',steps:[],text:'done'}:tasks[0]};return {ok:true,task:{id:'x',status:'cancelled',steps:[],text:''}};}};
 vm.runInNewContext(fs.readFileSync('runtime/ai-agent-workspace.js','utf8'),context);
 return {get,calls,events,tick:delay=>{for(const [id,timer] of [...timers])if(timer.delay===delay){timers.delete(id);timer.fn();}},position:()=>storedPosition,login:()=>{ready=true;events['vistamirror:auth-ready']();}};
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

test('pet toggles conversation without submitting or cancelling work',async()=>{
 const {get,calls}=setup([]);await flush();
 get('ai-assistant-launcher').click();await flush();
 assert.equal(get('ai-assistant-panel').hidden,false);
 assert.equal(get('ai-assistant-launcher').attrs['aria-expanded'],'true');
 get('ai-assistant-close').click();
 assert.equal(get('ai-assistant-panel').hidden,true);
 assert.equal(calls.some(c=>/start|cancel|confirm/.test(c.path)),false);
});
test('conversation restores earlier messages and keeps untrusted text as text',async()=>{
 const {get}=setup([{id:'a',status:'completed',question:'<script>bad</script>',text:'earlier'},{id:'b',status:'completed',question:'follow up',text:'latest'}]);
 await flush();
 assert.equal(get('ai-agent-user-question').textContent,'follow up');
 assert.equal(get('ai-assistant-past').children[0].textContent,'<script>bad</script>');
 assert.equal(get('ai-assistant-past').children[1].textContent,'earlier');
 assert.equal(get('ai-agent-answer').textContent,'latest');
});
test('logout removes conversation, drafts and hides pet',async()=>{
 const {get,events}=setup([{id:'x',status:'completed',question:'private',text:'private answer'}]);await flush();
 get('ai-agent-question').value='private draft';events['vistamirror:auth-lock']();
 assert.equal(get('ai-assistant').hidden,true);
 assert.equal(get('ai-assistant-panel').hidden,true);
 assert.equal(get('ai-agent-question').value,'');
 assert.equal(get('ai-agent-answer').textContent,'');
 assert.equal(get('ai-assistant-past').children.length,0);
});
test('Enter sends once and Shift Enter or IME does not submit',async()=>{
 const task={id:'x',status:'completed',question:'hello',text:'reply',steps:[]};
 const {get,calls}=setup([task]);await flush();
 get('ai-agent-question').value='new question';
 const key=get('ai-agent-question').listeners.keydown;
 key({key:'Enter',shiftKey:true,preventDefault(){throw Error('newline prevented');}});
 key({key:'Enter',isComposing:true,preventDefault(){throw Error('IME interrupted');}});
 assert.equal(calls.filter(c=>c.path.endsWith('/start')).length,0);
 key({key:'Enter',preventDefault(){}});key({key:'Enter',preventDefault(){}});await flush();
 assert.equal(calls.filter(c=>c.path.endsWith('/start')).length,1);
 assert.equal(JSON.parse(calls.find(c=>c.path.endsWith('/start')).options.body).question,'new question');
 assert.equal(get('ai-agent-question').value,'');
});

test('reply formatting uses text content and never treats model HTML as markup',async()=>{
 const {get}=setup([{id:'x',status:'completed',question:'query',steps:[],text:'共有 **44 个容器**，`docker`。<img onerror=bad>'}]);await flush();
 assert.equal(get('ai-agent-answer').textContent,'共有 44 个容器，docker。<img onerror=bad>');
 assert.equal(get('ai-agent-answer').children[1].textContent,'44 个容器');
});

test('new conversation isolates model context and does not erase server history',async()=>{
 const {get,calls}=setup([{id:'old',status:'completed',question:'private old topic',text:'old answer'}]);await flush();
 get('ai-assistant-new').click();
 assert.equal(get('ai-agent-current').hidden,true);assert.equal(get('ai-assistant-past').children.length,0);
 get('ai-agent-question').value='new topic';await get('ai-agent-run').click();
 const body=JSON.parse(calls.find(c=>c.path.endsWith('/start')).options.body);
 assert.match(body.conversationId,/^chat_/);assert.equal(body.question,'new topic');
 assert.equal(calls.some(c=>c.path.includes('clear')),false);
});
test('history and expanded drawer controls preserve task and draft',async()=>{
 const {get,calls}=setup([]);await flush();get('ai-agent-question').value='draft';
 get('ai-assistant-history-panel').hidden=true;get('ai-assistant-history-toggle').click();await flush();
 assert.equal(get('ai-assistant-history-panel').hidden,false);
 get('ai-assistant-expand').click();assert.equal(get('ai-assistant-panel').dataset.expanded,'true');
 get('ai-assistant-expand').click();assert.equal(get('ai-assistant-panel').dataset.expanded,'false');
 assert.equal(get('ai-agent-question').value,'draft');assert.equal(calls.some(c=>c.path.endsWith('/start')),false);
});
test('running task allows drafting but cannot submit duplicate or create new context',async()=>{
 const {get,calls}=setup([{id:'x',status:'running',question:'task',steps:[],text:''}]);await flush();
 assert.equal(get('ai-agent-question').disabled,false);assert.equal(get('ai-assistant-new').disabled,true);
 get('ai-agent-question').value='next';get('ai-agent-run').click();await flush();
 assert.equal(calls.some(c=>c.path.endsWith('/start')),false);
 assert.equal(get('ai-agent-stop').hidden,false);
});

test('dragging moves and saves the pet without opening chat; bounds and restored position stay visible',async()=>{
 const {get,position}=setup([]);await flush();
 const launcher=get('ai-assistant-launcher'),pet=get('ai-assistant');
 launcher.listeners.pointerdown({button:0,isPrimary:true,pointerId:1,clientX:950,clientY:550});
 launcher.listeners.pointermove({pointerId:1,clientX:200,clientY:200});
 launcher.listeners.pointerup({pointerId:1});launcher.click();
 assert.equal(get('ai-assistant-panel').hidden,true);
 assert.equal(pet.style.left,'174px');assert.equal(pet.style.top,'156px');
 assert.deepEqual(JSON.parse(position()),{x:174,y:156});
 const restored=setup([],true,position());assert.equal(restored.get('ai-assistant').style.left,'174px');
 const clipped=setup([],true,JSON.stringify({x:5000,y:-20}));
 assert.equal(clipped.get('ai-assistant').style.left,'924px');assert.equal(clipped.get('ai-assistant').style.top,'0px');
});
test('small pointer movements remain clicks and open the assistant',async()=>{
 const {get}=setup([]);await flush();const launcher=get('ai-assistant-launcher');
 launcher.listeners.pointerdown({button:0,isPrimary:true,pointerId:2,clientX:950,clientY:550});
 launcher.listeners.pointermove({pointerId:2,clientX:952,clientY:551});
 launcher.listeners.pointerup({pointerId:2});launcher.click();
 assert.equal(get('ai-assistant-panel').hidden,false);
});

test('idle pet docks at the right edge along its current height and reveals on hover',async()=>{
 const {get,tick,position}=setup([],true,JSON.stringify({x:174,y:156}));await flush();
 const pet=get('ai-assistant'),launcher=get('ai-assistant-launcher');
 tick(4000);assert.equal(pet.dataset.docked,'true');assert.equal(pet.style.left,'924px');assert.equal(pet.style.top,'156px');
 assert.deepEqual(JSON.parse(position()),{x:924,y:156});
 launcher.listeners.pointerenter();assert.equal(pet.dataset.docked,'false');
 tick(4000);assert.equal(pet.dataset.docked,'false');
 launcher.listeners.pointerleave();tick(4000);assert.equal(pet.dataset.docked,'true');
 launcher.click();assert.equal(pet.dataset.docked,'false');assert.equal(get('ai-assistant-panel').hidden,false);
 tick(4000);assert.equal(pet.dataset.docked,'false');
 get('ai-assistant-close').click();tick(4000);assert.equal(pet.dataset.docked,'true');
});
test('busy and waiting pets do not hide at the edge; logout clears the idle timer',async()=>{
 for(const status of ['running','waiting_confirmation']){
  const {get,tick,events}=setup([{id:'x',status,steps:[]}]);await flush();tick(4000);
  assert.notEqual(get('ai-assistant').dataset.docked,'true');
  events['vistamirror:auth-lock']();tick(4000);assert.equal(get('ai-assistant').hidden,true);assert.equal(get('ai-assistant').dataset.docked,'false');
 }
});
