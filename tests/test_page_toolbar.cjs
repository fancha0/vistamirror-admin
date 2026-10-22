const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const source=fs.readFileSync('runtime/script.js','utf8');
const start=source.indexOf('  function ensureTopbarActionGroup() {');
const end=source.indexOf('\n  function ensureModuleMounted()',start);
const code=source.slice(start,end);

test('scheduled-task controls mount outside the hidden legacy header and refresh still works',async()=>{
 const mounted=[],events={};let refreshed=0;
 const toggle={checked:false,addEventListener:(event,fn)=>events[event]=fn};
 const refresh={addEventListener:(event,fn)=>events['refresh:'+event]=fn};
 const group={querySelector:s=>s.includes('notify')?toggle:refresh};
 const host={appendChild:node=>mounted.push(node)};
 const refs={};
 const context={refs,elements:{topbarActions:{appendChild:()=>{throw Error('hidden header captured task controls')}}},state:{notifyEnabled:true},STORAGE_KEY:'notify',HTMLInputElement:Object,
   document:{createElement:()=>group,getElementById:id=>id==='task-center-page-actions'?host:null},localStorage:{setItem:()=>{}},showToast:()=>{},refreshScheduledTasks:async options=>{assert.equal(options.manual,true);refreshed++;}};
 vm.createContext(context);vm.runInContext(code+';ensureTopbarActionGroup();',context);
 assert.equal(mounted.length,1);assert.equal(toggle.checked,true);await events['refresh:click']();assert.equal(refreshed,1);
 vm.runInContext('ensureTopbarActionGroup();',context);assert.equal(mounted.length,1);
});
