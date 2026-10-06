const {test}=require('node:test');const assert=require('node:assert/strict');
const {ranked,normalize,createLoader}=require('../runtime/content-ranking.js');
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
