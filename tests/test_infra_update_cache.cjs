const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {runInNewContext} = require('node:vm');
const source = readFileSync(require('node:path').join(__dirname,'../runtime/infra.js'),'utf8');
const code = source.slice(source.indexOf('  async function checkImageUpdates('), source.indexOf('  function availableUpdateNames('))+'\ncheckImageUpdates';
function setup(request) {
  const state = {activeHostId:'local', updateSequence:0, imageUpdates:{web:{updateAvailable:true}},
    inventory:{containers:[{Names:'web',ID:'live',Image:'nginx:latest'}]}};
  let poll;
  const check = runInNewContext(code,{state, request, containerName:r=>r.Names, renderDocker(){}, toast(){},
    clearTimeout(){}, setTimeout(fn){poll=fn;return 1;}, activeView:()=> 'infra-docker'});
  return {state,check,poll:()=>poll};
}
test('cached results render while background scan runs and poll reads without force',async()=>{
  const urls=[];
  const ctx=setup(async url=>{urls.push(url);return {updates:{checkedAt:'saved',refreshing:urls.length===1,
    updates:{web:{containerId:'live',image:'nginx:latest',updateAvailable:true}}}};});
  await ctx.check(true);
  assert.equal(ctx.state.imageUpdates.web.updateAvailable,true);
  assert.equal(ctx.state.updateChecking,true);
  await ctx.poll()();
  assert.match(urls[0],/background=1&force=1/);
  assert.doesNotMatch(urls[1],/force=1/);
  assert.equal(ctx.state.updateChecking,false);
});
test('late response from previous host cannot replace current results',async()=>{
  let resolve;
  const ctx=setup(()=>new Promise(r=>resolve=r));
  const pending=ctx.check();
  ctx.state.activeHostId='other';ctx.state.updateSequence++;ctx.state.updateRequest=false;
  resolve({updates:{checkedAt:'old',updates:{obsolete:{updateAvailable:true}}}});
  await pending;
  assert.equal(ctx.state.imageUpdates.web.updateAvailable,true);
  assert.equal(ctx.state.imageUpdates.obsolete,undefined);
});
test('snapshot for replaced container is not shown as an update',async()=>{
  const ctx=setup(async()=>({updates:{checkedAt:'saved',updates:{web:{containerId:'replaced',updateAvailable:true}}}}));
  await ctx.check();
  assert.equal(ctx.state.imageUpdates.web,undefined);
});
