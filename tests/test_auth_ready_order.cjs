const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('runtime/script.js','utf8');
const start=source.indexOf('async function bootstrapAdminAuth() {');
const end=source.indexOf('\nlet authLockTimer',start);
const bootstrap=source.slice(start,end);
test('auth-ready observers can immediately access authenticated page controllers',async()=>{
 for(const authEnabled of [true,false]) {
   const state={authBootstrapped:false};let observed;
   const context={appState:state,fetchAuthMe:async()=>({ok:true,authEnabled,user:{name:'admin'}}),applyAuthUiState:()=>{observed=state.authBootstrapped && (!state.authEnabled || state.authenticated);},setAuthError:()=>{}};
   vm.runInNewContext(bootstrap,context);
   assert.equal(await context.bootstrapAdminAuth(),true);
   assert.equal(observed,true);
 }
});
test('unauthenticated bootstrap does not expose the assistant',async()=>{
 const state={authBootstrapped:false};let mode;
 const context={appState:state,fetchAuthMe:async()=>({ok:false,authEnabled:true}),applyAuthUiState:x=>{mode=x.mode;},setAuthError:()=>{}};
 vm.runInNewContext(bootstrap,context);
 assert.equal(await context.bootstrapAdminAuth(),false);
 assert.equal(mode,'login');assert.equal(state.authenticated,false);
});
