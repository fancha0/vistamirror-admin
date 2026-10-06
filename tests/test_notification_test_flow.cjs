const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync('runtime/script.js', 'utf8');
const flow = source.slice(source.indexOf('function renderNotificationTestState()'), source.indexOf('function togglePasswordVisibility'));
function setup(overrides = {}) {
  const feedback = {dataset:{}};
  const button = {setAttribute(){}};
  const calls = [];
  let timeout;
  const context = {
    appState: {notificationChannelModalChannel:'telegram'},
    elements: {notifyChannelModalTest:button, notifyChannelModalSave:{}},
    document: {getElementById:()=>feedback},
    readBotConfigFromInputs:()=>({channels:{telegram:{botToken:'fixture',chatId:'fixture'}}}),
    isNotificationChannelConfigured:()=>true,
    getNotificationChannelLabel:()=> 'Telegram',
    pushBotConfigToServer:async()=>calls.push('save'),
    inviteApiFetch:async()=>{calls.push('send');return {ok:true,detail:'已送达测试消息'};},
    addSyncEvent:()=>{}, AbortController,
    setTimeout:fn=>{timeout=fn;return 1;}, clearTimeout:()=>{},
    ...overrides
  };
  vm.createContext(context);vm.runInContext(flow,context);
  return {context,feedback,button,calls,expire:()=>timeout()};
}
test('new credentials can be tested and missing fields explain what to enter',async()=>{
  const h=setup({isNotificationChannelConfigured:()=>false});
  h.context.renderNotificationTestState();assert.equal(h.button.disabled,false);
  await h.context.sendBotTest('telegram');assert.match(h.feedback.textContent,/Bot Token 和 Chat ID/);assert.deepEqual(h.calls,[]);
});
test('shows pending state and suppresses duplicate sends until complete',async()=>{
  let release;const h=setup({pushBotConfigToServer:()=>new Promise(r=>release=r)});
  const pending=h.context.sendBotTest('telegram');assert.equal(h.button.disabled,true);assert.match(h.feedback.textContent,/正在保存/);
  await h.context.sendBotTest('telegram');release();await pending;
  assert.deepEqual(h.calls,['send']);assert.equal(h.feedback.dataset.status,'success');assert.equal(h.button.disabled,false);
});
test('failed save never sends or reports success',async()=>{
  const h=setup({pushBotConfigToServer:async()=>{throw new Error('无法写入配置');}});
  await h.context.sendBotTest('telegram');assert.deepEqual(h.calls,[]);assert.match(h.feedback.textContent,/保存配置失败.*无法写入配置/);assert.equal(h.button.disabled,false);
});
test('API send errors are visible inside the dialog',async()=>{
  const h=setup({inviteApiFetch:async()=>{throw new Error('Chat not found');}});
  await h.context.sendBotTest('telegram');assert.match(h.feedback.textContent,/Chat not found/);assert.equal(h.feedback.dataset.status,'error');
});
test('HTTP success with ok false must not claim delivery',async()=>{
  const h=setup({inviteApiFetch:async()=>({ok:false,error:'被限流'})});
  await h.context.sendBotTest('telegram');assert.match(h.feedback.textContent,/被限流/);assert.equal(h.feedback.dataset.status,'error');
});
test('send timeout reports uncertain delivery and releases the button',async()=>{
  const h=setup({inviteApiFetch:(_path,{signal})=>new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(new Error('aborted'))))});
  const pending=h.context.sendBotTest('telegram');await new Promise(resolve=>setImmediate(resolve));h.expire();await pending;
  assert.match(h.feedback.textContent,/无法确认是否送达/);assert.equal(h.button.disabled,false);
});
test('save timeout explains no test was sent',async()=>{
  const h=setup({pushBotConfigToServer:(_config,{signal})=>new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(new Error('aborted'))))});
  const pending=h.context.sendBotTest('telegram');h.expire();await pending;
  assert.match(h.feedback.textContent,/尚未发送/);assert.deepEqual(h.calls,[]);
});
test('switching channel while request runs does not show the other channel result',async()=>{
  let release;const h=setup({pushBotConfigToServer:()=>new Promise(r=>release=r)});
  const pending=h.context.sendBotTest('telegram');h.context.appState.notificationChannelModalChannel='wecom';release();await pending;
  assert.equal(h.feedback.dataset.status,'idle');assert.doesNotMatch(h.feedback.textContent,/已送达/);
});
