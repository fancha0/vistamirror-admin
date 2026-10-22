const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync('runtime/script.js', 'utf8');
const adjust = source.slice(source.indexOf('function getNotificationRuntimeAdjustedPayload'), source.indexOf('function getNotificationChannelLabel'));
function setup(runtime) {
  const context = {appState:{}, normalizeNotificationConfig:()=>({runtime:{playback:runtime}}),
    getNotificationPreviewPayload:()=>({ip_line:'📍 上海 · 203.0.113.8', overview_line:'📖 本集简介\n内容',overview_block:'旧简介'})};
  vm.createContext(context);vm.runInContext(adjust, context);return context;
}
test('hiding synopsis removes the new card field as well as the legacy field',()=>{
  const c=setup({showOverview:false,showIp:false});
  const result=c.getNotificationRuntimeAdjustedPayload('playback.start');
  assert.equal(result.overview_line,'');assert.equal(result.overview_block,'');assert.equal(result.ip_line,'');
});
test('geo opt-out shows only the IP in card previews',()=>{
  const c=setup({showOverview:true,showIp:true,showIpGeo:false});
  assert.equal(c.getNotificationRuntimeAdjustedPayload('playback.start').ip_line,'📍 203.0.113.8');
  assert.equal(c.getNotificationSampleLabel('movie'),'电影播放示例');
});
test('playback history URL opens history with the requested username',()=>{
  const start=source.indexOf('const initialParams =');
  const end=source.indexOf('renderAll();',start);
  const calls=[];
  const context={URLSearchParams, appState:{activeView:'overview'}, VIEW_META:{logs:{}},
    window:{location:{search:'?view=logs&user=Alice%20Test'},VMPlaybackHistory:{showUser:(id,name)=>calls.push([id,name])}},
    switchView:view=>calls.push(view)};
  vm.createContext(context);vm.runInContext(source.slice(start,end),context);
  assert.deepEqual(calls,[['','Alice Test'],'logs']);
});
test('history dropdown retains the requested user when its options arrive after startup',()=>{
  const history=fs.readFileSync('runtime/playback-history.js','utf8');
  const node={value:'',dataset:{},innerHTML:''};
  const context={state:{requestedUser:{name:'Alice',id:''}}, $:()=>node, esc:s=>s};
  vm.createContext(context);
  vm.runInContext(history.slice(history.indexOf('  function options('),history.indexOf('  function artKey(')),context);
  context.options('log-user-filter',[],r=>r.user,'全部用户');
  assert.equal(node.value,'Alice');
  context.options('log-user-filter',[{user:'Bob'}],r=>r.user,'全部用户');
  assert.equal(node.value,'Alice');
  context.state.requestedUser=null;node.value='';
  context.options('log-user-filter',[{user:'Bob'}],r=>r.user,'全部用户');
  assert.equal(node.value,'');
});
test('switching notification event or channel requests its own preview immediately',()=>{
  const calls=[];
  const context={appState:{notificationWorkspaceChannel:'telegram',notificationWorkspaceEvent:'playback.start'},
    readBotConfigFromInputs:()=>({}),renderNotificationWorkspaceControls:()=>{},renderNotificationConfiguredSections:()=>{},
    refreshNotificationTemplatePreview:(channel,event)=>calls.push([channel,event])};
  vm.createContext(context);
  vm.runInContext(source.slice(source.indexOf('function setNotificationWorkspaceChannel'),source.indexOf('function renderNotificationChannelModal')),context);
  context.setNotificationWorkspaceEvent('playback.stop');
  context.setNotificationWorkspaceChannel('wecom');
  assert.deepEqual(calls,[['telegram','playback.stop'],['wecom','playback.stop']]);
});
