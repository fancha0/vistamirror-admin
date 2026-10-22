const {test} = require('node:test');
const assert = require('node:assert/strict');
const m = require('../runtime/user-center.js');
const now = new Date(2026,9,10,12).getTime();
const user = (Id,extra={}) => ({Id,Name:'用户'+Id,Policy:{IsDisabled:false,IsAdministrator:false,EnableAllFolders:true,EnableRemoteAccess:true,EnableContentDownloading:false,SimultaneousStreamLimit:0},...extra});
const app = (users,renewals={},sessions=[]) => ({users,renewals,sessions,clientControlMeta:{sessionsOk:true}});

test('account state separates disabled from expired and never calls an enabled account active playback',()=>{
  const rows=m.buildRows(app([user('a'),user('b',{Policy:{IsDisabled:true}}),user('c')],{c:{expiry:'2026-10-09'}}),now);
  assert.deepEqual(rows.map(r=>r.account),['normal','disabled','expired']);
  assert.deepEqual(rows.map(r=>r.live),['none','none','none']);
  assert.match(m.rowHtml(rows[0]),/账号正常/);assert.doesNotMatch(m.rowHtml(rows[0]),/活跃正常/);
});
test('validity counts local calendar days, handles today and rejects invalid dates',()=>{
  assert.equal(m.expiryDays('2026-10-10',now),0);assert.equal(m.expiryDays('2026-10-17',now),7);
  assert.equal(m.expiryDays('2026-10-09',now),-1);assert.equal(m.expiryDays('2026-02-30',now),null);
  assert.equal(m.expiryDays('',now),null);assert.equal(m.expiryDays('bad',now),null);
  const rows=m.buildRows(app([user('a'),user('b')],{a:{expiry:'2026-10-10'},b:{expiry:'2026-10-18'}}),now);
  assert.equal(rows[0].expiryLabel,'今天到期');assert.equal(rows[0].expiring,true);assert.equal(rows[1].expiring,false);
});
test('concurrency zero means unlimited; missing, negative and malformed values are unread',()=>{
  const rows=m.buildRows(app([user('a'),user('b',{Policy:{SimultaneousStreamLimit:2}}),user('c',{Policy:{}}),user('d',{Policy:{SimultaneousStreamLimit:-1}}),user('e',{Policy:{SimultaneousStreamLimit:'wrong'}})]),now);
  assert.deepEqual(rows.map(r=>r.concurrency),['不限','2 路','未读取','未读取','未读取']);
});
test('permission summaries distinguish actual policy booleans from absent information',()=>{
  assert.deepEqual(m.permission({}),{libraries:'库权限未读取',download:'下载权限未读取',remote:'远程权限未读取'});
  assert.deepEqual(m.permission({EnableAllFolders:false,EnabledFolders:['a','a','b'],EnableRemoteAccess:false,EnableContentDownloading:true}),{libraries:'可访问 2 个库',download:'允许下载',remote:'仅本地访问'});
  assert.equal(m.permission({EnableAllFolders:false}).libraries,'库权限未读取');
});
test('session matching uses exact user IDs and playing, paused, session states are independent',()=>{
  const sessions=[{UserId:'a',NowPlayingItem:{Name:'甲'}},{UserId:'b',NowPlayingItem:{Name:'乙'},PlayState:{IsPaused:true}},{UserId:'c'},{UserId:'other',UserName:'用户d',NowPlayingItem:{Name:'丙'}}];
  const rows=m.buildRows(app(['a','b','c','d'].map(id=>user(id)),{},sessions),now);
  assert.deepEqual(rows.map(r=>r.live),['playing','paused','session','none']);
  const failed={...app([user('a')],{},sessions),clientControlMeta:{sessionsOk:false}};
  assert.equal(m.buildRows(failed,now)[0].live,'unknown');
});
test('missing real login timestamps remain missing instead of borrowing creation or activity dates',()=>{
  const rows=m.buildRows(app([user('a',{DateCreated:'2026-10-01',LastActivityDate:'2026-10-09'})]),now);
  assert.equal(rows[0].login,'');assert.equal(rows[0].activity,'2026-10-09');
  assert.match(m.rowHtml(rows[0]),/登录 未记录/);
});
test('search, account, role, validity and live filters compose; VIP inference preserves existing behavior',()=>{
  const rows=m.buildRows(app([user('a'),user('b',{Policy:{IsDisabled:true,IsAdministrator:true}})],{a:{note:'VIP 家庭',expiry:'2026-10-17'}}),now);
  assert.equal(m.filterRows(rows,{search:'家庭',role:'vip',account:'normal',expiry:'expiring'}).length,1);
  assert.equal(m.filterRows(rows,{search:'家庭',role:'admin'}).length,0);
  assert.equal(m.filterRows(rows,{live:'playing'}).length,0);
});
test('expiry sorting puts undated and invalid dates last, activity and login use distinct fields',()=>{
  const rows=m.buildRows(app([user('a',{LastActivityDate:'2026-10-10'}),user('b',{LastLoginDate:'2026-10-09'}),user('c',{LastLoginDate:'2026-10-08'})],{b:{expiry:'2026-10-20'},c:{expiry:'2026-10-11'}}),now);
  assert.deepEqual(m.sortRows(rows,'expiry').map(r=>r.id),['c','b','a']);
  assert.deepEqual(m.sortRows(rows,'activity').map(r=>r.id),['a','b','c']);
  assert.deepEqual(m.sortRows(rows,'login').map(r=>r.id),['b','c','a']);
  assert.deepEqual(rows.map(r=>r.id),['a','b','c']);
});
test('disabled and expired statistics are disjoint; a disabled expired user retains its expiry detail',()=>{
  const rows=m.buildRows(app([user('a'),user('b',{Policy:{IsDisabled:true}}),user('c')],{b:{expiry:'2026-10-09'},c:{expiry:'2026-10-09'}}),now);
  const s=m.stats(rows);assert.equal(s.disabled,1);assert.equal(s.expired,1);assert.equal(s.normal,1);
  assert.match(m.rowHtml(rows[1]),/已禁用/);assert.match(m.rowHtml(rows[1]),/已过期 1 天/);
});
test('rendering escapes account names, notes and IDs without a direct destructive button',()=>{
  const rows=m.buildRows(app([user('id"<img>',{Name:'<script>名字</script>'})],{'id"<img>':{note:'<img onerror=x>'}}),now);
  const html=m.rowHtml(rows[0]);assert.doesNotMatch(html,/<script>|<img|删除|data-ucm-action="remove"/);
  assert.match(html,/&lt;script&gt;/);assert.match(html,/&quot;/);assert.match(html,/data-ucm-more/);
});
test('building, filtering and sorting do not mutate users, renewals or sessions',()=>{
  const source=app([user('a')],{a:{note:'备注'}},[{UserId:'a'}]), before=JSON.stringify(source);
  const rows=m.buildRows(source,now);m.filterRows(rows,{role:'user'});m.sortRows(rows,'expiry');
  assert.equal(JSON.stringify(source),before);
});
