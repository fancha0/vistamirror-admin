const {test}=require('node:test');
const assert=require('node:assert/strict');
const m=require('../runtime/playback-history.js');
const record=(overrides={})=>({time:'2026-10-10T10:00:00+08:00',user:'用户甲',title:'光阴之外 - S1, Ep20 - 三个小可爱',client:'播放器',device:'手机',...overrides});
test('user-management history shortcuts match IDs before names and retain legacy name-only records',()=>{
  const rows=[record({userId:'a',user:'旧名字'}),record({userId:'b',user:'用户甲'}),record(),record({user:'用户乙'})];
  assert.deepEqual(m.filtered(rows,{userId:'a',user:'用户甲'}),[rows[0],rows[2]]);
  assert.deepEqual(m.filtered(rows,{user:'用户甲'}),[rows[1],rows[2]]);
});
test('Emby user IDs match across hyphenated GUID and compact uppercase API formats',()=>{
  const row=record({userId:'abcdef12-3456-7890-abcd-ef1234567890',user:'旧名字'});
  assert.equal(m.filtered([row],{userId:'ABCDEF1234567890ABCDEF1234567890',user:'新名字'}).length,1);
  assert.equal(m.filtered([row],{userId:'ABCDEF1234567890ABCDEF1234567891',user:'旧名字'}).length,0);
});
test('activity-log internal numeric IDs fall back to exact usernames rather than rejecting every GUID account',()=>{
  const rows=[record({userId:'5'}),record({userId:'7',user:'用户乙'})];
  assert.deepEqual(m.filtered(rows,{userId:'ABCDEF1234567890ABCDEF1234567890',user:'用户甲'}),[rows[0]]);
});
test('position-derived duration without paired timestamps remains unknown',()=>{
  assert.equal(m.rangeOf(record({duration:20,durationSec:1200})),null);
  assert.equal(m.metrics([record({duration:20})]).known,0);
  assert.equal(m.rangeOf(record({startTime:'bad',endTime:'bad'})),null);
});
test('paired intervals preserve seconds, cross midnight and reject negative ranges',()=>{
  const startTime='2026-10-09T23:59:45+08:00',endTime='2026-10-10T00:00:15+08:00';
  assert.equal(m.rangeOf(record({startTime,endTime})).seconds,30);
  assert.equal(m.durationText(30),'30 秒');
  assert.equal(m.rangeOf(record({startTime:endTime,endTime:startTime})),null);
});
test('overlapping records count once per user and separately for distinct users',()=>{
  const a=record({startTime:'2026-10-10T10:00:00+08:00',endTime:'2026-10-10T10:10:00+08:00'});
  const b=record({startTime:'2026-10-10T10:05:00+08:00',endTime:'2026-10-10T10:15:00+08:00'});
  assert.equal(m.metrics([a,b]).seconds,900);
  assert.equal(m.metrics([a,{...b,user:'用户乙'}]).seconds,1200);
});
test('date, user, device, client and text filters compose without changing input',()=>{
  const rows=[record(),record({user:'用户乙',time:'2026-10-01T10:00:00+08:00'}),record({device:'电视'})];
  assert.equal(m.filtered(rows,{range:'7',user:'用户甲',device:'手机',client:'播放器',search:'光阴'},Date.parse('2026-10-10T12:00:00+08:00')).length,1);
  assert.equal(m.filtered(rows,{range:'custom',start:'2026-10-11',end:'2026-10-10'}).length,0);
  assert.equal(rows.length,3);
});
test('missing durations stay last in both duration sorts',()=>{
  const unknown=record(), short=record({startTime:'2026-10-10T10:00:00+08:00',endTime:'2026-10-10T10:01:00+08:00'}),long=record({startTime:'2026-10-10T10:00:00+08:00',endTime:'2026-10-10T10:05:00+08:00'});
  assert.deepEqual(m.sorted([unknown,short,long],'long'),[long,short,unknown]);
  assert.deepEqual(m.sorted([unknown,long,short],'short'),[short,long,unknown]);
});
test('optional grouping separates users and devices while retaining every original event',()=>{
  const rows=[record(),record({title:'光阴之外 - S1, Ep19 - 第十九集'}),record({user:'用户乙'}),record({device:'电视'})];
  const groups=m.grouped(rows);
  assert.equal(groups.length,3);assert.equal(groups[0].__members.length,2);
  assert.equal(groups.flatMap(r=>r.__members).length,4);
  assert.equal(m.metrics(rows).works,1);
});
test('poster enrichment uses the supported global item lookup and preserves episode metadata',async()=>{
  const episode={Id:'42',Type:'Episode',SeriesId:'series',SeriesPrimaryImageTag:'series-tag'};
  const paths=[];let received;
  const result=await m.lookupArt(record({itemId:'42'}),{fetch:async path=>{paths.push(path);return {Items:[episode]};},poster:item=>{received=item;return {url:'poster',source:'series_primary'};}});
  assert.match(paths[0],/^\/Items\?Ids=42&Fields=/);
  assert.equal(received.SeriesId,'series');assert.equal(received.SeriesPrimaryImageTag,'series-tag');
  assert.equal(result.source,'series_primary');
});
test('missing items use exact title fallback, while ambiguous or unrelated matches stay neutral',async()=>{
  let calls=0;
  const result=await m.lookupArt(record({itemId:'gone'}),{fetch:async()=>++calls===1?{Items:[]}:{Items:[{Id:'series',Name:'光阴之外',Type:'Series'}]},poster:item=>item.Id});
  assert.equal(result,'series');assert.equal(calls,2);
  for(const Items of [[{Name:'光阴之外'},{Name:'光阴之外'}],[{Name:'其他作品'}]]) {
    assert.equal(await m.lookupArt(record(),{fetch:async()=>({Items}),poster:()=>assert.fail('must not select ambiguous or unrelated art')}),null);
  }
});
test('inline events retain second precision and explicitly distinguish missing timestamps',()=>{
  const row=record({action:'stop',time:'2026-10-10T10:05:07+08:00',startTime:'2026-10-10T10:00:03+08:00',endTime:'2026-10-10T10:05:07+08:00'});
  const html=m.eventCopy(row);
  assert.match(html,/结束播放/);assert.match(html,/10:00:03/);assert.match(html,/10:05:07/);
  assert.equal((m.eventCopy(record({action:'start'})).match(/未记录/g)||[]).length,2);
  assert.equal(m.fullTime('invalid'),'未记录');
});
test('expanded groups expose every event, its device and timestamps without interactive disclosure',()=>{
  const rows=[record({title:'<script>危害</script>',action:'start',client:'播放器 & 客户端'}),record({title:'<script>危害</script>',action:'stop',time:'2026-10-10T11:00:00+08:00'})];
  const html=m.groupCopy(m.grouped(rows)[0]);
  assert.equal((html.match(/class="ph-group-event"/g)||[]).length,2);
  assert.match(html,/开始播放/);assert.match(html,/结束播放/);assert.match(html,/客户端/);assert.match(html,/手机/);
  assert.match(html,/&lt;script&gt;/);assert.doesNotMatch(html,/<script>|<button|<details/);
});
