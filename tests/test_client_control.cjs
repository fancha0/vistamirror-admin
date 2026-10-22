const {test}=require('node:test');
const assert=require('node:assert/strict');
const m=require('../runtime/client-control.js');
const device=(Id,Name='手机')=>({Id,Name,AppName:'播放器',AppVersion:'1.0',LastUserId:'u',LastActivityDate:'2026-10-10T09:00:00+08:00'});
const session=(DeviceId,extra={})=>({Id:'s'+DeviceId,DeviceId,DeviceName:'手机',UserName:'用户甲',Client:'播放器',LastActivityDate:'2026-10-10T10:00:00+08:00',...extra});
const ok={devicesOk:true,sessionsOk:true};
test('associate sessions by exact device id without merging equal or partially matching names',()=>{
 const rows=m.buildRows([device('1'),device('2'),device('3','手机 Pro')],[session('1')],[{Id:'u',Name:'用户甲'}],ok);
 assert.equal(rows.length,3);assert.equal(rows[0].status,'session');assert.equal(rows[1].status,'none');assert.equal(rows[2].status,'none');
 assert.deepEqual(rows[1].users,['用户甲']);assert.notEqual(rows[0].key,rows[1].key);
});
test('session-only and unidentified devices remain separate and visible',()=>{
 const rows=m.buildRows([device(''),device('')],[session('new'),session('',{Id:'s1'}),session('',{Id:'s2'})],[],ok);
 assert.equal(rows.length,5);assert.equal(rows.filter(r=>!r.registered).length,3);
 assert.equal(new Set(rows.map(r=>r.key)).size,5);
});
test('deduplicate registered ids while retaining multiple sessions and users',()=>{
 const rows=m.buildRows([device('1'),device('1')],[session('1'),session('1',{Id:'s2',UserName:'用户乙'})],[],ok);
 assert.equal(rows.length,1);assert.equal(rows[0].sessions.length,2);assert.ok(rows[0].users.includes('用户乙'));
});
test('Emby ReportedDeviceId associates the session instead of the database record Id',()=>{
 const rows=m.buildRows([{...device('317'),ReportedDeviceId:'reported-phone'}],[session('reported-phone')],[],ok);
 assert.equal(rows.length,1);assert.equal(rows[0].status,'session');assert.equal(rows[0].recordId,'317');assert.equal(rows[0].id,'reported-phone');
});
test('ambiguous reported ids retain separate registrations and do not guess session ownership',()=>{
 const devices=[{...device('1'),ReportedDeviceId:'shared'},{...device('2'),ReportedDeviceId:'shared'}];
 const rows=m.buildRows(devices,[session('shared')],[],ok);
 assert.equal(rows.length,3);assert.equal(rows.filter(r=>r.status==='none').length,2);assert.equal(rows[2].registered,false);
});
test('playing, paused, idle and absent session states are distinguished',()=>{
 const rows=m.buildRows(['1','2','3','4'].map(id=>device(id)),[session('1',{NowPlayingItem:{Name:'影片'}}),session('2',{NowPlayingItem:{Name:'影片'},PlayState:{IsPaused:true}}),session('3')],[],ok);
 assert.deepEqual(rows.map(r=>r.status),['playing','paused','session','none']);
});
test('failed session requests produce unknown state even when cached playback exists',()=>{
 const rows=m.buildRows([device('1'),device('2')],[session('1',{NowPlayingItem:{Name:'影片'}})],[],{sessionsOk:false});
 assert.deepEqual(rows.map(r=>r.status),['unknown','unknown']);assert.match(m.rowHtml(rows[0],true),/上次会话信息/);
 assert.match(m.rowHtml(rows[1],true),/读取失败/);
});
test('partial refresh preserves failed source and replaces valid empty source',()=>{
 const previous={devices:[device('1')],sessions:[session('1')],meta:{devicesAt:100,sessionsAt:100}};
 const next=m.applyRefresh(previous,[{status:'rejected'},{status:'fulfilled',value:[]}],200);
 assert.strictEqual(next.devices,previous.devices);assert.deepEqual(next.sessions,[]);
 assert.equal(next.meta.devicesAt,100);assert.equal(next.meta.sessionsAt,200);assert.equal(next.meta.devicesOk,false);assert.equal(next.meta.sessionsOk,true);
 assert.notEqual(next.meta,previous.meta);
});
test('malformed success payload does not silently become an empty device list',()=>{
 for(const value of [null,'bad',{}, {Items:null},[null],[2]])assert.throws(()=>m.normalize(value));
 assert.deepEqual(m.normalize({Items:[]}),[]);assert.deepEqual(m.normalize({Devices:[device('1')]}),[device('1')]);
});
test('text, user, client, state and chart filters compose without mutation',()=>{
 const rows=m.buildRows([device('1'),device('2','电视')],[session('1',{NowPlayingItem:{Name:'仙逆'}})],[{Id:'u',Name:'用户甲'}],ok);
 assert.equal(m.filterRows(rows,{search:'仙逆',user:'用户甲',client:'播放器',status:'playing',device:'手机'}).length,1);
 assert.equal(m.filterRows(rows,{search:'电视',status:'playing'}).length,0);assert.equal(rows.length,2);
});
test('last activity sorts keep unknown timestamps last in either direction',()=>{
 const rows=m.buildRows([device('1'),{...device('2'),LastActivityDate:''},{...device('3'),LastActivityDate:'2026-10-09T09:00:00+08:00'}],[],[],ok);
 assert.deepEqual(m.sortRows(rows,'recent').map(r=>r.id),['1','3','2']);assert.deepEqual(m.sortRows(rows,'old').map(r=>r.id),['3','1','2']);assert.deepEqual(rows.map(r=>r.id),['1','2','3']);
});
test('natural name sorting handles numbered devices',()=>{
 const rows=m.buildRows([device('1','设备10'),device('2','设备2')],[],[],ok);assert.deepEqual(m.sortRows(rows,'name').map(r=>r.name),['设备2','设备10']);
});
test('ranking counts events, including starts and stops, without claiming play counts',()=>{
 assert.deepEqual(m.historyRanks([{device:'手机',action:'start'},{device:'手机',action:'stop'},{device:'电视'},{device:'未知设备'}]),[{name:'手机',count:2},{name:'电视',count:1}]);
});
test('untrusted device, user, ids and playback text are safely rendered inline',()=>{
 const rows=m.buildRows([device('id"<img>','<script>设备</script>')],[session('id"<img>',{UserName:'<img onerror=x>',NowPlayingItem:{Name:'<script>影片</script>'}})],[],ok);
 const html=m.rowHtml(rows[0]);assert.doesNotMatch(html,/<script>|<img|<details/);assert.match(html,/&lt;script&gt;/);assert.match(html,/&quot;/);
});
test('playback progress is bounded, unknown stays unknown and paused has a label',()=>{
 const html=m.playback(session('1',{NowPlayingItem:{Name:'影片',RunTimeTicks:100},PlayState:{PositionTicks:200,PlayMethod:'Transcode',IsPaused:true}}));
 assert.match(html,/width:100%/);assert.match(html,/转码播放/);assert.match(html,/已暂停/);
 assert.match(m.playback(session('1',{NowPlayingItem:{Name:'影片'}})),/进度未返回/);
 assert.doesNotMatch(m.playback(session('1',{NowPlayingItem:{Name:'影片',RunTimeTicks:0}})),/cc-progress/);
});
test('every current session is shown inline rather than behind a disclosure',()=>{
 const rows=m.buildRows([device('1')],[session('1',{NowPlayingItem:{Name:'影片甲'}}),session('1',{NowPlayingItem:{Name:'影片乙'}})],[],ok);
 const html=m.rowHtml(rows[0]);assert.match(html,/影片甲/);assert.match(html,/影片乙/);assert.doesNotMatch(html,/<details|查看详情/);
});

test('heartbeats update row values without reshuffling; explicit sorting uses current activity',()=>{
 const rows=m.buildRows([device('1'),device('2')],[session('1'),session('2',{LastActivityDate:'2026-10-10T09:30:00+08:00'})],[],ok);
 const before=m.sortRows(rows,'recent');
 const newer=m.buildRows([device('1'),device('2')],[session('1'),session('2',{LastActivityDate:'2026-10-10T11:00:00+08:00',NowPlayingItem:{Name:'新影片'}})],[],ok);
 const after=m.stableRows(newer,before,'recent');
 assert.deepEqual(after.map(r=>r.id),['1','2']);assert.equal(after[1].status,'playing');
 assert.deepEqual(m.stableRows(newer,before,'recent',true).map(r=>r.id),['2','1']);
});
test('live membership changes remove obsolete rows and append newly arriving devices',()=>{
 const before=m.buildRows([device('1'),device('2')],[],[],ok);
 const newer=m.buildRows([device('2'),device('3')],[session('3')],[],ok);
 assert.deepEqual(m.stableRows(newer,before,'recent').map(r=>r.id),['2','3']);
 assert.deepEqual(m.stableRows(m.filterRows(newer,{status:'session'}),before,'recent').map(r=>r.id),['3']);
});
test('multiple sessions and user labels keep a stable order when API order and activity change',()=>{
 const devices=[device('1')];
 const a=session('1',{Id:'a',UserName:'甲'}), b=session('1',{Id:'b',UserName:'乙'});
 const before=m.buildRows(devices,[a,b],[],ok)[0];
 const after=m.buildRows(devices,[{...b,LastActivityDate:'2026-10-10T12:00:00+08:00'},a],[],ok)[0];
 assert.deepEqual(after.sessions.map(s=>s.Id),before.sessions.map(s=>s.Id));assert.deepEqual(after.users,before.users);
});

// Minimal DOM surface for exercising node identity and mutations without a browser dependency.
class DomNode {
 constructor(name,attrs={},children=[]){this.nodeName=name;this.nodeType=name==='#text'?3:1;this.nodeValue=null;this.attrs={...attrs};this.childNodes=[];this.parentNode=null;this.connected=true;this.moves=0;children.forEach(c=>this.append(c));}
 get attributes(){return Object.entries(this.attrs).map(([name,value])=>({name,value}));}
 get children(){return this.childNodes.filter(c=>c.nodeType===1);}
 get firstChild(){return this.childNodes[0]||null;}
 get nextSibling(){return this.parentNode?.childNodes[this.parentNode.childNodes.indexOf(this)+1]||null;}
 get isConnected(){return this.connected&&(!this.parentNode||this.parentNode.isConnected);}
 getAttribute(k){return this.attrs[k]??null;}
 hasAttribute(k){return Object.hasOwn(this.attrs,k);}
 setAttribute(k,v){this.attrs[k]=v;}
 removeAttribute(k){delete this.attrs[k];}
 append(n){this.insertBefore(n,null);}
 insertBefore(n,before){if(n.parentNode)n.remove();const index=before?this.childNodes.indexOf(before):this.childNodes.length;assert.ok(index>=0);this.childNodes.splice(index,0,n);n.parentNode=this;this.moves++;}
 remove(){if(this.parentNode){const p=this.parentNode;p.childNodes.splice(p.childNodes.indexOf(this),1);this.parentNode=null;}}
 cloneNode(deep){const n=new DomNode(this.nodeName,this.attrs,deep?this.childNodes.map(c=>c.cloneNode(true)):[]);n.nodeValue=this.nodeValue;return n;}
 getBoundingClientRect(){return this.box;}
}
const txt=value=>{const n=new DomNode('#text');n.nodeValue=value;return n;};
const el=(name,attrs={},children=[])=>new DomNode(name,attrs,children);
const playbackDom=(percent,label='影片',state='playing')=>el('ARTICLE',{'data-cc-key':'device:1','data-state':state},[
 el('DIV',{'data-cc-key':'session:1'},[el('STRONG',{},[txt(label)]),el('DIV',{'aria-label':`播放进度 ${percent}%`},[el('I',{style:`width:${percent}%`})])]),
 el('BUTTON',{'data-cc-copy':'id'},[txt('复制')])
]);
test('progress polling patches existing rows, text and bars without replacing or moving them',()=>{
 const list=el('DIV',{},[playbackDom(20)]), row=list.firstChild, sessionNode=row.firstChild, title=sessionNode.firstChild, progress=sessionNode.childNodes[1], bar=progress.firstChild, button=row.childNodes[1];
 const moves=list.moves;button.firstChild.nodeValue='已复制';
 m.reconcile(list,el('DIV',{},[playbackDom(21)]));
 assert.strictEqual(list.firstChild,row);assert.equal(list.moves,moves);assert.strictEqual(row.firstChild,sessionNode);
 assert.strictEqual(sessionNode.firstChild,title);assert.strictEqual(progress.firstChild,bar);assert.equal(bar.getAttribute('style'),'width:21%');
 assert.equal(progress.getAttribute('aria-label'),'播放进度 21%');assert.strictEqual(row.childNodes[1],button);assert.equal(button.firstChild.nodeValue,'已复制');
 m.reconcile(list,el('DIV',{},[playbackDom(22,'下一集','paused')]));
 assert.equal(title.firstChild.nodeValue,'下一集');assert.equal(row.getAttribute('data-state'),'paused');assert.strictEqual(progress.firstChild,bar);
});
test('keyed reconciliation handles intentional reordering, additions, removals and repeated keys',()=>{
 const a=el('ARTICLE',{'data-cc-key':'a'}), b=el('ARTICLE',{'data-cc-key':'b'}), list=el('DIV',{},[a,b]);
 m.reconcile(list,el('DIV',{},[el('ARTICLE',{'data-cc-key':'b'}),el('ARTICLE',{'data-cc-key':'c'}),el('ARTICLE',{'data-cc-key':'a'})]));
 assert.strictEqual(list.firstChild,b);assert.strictEqual(list.childNodes[2],a);
 m.reconcile(list,el('DIV',{},[el('ARTICLE',{'data-cc-key':'c'}),el('ARTICLE',{'data-cc-key':'c'})]));
 assert.equal(list.childNodes.length,2);assert.notStrictEqual(list.childNodes[0],list.childNodes[1]);assert.equal(a.parentNode,null);assert.equal(b.parentNode,null);
});
test('scroll anchoring compensates layout shifts and avoids overriding native scroll compensation',()=>{
 const row=el('ARTICLE',{'data-cc-key':'a'});row.box={top:120,bottom:200};const list=el('DIV',{},[row]);
 const scroller={scrollTop:300,getBoundingClientRect:()=>({top:100,bottom:500})};
 const anchor=m.captureAnchor(list,scroller,['a']);row.box.top=140;m.restoreAnchor(anchor);assert.equal(scroller.scrollTop,320);
 const next=m.captureAnchor(list,scroller,['a']);row.box.top=160;scroller.scrollTop=340;m.restoreAnchor(next);assert.equal(scroller.scrollTop,340);
 assert.equal(m.captureAnchor(list,scroller,['missing']),null);
});
