const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

// Exercise the actual feed/scroll event handlers with deferred network responses.
const elements = new Map(), rootEvents = {}, scrollEvents = {}, frames = [], requests = [];
let sentinelTop = 1200;
const element = name => {
  if (!elements.has(name)) elements.set(name, {
    innerHTML: '', textContent: '', value: '', hidden: false, style: {},
    setAttribute() {}, querySelectorAll() { return []; },
    addEventListener(type, callback) { this.events ||= {}; this.events[type] = callback; },
    getBoundingClientRect() { return {top:sentinelTop, bottom:sentinelTop+42}; }
  });
  return elements.get(name);
};
const scroller = {style:{}, scrollTo() {}, getBoundingClientRect:()=>({bottom:800}), addEventListener:(event,callback)=>scrollEvents[event]=callback};
const root = {innerHTML:'', querySelector:element, closest:()=>scroller, addEventListener:(event,callback)=>rootEvents[event]=callback};
const context = {
  document:{getElementById:id=>id==='discovery-root' ? root : null,addEventListener() {}},
  window:{innerHeight:800,requestAnimationFrame:fn=>frames.push(fn),addEventListener() {}},
  appState:{activeView:'discover',moviePilotConfig:{}},isAdminReady:()=>true,
  escapeHtml:value=>String(value ?? ''),moviePilotListPosterUrl:()=>'',
  inviteApiFetch:(url, options)=> {
    if (url==='/api/discovery/library') return Promise.resolve({items:[]});
    return new Promise((resolve,reject)=>requests.push({url,payload:JSON.parse(options.body),resolve,reject}));
  }, console
};
vm.runInNewContext(fs.readFileSync('runtime/discovery.js','utf8'),context);
const flush = async()=>{for(let i=0;i<8;i++)await Promise.resolve();const callbacks=frames.splice(0);callbacks.forEach(fn=>fn());};
const items = (start,count)=>Array.from({length:count},(_,i)=>({tmdbId:String(start+i),mediaType:'movie',title:`电影${start+i}`}));
const click = dataset => rootEvents.click({target:{closest:()=>({dataset,hasAttribute:attr=>!dataset.source && attr==='data-reset'})}});

(async()=>{
  assert.equal(requests.length,1);
  requests[0].resolve({items:items(1,20),hasMore:true});await flush();
  assert.equal(requests.length,1,'No automatic request while sentinel remains below viewport');
  sentinelTop=700;
  scrollEvents.scroll();scrollEvents.scroll();
  assert.equal(requests.length,2,'Concurrent scroll events must share one in-flight request');
  assert.equal(requests[1].payload.page,2);
  sentinelTop=1400;
  requests[1].resolve({items:[...items(1,1),...items(21,10)],hasMore:false});await flush();
  assert.match(element('.discover-count').textContent,/已加载 30 部/,'Appended cards are deduplicated');
  sentinelTop=700;scrollEvents.scroll();assert.equal(requests.length,2,'No requests after last page');
  click({});requests[2].resolve({items:items(1,20),hasMore:true});sentinelTop=1400;await flush();
  context.appState.activeView='overview';sentinelTop=700;scrollEvents.scroll();
  assert.equal(requests.length,3,'Hidden discovery page cannot prefetch');
  context.appState.activeView='discover';scrollEvents.scroll();
  requests[3].reject(new Error('网络不可达'));await flush();scrollEvents.scroll();
  assert.equal(requests.length,4,'Failed page must not retry endlessly on scroll');
  assert.match(element('.discover-notice').innerHTML,/网络不可达/);
  sentinelTop=1400;click({});click({source:'bangumi'});
  requests[5].resolve({items:[{bangumiId:'7',mediaType:'tv',title:'动画'}],hasMore:false});await flush();
  requests[4].resolve({items:items(80,20),hasMore:true});await flush();
  assert.match(element('.discover-grid').innerHTML,/动画/);
  assert.doesNotMatch(element('.discover-grid').innerHTML,/电影80/,'Stale response cannot overwrite the selected source');
  click({source:'bangumi_calendar'});requests[6].resolve({items:[],hasMore:false});await flush();
  element('input').value='流浪地球 2019';element('form').events.submit({preventDefault(){}});
  assert.equal(requests[7].url,'/api/discovery/search','Search must be independent of the recommendation source, including calendar');
  assert.equal(requests[7].payload.mediaType,'all');
  requests[7].resolve({items:items(200,1),provider:'moviepilot',note:'MoviePilot 作品搜索',hasMore:false});await flush();
  assert.match(element('.discover-scope-note').textContent,/MoviePilot 作品搜索/);
  rootEvents.change({target:{dataset:{filter:'searchType'},value:'tv',matches:()=>false}});
  assert.equal(requests[8].payload.mediaType,'tv');assert.equal(requests[8].url,'/api/discovery/search');
  requests[8].resolve({items:[],hasMore:false,provider:'moviepilot'});await flush();
  assert.match(element('.discover-empty').textContent,/暂无匹配/);
  element('form').events.submit({preventDefault(){}});requests[9].reject(new Error('搜索读取失败'));await flush();
  assert.match(element('.discover-notice').innerHTML,/搜索读取失败/);
  console.log('Discovery scroll: pagination, deduplication, concurrency, hidden-view and error guards passed');
})().catch(error=>{console.error(error);process.exitCode=1;});
