const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('runtime/script.js', 'utf8');
const block = source.slice(source.indexOf('function isDesktopSidebarAvailable()'), source.indexOf('function initEvents()'));

function setup() {
  const nodes = new Map(), events = {}, sidebarEvents = {}, classes = new Set();
  const node = () => ({attrs:{}, style:{}, hidden:false,
    setAttribute(k,v) { this.attrs[k] = v; }, removeAttribute(k) { delete this.attrs[k]; }});
  const arrow = node(), sidebar = node(), toggle = node();
  const nav = {addEventListener(k,fn) { events['nav:' + k] = fn; }};
  sidebar.attrs.inert = ''; sidebar.attrs['aria-hidden'] = 'true';
  sidebar.addEventListener = (k,fn) => { sidebarEvents[k] = fn; };
  sidebar.querySelector = () => nav; toggle.querySelector = () => arrow;
  for (const id of ['navbar-page-title','navbar-page-icon','navbar-page-context']) nodes.set(id, node());
  const state = {sidebarCollapsed:false}, stored = {};
  const context = {
    appState:state, elements:{primarySidebar:sidebar, sidebarToggleBtn:toggle},
    STORAGE_KEYS:{sidebarCollapsed:'pref'}, VIEW_META:{overview:{title:'仪表盘'}, discover:{title:'发现推荐'}},
    navigationIconMarkup:view => `<svg data-view="${view}"></svg>`,
    localStorage:{setItem(k,v) { stored[k] = v; }},
    window:{innerHeight:700, matchMedia:() => ({matches:context.desktop}), addEventListener(k,fn) { events['window:' + k] = fn; }},
    document:{
      body:{classList:{toggle(k,v) { if(v) classes.add(k); else classes.delete(k); }, contains:k => classes.has(k)},
        appendChild(el) { nodes.set(el.id,el); }},
      getElementById:id => nodes.get(id), createElement:node,
      addEventListener(k,fn) { events[k] = fn; }
    }, desktop:true
  };
  vm.createContext(context); vm.runInContext(block,context);
  return {context,state,stored,nodes,sidebar,toggle,arrow,classes,events,sidebarEvents};
}

test('collapsed rail keeps navigation interactive and exposes the expand action',()=>{
  const s = setup(); s.context.setSidebarCollapsed(true);
  assert(s.classes.has('sidebar-collapsed'));
  assert.equal(s.sidebar.attrs.inert,undefined); assert.equal(s.sidebar.attrs['aria-hidden'],undefined);
  assert.equal(s.toggle.attrs['aria-expanded'],'false'); assert.equal(s.toggle.attrs['aria-label'],'展开菜单');
  assert.equal(s.stored.pref,'1'); assert.equal(s.arrow.attrs.d,'m13 9 3 3-3 3');
  s.context.setSidebarCollapsed(false);
  assert(!s.classes.has('sidebar-collapsed')); assert.equal(s.stored.pref,'0');
  assert.equal(s.toggle.attrs['aria-label'],'收起菜单');
});

test('mobile layout suppresses desktop collapse without forgetting its preference',()=>{
  const s = setup(); s.context.setSidebarCollapsed(true); s.context.desktop = false;
  s.context.syncSidebarCollapseState(); assert(!s.classes.has('sidebar-collapsed')); assert(s.toggle.hidden);
  assert.equal(s.state.sidebarCollapsed,true); assert.equal(s.stored.pref,'1');
  s.context.desktop = true; s.context.syncSidebarCollapseState();
  assert(s.classes.has('sidebar-collapsed')); assert.equal(s.toggle.hidden,false);
});

test('header follows the active module and handles an empty selection',()=>{
  const s=setup(); s.context.syncNavbarPage('overview');
  assert.equal(s.nodes.get('navbar-page-title').textContent,'仪表盘');
  assert.equal(s.nodes.get('navbar-page-context').hidden,false);
  s.context.syncNavbarPage('discover');
  assert.equal(s.nodes.get('navbar-page-title').textContent,'发现推荐');
  assert.equal(s.nodes.get('navbar-page-context').hidden,true);
  s.context.syncNavbarPage(''); assert.equal(s.nodes.get('navbar-page-title').textContent,'VistaMirror');
});

test('hover and keyboard focus show Chinese tooltip outside the rail; scrolling and Escape dismiss it',()=>{
  const s=setup(); s.context.initSidebarRail(); const tooltip=s.nodes.get('sidebar-nav-tooltip');
  const button={getBoundingClientRect:()=>({right:70,top:670,height:40}), getAttribute:()=> '发现推荐', contains:()=>false};
  const event={target:{closest:()=>button}};
  s.sidebarEvents.pointerover(event); assert(tooltip.hidden);
  s.context.setSidebarCollapsed(true); s.sidebarEvents.pointerover(event);
  assert.equal(tooltip.textContent,'发现推荐'); assert.equal(tooltip.style.left,'84px');
  assert.equal(tooltip.style.top,'656px'); assert.equal(tooltip.hidden,false);
  s.events['nav:scroll'](); assert(tooltip.hidden);
  s.sidebarEvents.focusin(event); assert.equal(tooltip.hidden,false);
  s.events.keydown({key:'Escape'}); assert(tooltip.hidden);
  s.sidebarEvents.pointerover(event); s.context.setSidebarCollapsed(false); assert(tooltip.hidden);
});
