const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname, '../runtime/dashboard.js'), 'utf8');

function setup({reduced = false, rounded = false} = {}) {
  const frames = new Map(), observers = [], motionListeners = [];
  let time = 0, nextFrame = 1;
  const motion = {matches:reduced, addEventListener(type, handler) { motionListeners.push(handler); }};
  const tracks = Object.fromEntries(['db-resume', 'db-recent'].map(id => {
    const classes = new Set();
    const track = {
      scrollLeft:0, clientWidth:300, scrollWidth:900, listeners:{}, cards:[],
      parentElement:{classList:{toggle(name, on) { if (on) classes.add(name); else classes.delete(name); }}},
      classes, buttons:[{dataset:{direction:'-1'}}, {dataset:{direction:'1'}}],
      addEventListener(type, handler, options) { this.listeners[type] = {handler, options}; },
      scrollTo({left}) { this.scrollLeft = rounded ? Math.round(left) : left; },
      getBoundingClientRect() { return {left:50}; },
      querySelectorAll() { return this.cards; },
      querySelector() { return this.cards[0]; },
      focus() { this.focused = true; }
    };
    track.cards = Array.from({length:6}, (_, index) => ({
      offsetWidth:140,
      getBoundingClientRect() { return {left:50 + index * 152 - track.scrollLeft}; },
      focus(options) { track.focusedCard = index; track.focusOptions = options; },
      closest(selector) { return selector.startsWith('button') ? this : null; }
    }));
    return [id, track];
  }));
  class Observer {
    constructor(callback) { this.callback = callback; observers.push(this); }
    observe(track) { this.track = track; }
  }
  const scope = {$:id => tracks[id], getComputedStyle:() => ({columnGap:'12px'}),
    root:{querySelectorAll:selector => tracks[selector.match(/data-scroll="([^"]+)"/)[1]].buttons},
    matchMedia:() => motion, ResizeObserver:Observer, MutationObserver:Observer,
    requestAnimationFrame(callback) { const id = nextFrame++; frames.set(id, callback); return id; },
    cancelAnimationFrame(id) { frames.delete(id); }};
  vm.runInNewContext(source.slice(source.indexOf('  function setupMediaBrowsing()'), source.indexOf('  const inspectDay ='))+'\nthis.controllers = mediaBrowsing;', scope);
  const tick = () => { time += 16; const pending = [...frames.values()]; frames.clear(); pending.forEach(callback => callback(time)); };
  const finish = () => { for (let i = 0; frames.size && i < 80; i++) tick(); assert.equal(frames.size, 0, 'motion should settle'); };
  const fire = (track, type, values = {}) => {
    const event = {target:{closest:() => null}, deltaX:0, deltaY:0, deltaMode:0, prevented:false,
      preventDefault() { this.prevented = true; }, ...values};
    track.listeners[type].handler(event);
    return event;
  };
  return {tracks, fire, tick, finish, frames, controllers:scope.controllers,
    update:track => observers.filter(observer => observer.track === track).forEach(observer => observer.callback()),
    reduce() { motion.matches = true; motionListeners.forEach(callback => callback()); }};
}

test('vertical wheel browses both shelves and normalizes line/page units', () => {
  const {tracks, fire, tick, finish} = setup();
  for (const track of Object.values(tracks)) {
    assert.equal(track.listeners.wheel.options.passive, false);
    assert.equal(fire(track, 'wheel', {deltaY:60}).prevented, true);
    assert.equal(track.scrollLeft, 0, 'wheel should not jump immediately');
    tick(); assert(track.scrollLeft > 0 && track.scrollLeft < 60);
    finish();
    assert.equal(track.scrollLeft, 60);
    fire(track, 'wheel', {deltaY:2, deltaMode:1});
    finish();
    assert.equal(track.scrollLeft, 92);
    fire(track, 'wheel', {deltaY:1, deltaMode:2});
    finish();
    assert.equal(track.scrollLeft, 320, 'one large wheel event is limited to 1.5 cards');
  }
});

test('both populated shelves absorb repeated outward wheel events at either edge', () => {
  const {tracks, fire, finish} = setup();
  for (const track of Object.values(tracks)) {
    assert.equal(fire(track, 'wheel', {deltaY:-100}).prevented, true);
    track.scrollLeft = 590;
    fire(track, 'wheel', {deltaY:100});
    assert.equal(fire(track, 'wheel', {deltaY:100}).prevented, true);
    finish(); assert.equal(track.scrollLeft, 600);
    for (let i = 0; i < 4; i++) {
      assert.equal(fire(track, 'wheel', {deltaY:100}).prevented, true);
      assert.equal(track.scrollLeft, 600);
    }
    track.scrollWidth = track.clientWidth; track.scrollLeft = 0;
    assert.equal(fire(track, 'wheel', {deltaY:100}).prevented, true);
    assert.equal(fire(track, 'wheel', {deltaY:-100}).prevented, true);
    assert.equal(track.scrollLeft, 0);
  }
});

test('touchpad and Shift-wheel stay horizontal even at edges, while zoom stays native', () => {
  const {tracks, fire} = setup(), track = tracks['db-resume'];
  track.scrollLeft = 150;
  assert.equal(fire(track, 'wheel', {deltaX:50, deltaY:5}).prevented, true);
  assert.equal(track.scrollLeft, 200);
  assert.equal(fire(track, 'wheel', {deltaX:1, deltaY:50}).prevented, true);
  assert.equal(track.scrollLeft, 201);
  assert.equal(fire(track, 'wheel', {deltaY:50, shiftKey:true}).prevented, true);
  assert.equal(track.scrollLeft, 251);
  track.scrollLeft = 600;
  assert.equal(fire(track, 'wheel', {deltaX:50, deltaY:50}).prevented, true);
  assert.equal(track.scrollLeft, 600);
  for (const values of [{deltaY:50, ctrlKey:true}, {deltaY:50, metaKey:true}]) {
    assert.equal(fire(track, 'wheel', values).prevented, false);
    assert.equal(track.scrollLeft, 600);
  }
});

test('loading and empty shelves leave page scrolling available', () => {
  const {tracks, fire} = setup();
  for (const track of Object.values(tracks)) {
    track.cards = [];
    assert.equal(fire(track, 'wheel', {deltaY:100}).prevented, false);
    assert.equal(fire(track, 'wheel', {deltaX:30, deltaY:50}).prevented, false);
  }
});

test('rapid wheel events accumulate smoothly and reversing follows the visible position', () => {
  const {tracks, fire, tick, finish} = setup(), track = tracks['db-resume'];
  fire(track, 'wheel', {deltaY:60}); fire(track, 'wheel', {deltaY:60});
  finish(); assert.equal(track.scrollLeft, 120);
  fire(track, 'wheel', {deltaY:120}); tick();
  const visible = track.scrollLeft;
  fire(track, 'wheel', {deltaY:-40}); finish();
  assert.equal(track.scrollLeft, visible - 40, 'reverse must discard the old forward target');
});

test('touchpad gestures and pointer interaction cancel pending wheel motion', () => {
  const {tracks, fire, tick, finish} = setup(), track = tracks['db-resume'];
  for (const [type, values] of [['wheel',{deltaX:30, deltaY:5}], ['pointerdown',{}]]) {
    fire(track, 'wheel', {deltaY:100}); tick(); const visible = track.scrollLeft;
    fire(track, type, values); finish(); assert.equal(track.scrollLeft, visible + (values.deltaX || 0));
  }
});

test('reduced motion stays instant and switching the preference finishes pending motion', () => {
  const instant = setup({reduced:true}), track = instant.tracks['db-recent'];
  instant.fire(track, 'wheel', {deltaY:60}); assert.equal(track.scrollLeft, 60); assert.equal(instant.frames.size, 0);
  const smooth = setup(); smooth.fire(smooth.tracks['db-recent'], 'wheel', {deltaY:80}); smooth.tick(); smooth.reduce();
  assert.equal(smooth.tracks['db-recent'].scrollLeft, 80); assert.equal(smooth.frames.size, 0);
});

test('edge fades and arrow availability follow native scroll, resized tracks and replaced content', () => {
  const {tracks, fire, update} = setup(), track = tracks['db-recent'];
  assert.equal(track.buttons[0].disabled, true); assert.equal(track.buttons[1].disabled, false);
  assert.equal(track.classes.has('db-can-left'), false); assert.equal(track.classes.has('db-can-right'), true);
  track.scrollLeft = 300; fire(track, 'scroll');
  assert.equal(track.buttons[0].disabled, false); assert.equal(track.classes.has('db-can-left'), true);
  track.scrollLeft = 600; fire(track, 'scroll');
  assert.equal(track.buttons[1].disabled, true); assert.equal(track.classes.has('db-can-right'), false);
  track.scrollWidth = track.clientWidth; update(track);
  assert.equal(track.classes.has('db-can-scroll'), false); assert(track.buttons.every(button => button.disabled));
  track.scrollWidth = 900; track.scrollLeft = 0; update(track);
  assert.equal(track.buttons[1].disabled, false);
});

test('arrow controls share the motion target; mode/user reset cancels pending motion', () => {
  const {tracks, controllers, tick, finish} = setup(), track = tracks['db-recent'], browse = controllers.get('db-recent');
  browse.scrollBy(240); browse.scrollBy(240); finish(); assert.equal(track.scrollLeft, 480);
  browse.scrollBy(-240); tick(); browse.reset(); finish(); assert.equal(track.scrollLeft, 0);
});

test('animation settles even if the browser rounds scroll offsets to whole pixels', () => {
  const {tracks, fire, finish} = setup({rounded:true}), track = tracks['db-resume'];
  fire(track, 'wheel', {deltaY:100}); finish(); assert.equal(track.scrollLeft, 100);
});

test('keyboard supports repeated arrows and first/last without intercepting unrelated shortcuts', () => {
  const {tracks, fire} = setup(), track = tracks['db-recent'];
  fire(track, 'keydown', {key:'ArrowRight'});
  fire(track, 'keydown', {key:'ArrowRight', repeat:true});
  assert.equal(track.scrollLeft, 304);
  fire(track, 'keydown', {key:'End'});
  assert.equal(track.scrollLeft, 600);
  fire(track, 'keydown', {key:'Home'});
  assert.equal(track.scrollLeft, 0);
  for (const values of [{key:'ArrowRight', ctrlKey:true}, {key:'ArrowDown'}, {key:'Enter'}]) {
    assert.equal(fire(track, 'keydown', values).prevented, false);
  }
});

test('arrows move card focus into view so Enter still opens the selected film; new cards remain navigable', () => {
  const {tracks, fire, tick, finish} = setup(), track = tracks['db-resume'];
  fire(track, 'keydown', {key:'ArrowRight', target:track.cards[1]});
  assert.equal(track.focusedCard, 2);
  assert.equal(track.focusOptions.preventScroll, true);
  assert.equal(track.scrollLeft, 144);
  fire(track, 'keydown', {key:'End', target:track.cards[2]});
  assert.equal(track.focusedCard, 5);
  fire(track, 'keydown', {key:'Home', target:track.cards[5]});
  assert.equal(track.focusedCard, 0);
  assert.equal(track.scrollLeft, 0);
  fire(track, 'wheel', {deltaY:100}); tick();
  fire(track, 'keydown', {key:'ArrowLeft', target:track.cards[1]}); finish();
  assert.equal(track.focusedCard, 0); assert.equal(track.scrollLeft, 0);
  track.cards = [];
  assert.equal(fire(track, 'keydown', {key:'ArrowRight'}).prevented, false);
  fire(track, 'pointerdown');
  assert.equal(track.focused, true);
  track.focused = false;
  fire(track, 'pointerdown', {target:{closest:() => ({})}});
  assert.equal(track.focused, false);
});
