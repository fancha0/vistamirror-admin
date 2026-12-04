import { clamp, createMotionRuntime, lerp, snap, spring } from './motion-runtime.js';

const svg = (content) => `<svg viewBox="0 0 38 38" width="38" height="38" aria-hidden="true" focusable="false">${content}</svg>`;
const strokes = (path) => svg(`<path d="${path}" fill="none" stroke="currentColor" stroke-width="2.8" stroke-linecap="round" stroke-linejoin="round"/>`);
const icons = {
  online: svg('<path fill="currentColor" d="M19 5C10.7 5 4 10.5 4 17.4c0 3.2 1.5 6.2 4 8.4L6.3 32l7-3.2c1.8.6 3.7.9 5.7.9 8.3 0 15-5.5 15-12.3S27.3 5 19 5Z"/>'),
  focus: svg('<g fill="none" stroke="currentColor" stroke-width="2.3"><circle cx="19" cy="19" r="14"/><circle cx="19" cy="19" r="9"/><circle cx="19" cy="19" r="4"/></g>'),
  dnd: strokes('M8 8 30 30M13 9a9 9 0 0 1 15 7v3c0 3.4.8 6 2.5 8M23 28H8c1.7-1.7 2.5-5.6 2.5-9v-3M16 32a3.5 3.5 0 0 0 6 0'),
  start: svg('<path d="M12 7v24l19-12Z" fill="currentColor" stroke="currentColor" stroke-width="2" stroke-linejoin="round"/>'),
  restart: strokes('M31 10v9h-9M31 19a12 12 0 1 0-3.4 8.4'),
  update: strokes('M19 6v17m-7-7 7 7 7-7M8 24v6h22v-6'),
  stop: svg('<rect x="8" y="8" width="22" height="22" rx="3.5" fill="currentColor"/>'),
};

const statuses = [
  { id: 'online', label: 'Online', icon: 'online' },
  { id: 'focus', label: 'Focus', icon: 'focus' },
  { id: 'dnd', label: 'Do Not Disturb', icon: 'dnd' },
];
const colors = ['#22d44a', '#f7c508', '#f26f14'];

const portrait = `<svg viewBox="0 0 180 180" role="img" aria-label="Illustration of a smiling man among garden leaves" xmlns="http://www.w3.org/2000/svg">
  <defs>
    <linearGradient id="garden" x2=".86" y2="1" gradientUnits="objectBoundingBox"><stop stop-color="#fbf5cd"/><stop offset=".5" stop-color="#dbe9ad"/><stop offset="1" stop-color="#8ebf8b"/></linearGradient>
    <linearGradient id="leaf" x2="1" y2="1"><stop stop-color="#8fc374"/><stop offset="1" stop-color="#428353"/></linearGradient>
    <linearGradient id="skin" x2="1" y2="1"><stop stop-color="#f8cfad"/><stop offset=".58" stop-color="#efb389"/><stop offset="1" stop-color="#d98566"/></linearGradient>
    <linearGradient id="hair" x2=".96" y2="1"><stop stop-color="#9a6745"/><stop offset=".65" stop-color="#623f2e"/><stop offset="1" stop-color="#4a3026"/></linearGradient>
    <linearGradient id="shirt" x2=".8" y2="1"><stop stop-color="#343b39"/><stop offset=".65" stop-color="#232b2b"/><stop offset="1" stop-color="#141d20"/></linearGradient>
    <radialGradient id="sun"><stop stop-color="#fff7d4" stop-opacity=".86"/><stop offset="1" stop-color="#fff7d4" stop-opacity="0"/></radialGradient>
  </defs>
  <path fill="url(#garden)" d="M0 0h180v180H0z"/>
  <ellipse cx="124" cy="34" rx="93" ry="77" fill="url(#sun)"/>
  <g fill="#a4c180" opacity=".47">
    <path d="M32 139C24 104 14 98 0 100V30c11 18 16 38 17 67 10-13 14-33 7-59 20 9 26 35 4 69 12-8 21-22 22-39 14 20 5 41-18 71Z"/>
    <path d="M138 153c2-37-6-53-14-66 5-19 7-41 0-60 22 11 26 29 16 61 14-8 27-31 24-52 20 18 15 45-15 70l31-15v48Z"/>
    <path d="M44 64C41 41 49 25 63 18c0 22-6 38-19 46ZM143 72c-3-20 4-39 15-48 6 21 0 38-15 48Z"/>
  </g>
  <g fill="url(#leaf)">
    <path d="M36 153C12 142 5 118 0 95c18 10 30 26 36 58Z"/><path d="M25 145C17 121 30 87 42 81c6 19 2 42-17 64Z"/>
    <path d="M38 158C27 139 32 120 54 105c5 18-1 39-16 53Z"/><path d="M7 160C3 143 8 133 22 120c4 17-3 30-15 40Z"/>
    <path d="M154 158c-1-30 9-47 26-58v32c-8 12-15 20-26 26Z"/><path d="M154 139c-19-13-23-32-19-47 16 13 25 28 19 47Z"/>
    <path d="M165 118c-1-30 7-43 15-49v35c-4 6-9 10-15 14Z"/><path d="M148 163c-20-8-25-21-28-39 22 8 30 23 28 39Z"/>
  </g>
  <g fill="none" stroke="#5b935b" stroke-width="1.15" opacity=".58"><path d="M9 111c12 17 21 39 24 56M38 90c-9 20-12 40-12 60m125 21c12-32 21-49 28-58m-26 29-15-40"/><path d="M36 72c1 18 3 33 9 49m114-53c-8 14-13 29-12 43"/></g>
  <g fill="#f8dce0"><path d="M26 87c-5-6-12-1-7 4-6 5 1 10 6 4 4 7 11 1 6-3 6-4 1-10-5-5Z"/><path d="M151 75c-2-6-8-5-7 1-5-1-7 6-1 7 1 6 9 5 9-1 6 0 5-7-1-7Z"/><path d="M14 126c-3-4-8-2-6 2-6 3-1 7 3 5 3 5 9 2 6-3 5-4 0-8-3-4Z"/><path d="M170 139c-3-6-9-3-7 2-6 1-4 8 1 8 2 6 10 4 9-2 6-2 2-8-3-8Z"/></g>
  <g fill="#e7ad8b"><circle cx="25" cy="92" r="1.9"/><circle cx="148" cy="80" r="1.7"/><circle cx="13" cy="130" r="1.5"/><circle cx="167" cy="144" r="2"/></g>
  <path d="M15 180c4-23 15-36 37-45l24-10h29c13 5 34 12 43 20 10 8 16 19 19 35Z" fill="url(#shirt)"/>
  <path d="M70 129c4-8 6-14 7-25l28-2c1 11 2 20 6 27-1 11-9 18-20 18-10 0-17-5-21-18Z" fill="url(#skin)"/>
  <path d="M74 120c8 9 24 13 34 3l-3-21-28 2Z" fill="#ad654e" opacity=".43"/>
  <path d="M61 135c7-5 9-8 11-9 4 11 12 17 19 17 9 0 17-6 20-17l12 6c-5 13-16 21-32 21-15 0-25-8-30-18Z" fill="#191f22"/>
  <path d="M30 179c1-11 8-22 17-28m103 28c-1-11-7-19-14-25m-57 26 1-21m22 21-1-20" fill="none" stroke="#68736c" stroke-opacity=".33" stroke-width="1.5"/>
  <path d="M62 67C55 53 61 36 75 29c13-8 29-6 39 4 5 4 9 13 8 20l-2 30-59 2Z" fill="url(#hair)"/>
  <path d="M65 70c-10-5-14 5-10 16 1 5 5 8 10 8h50c5 0 9-5 10-12 1-9-4-14-10-10Z" fill="url(#skin)"/>
  <path d="M61 79c-2-5-5-5-5-1 0 5 3 9 5 10m57-9c4-4 6-2 4 3-1 3-2 5-4 6" fill="none" stroke="#b96e55" stroke-width="1.5" stroke-linecap="round"/>
  <path d="M66 58c5-3 9-8 13-13 13 5 22 8 34 3l5 14-1 26c-1 15-8 27-17 33-7 5-16 5-24-1-9-7-15-20-15-34l2-21Z" fill="url(#skin)"/>
  <path d="M62 88c3 7 7 10 13 10 4-3 9-6 15-6 6 0 10 3 15 6 5-1 10-5 12-11l-1 11c-2 12-10 27-25 28-12 0-22-11-26-22-1-3-3-12-3-16Z" fill="url(#hair)"/>
  <path d="M79 103c5-3 8-3 11-3 5 0 8 0 12 2-3 7-8 10-13 10s-8-3-10-9Z" fill="#7b403c"/>
  <path d="M80 103c8 2 14 2 21-1-1 4-6 6-11 6-4 0-9-2-10-5Z" fill="#fff0df"/>
  <path d="M64 69c2-9 5-13 14-21 12 7 25 8 41 0-4-15-15-24-31-25-18-1-32 10-33 23 0 7 4 15 9 23Z" fill="url(#hair)"/>
  <g fill="none" stroke-linecap="round"><path d="M62 46c5-9 14-14 25-15 9-1 16 1 23 6M65 51c7-10 16-14 25-15m-6 7c8 4 18 4 27-1" stroke="#c08659" stroke-opacity=".54" stroke-width="1.9"/><path d="M66 57c4-4 8-8 12-11m16 2c8 1 16 1 21-3" stroke="#492b23" stroke-opacity=".53" stroke-width="1.7"/></g>
  <path d="M69 70c4-2 9-3 14-1m13 0c5-2 10-2 14 0" fill="none" stroke="#6f4734" stroke-width="2.3" stroke-linecap="round"/>
  <path d="M69 78c3-3 7-4 11-1m18 0c4-3 8-3 11 0" fill="none" stroke="#684338" stroke-width="1.35" stroke-linecap="round"/>
  <g fill="#49342d"><ellipse cx="75" cy="78" rx="1.8" ry="2.3"/><ellipse cx="104" cy="77" rx="1.8" ry="2.3"/></g>
  <g fill="#fff1df"><circle cx="75.6" cy="77.2" r=".67"/><circle cx="104.6" cy="76.2" r=".67"/></g>
  <path d="M89 76c-1 5-4 9-4 13 2 2 6 2 9 0" fill="none" stroke="#c88062" stroke-width="1.45" stroke-linecap="round"/>
  <path d="M68 85c5-2 10 0 13 2m20 0c4-3 8-3 12-2" fill="none" stroke="#df8d79" stroke-width="3" opacity=".66" stroke-linecap="round"/>
  <path d="M78 112c3 3 8 5 13 5m-16-5-4-5m30 7 8-9" fill="none" stroke="#c08868" stroke-width="1.05" opacity=".55" stroke-linecap="round"/>
</svg>`;

const styles = `
  :host{display:block;min-width:0;color-scheme:light}
  *,*::before,*::after{box-sizing:border-box}
  .scene{position:relative;width:100%;max-width:720px;height:540px;margin-inline:auto;isolation:isolate;background:#f5f5f5;font-family:Inter,-apple-system,BlinkMacSystemFont,"SF Pro Text","Helvetica Neue",sans-serif;-webkit-font-smoothing:antialiased}
  .cluster{position:absolute;width:180px;height:180px;left:calc(50% - 90px);top:calc(50% - 90px);transform-origin:center;}
  .avatar{display:block;width:180px;height:180px;overflow:hidden;border-radius:50%;background:#e6ebe3;box-shadow:0 18px 38px #00000017,0 4px 12px #0000000a}
  .avatar svg{display:block;width:100%;height:100%}
  .anchor{position:absolute;left:114px;top:-6px;z-index:20;width:72px;height:72px;pointer-events:none}
  .shell,.trigger{position:absolute;inset:0;border-radius:999px}
  .shell{background:#ffffff80;backdrop-filter:blur(14px) saturate(160%);-webkit-backdrop-filter:blur(14px) saturate(160%);box-shadow:inset 0 1.5px 1px #ffffffeb,inset 0 -1.5px 2px #ffffff8c,0 6px 20px rgba(0,0,0,.045)}
  .shell::before,.tooltip::before{content:"";position:absolute;inset:0;pointer-events:none;border-radius:inherit;padding:1.35px;background:linear-gradient(90deg,rgba(110,116,124,.48),rgba(235,238,242,.78) 18%,rgba(255,255,255,.94) 50%,rgba(235,238,242,.78) 82%,rgba(110,116,124,.48));-webkit-mask:linear-gradient(#fff 0 0) content-box,linear-gradient(#fff 0 0);mask:linear-gradient(#fff 0 0) content-box,linear-gradient(#fff 0 0);-webkit-mask-composite:xor;mask-composite:exclude}
  button{appearance:none;border:0;padding:0;color:inherit;font:inherit;touch-action:manipulation;-webkit-tap-highlight-color:transparent}
  button:focus-visible{outline:2.5px solid #33383d;outline-offset:3px}
  .trigger{z-index:6;pointer-events:auto;background:transparent;cursor:pointer}
  .anchor[data-open=true] .trigger{visibility:hidden;pointer-events:none}
  .trigger:disabled{cursor:default}
  .choices{position:absolute;inset:0;pointer-events:none}
  .option{position:absolute;left:0;top:0;width:76px;height:76px;border-radius:50%;display:grid;place-items:center;color:#fff;background:var(--dot);pointer-events:none;overflow:hidden}
  .anchor[data-open=true] .option{pointer-events:auto;cursor:pointer}
  .anchor[data-open=true] .option:disabled{cursor:default}
  .option .icon{display:grid;place-items:center;pointer-events:none}
  .sweep{position:absolute;inset:-50%;border-radius:inherit;opacity:0;pointer-events:none;background:linear-gradient(130deg,transparent 24%,#ffffffb8 50%,transparent 76%)}
  .sweep.is-playing{animation:skim 640ms linear both}
  @keyframes skim{0%{transform:translate(-105%,-105%);opacity:0}18%,82%{opacity:1}100%{transform:translate(105%,105%);opacity:0}}
  .tooltip,.measure{font:500 16.5px/1 Inter,-apple-system,BlinkMacSystemFont,"SF Pro Text","Helvetica Neue",sans-serif;letter-spacing:-.02em;white-space:nowrap}
  .tooltip{position:absolute;bottom:calc(100% + 14px);left:0;z-index:8;display:grid;place-items:center;height:44px;border-radius:999px;color:#1c1c1e;background:#ffffffe0;backdrop-filter:blur(18px) saturate(165%);-webkit-backdrop-filter:blur(18px) saturate(165%);box-shadow:inset 0 1px #fffffff5,0 0 0 1px #00000013,0 6px 18px #0000000e;pointer-events:none;overflow:hidden}
  .tooltip::before{padding:1.25px;background:linear-gradient(90deg,rgba(120,126,134,.42),#ffffffeb 22%,#ffffffeb 78%,rgba(120,126,134,.42))}
  .tooltip span{position:absolute;max-width:100%;padding-inline:20px;text-align:center;transition:opacity 220ms cubic-bezier(.22,1,.36,1),filter 220ms cubic-bezier(.22,1,.36,1),transform 240ms cubic-bezier(.22,1,.36,1)}
  .tooltip .faded{opacity:0;filter:blur(4px);transform:scale(.92)}
  .measure{position:absolute;left:0;top:0;width:max-content;padding-inline:22px;visibility:hidden;pointer-events:none}
  .scene[data-reduced=true] .tooltip span{transition:none}
  .scene[data-compact]{pointer-events:none;background:transparent;margin:0;width:24px;height:24px}
  .scene[data-compact] .cluster{width:24px;height:24px;left:0;top:0}
  .scene[data-compact] .anchor{left:0;top:0;height:24px;width:24px}
  .scene[data-compact] .shell{background:#ffffffdd}
  .scene[data-compact] .option{width:44px;height:44px;border-radius:0;background:transparent;overflow:visible}
  .scene[data-compact] .option-face{position:relative;display:grid;place-items:center;width:30px;height:30px;border-radius:50%;background:var(--dot);overflow:hidden;pointer-events:none}
  .scene[data-compact] .option svg{width:16px;height:16px}
  .scene[data-compact] .option:focus-visible{outline:none}
  .scene[data-compact] .option:focus-visible .option-face{outline:2.5px solid #33383d;outline-offset:2px}
  .scene[data-compact] .option[aria-disabled=true]{cursor:default}
  .scene[data-compact] .anchor:not([data-hit-ready=true]) .option{pointer-events:none}
  .scene[data-compact] .tooltip,.scene[data-compact] .measure{font-size:13px;line-height:1.25}
  .scene[data-compact] .tooltip{height:36px;bottom:calc(100% + 8px);border-radius:16px}
  .scene[data-compact] .tooltip[data-long=true]{height:56px}
  .scene[data-compact] .tooltip[data-below=true]{bottom:auto;top:calc(100% + 8px)}
  .scene[data-compact] .tooltip span{padding-inline:8px;white-space:normal;overflow-wrap:anywhere}
  .scene[data-compact] .measure{padding-inline:12px}
`;

function makeScene(host, compact) {
  const doc = host.ownerDocument;
  const mount = doc.createElement('div');
  const root = mount.attachShadow({ mode: 'open' });
  const picture = '<span class="icon" aria-hidden="true"></span><span class="sweep" aria-hidden="true"></span>';
  const button = `<button type="button" class="option">${compact ? `<span class="option-face">${picture}</span>` : picture}</button>`;
  root.innerHTML = `<style>${styles}</style><div class="scene"${compact ? ' data-compact' : ''}>
    <div class="cluster">${compact ? '' : `<div class="avatar">${portrait}</div>`}<div class="anchor">
      <div class="shell" aria-hidden="true"></div>
      ${compact ? '' : '<button type="button" class="trigger" aria-controls="picker-options"></button>'}
      <div class="choices" id="picker-options" role="group">
        ${button.repeat(colors.length)}
      </div>
      <div class="tooltip" aria-hidden="true"></div>
      <span class="measure" aria-hidden="true"></span>
    </div></div>
  </div>`;
  host.append(mount);
  return { mount, root };
}

function onFontsReady(fonts, callback) {
  let notify = callback;
  fonts?.ready.then(() => {
    const run = notify;
    notify = null;
    run?.();
  });
  return () => { notify = null; };
}

export function createStatusPicker(host, initial = {}) {
  const doc = host.ownerDocument;
  const win = doc.defaultView;
  const compact = Boolean(initial.compact);
  const size = compact ? { closed: 24, width: 144, height: 40, dot: 30, inner: 14, left: 4, step: 46, top: -2 }
    : { closed: 72, width: 266, height: 94, dot: 76, inner: 48, left: 9, step: 86, top: 9 };
  const hitSize = compact ? 44 : size.dot;
  const { mount, root } = makeScene(host, compact);
  const find = (selector) => root.querySelector(selector);
  const scene = find('.scene'), cluster = find('.cluster'), avatar = find('.avatar'), anchor = find('.anchor');
  const shell = find('.shell'), trigger = find('.trigger'), choices = find('.choices');
  const tooltip = find('.tooltip'), measure = find('.measure');
  const buttons = Array.from(root.querySelectorAll('.option'));
  const faces = buttons.map(button => compact ? button.querySelector('.option-face') : button);
  const pictograms = faces.map(face => face.firstElementChild);
  const sweeps = faces.map(face => face.lastElementChild);
  const listeners = new win.AbortController();
  const preference = win.matchMedia('(prefers-reduced-motion: reduce)');
  const progress = spring(0, 320, 24), glassPress = spring(1, 420, 24);
  const presses = buttons.map(() => spring(1, 460, 24));
  const hint = { opacity: spring(0, 320, 28), y: spring(8, 320, 26), x: spring(133, 340, 26), width: spring(88, 340, 26) };
  const motion = createMotionRuntime(win, [progress, glassPress, ...presses, ...Object.values(hint)], paint);
  const removals = new Map();
  let options = {}, rows = statuses, current = -1, activeIndex = 0;
  let opened = false, reduced = false, destroyed = false;
  let stageWidth = 720, hovered = -1, focused = -1, pressing = -1;
  let hintText = '', hintIndex = -1, textNode = null;
  let shineStart = 0, shineEnd = 0, shineDone;

  function paint() {
    const p = progress.value;
    const amount = clamp(p);
    if (compact) anchor.dataset.hitReady = String(size.step * amount >= hitSize);
    const width = Math.max(size.closed * .92, lerp(size.closed, size.width, p));
    const height = Math.max(size.closed * .92, lerp(size.closed, size.height, p));
    const collapseX = compact && options.expandLeft ? width - size.closed : 0;
    if (compact) {
      anchor.style.transform = `translate(${-collapseX}px,${(size.closed - height) / 2}px)`;
    } else {
      const r = clamp((stageWidth - 36) / 440, .1, 1);
      const inset = Math.min(0, stageWidth / 2 - 18 - 235 * r);
      cluster.style.transform = `translate(${inset - 74 * p * r}px,${14 * p * r}px) scale(${r})`;
      avatar.style.transform = `scale(${1 + .203 * p})`;
      anchor.style.transform = `translate(${8 * p}px,${-36 * p}px)`;
    }
    anchor.style.width = `${width}px`;
    anchor.style.height = `${height}px`;
    shell.style.transform = `scale(${1 + (glassPress.value - 1) * (1 - amount)})`;
    const blur = Math.min(Math.abs(progress.velocity) * .85, 4.8);
    const fade = Math.min(Math.abs(progress.velocity) * .032, .18);
    const icon = clamp((amount - .25) / .65);
    buttons.forEach((button, index) => {
      const selected = current === index || ((compact || !opened) && current < 0 && index === 0);
      const opacity = selected ? 1 : clamp((amount - .04) * 1.45);
      const scale = Math.max(.2, lerp(size.inner / size.dot, 1, p) * (1 + (presses[index].value - 1) * amount));
      const closed = (size.closed - hitSize) / 2;
      const position = `translate(${lerp(closed + collapseX, size.left + size.step * index, p)}px,${lerp(closed, size.top, p)}px)`;
      button.style.zIndex = selected ? 3 : 2;
      button.style.transform = compact ? position : `${position} scale(${scale})`;
      if (compact) faces[index].style.transform = `scale(${scale})`;
      button.style.opacity = clamp(opacity - fade) * (rows[index].disabled && (opened || amount > .01) ? .47 : 1);
      button.style.filter = blur ? `blur(${blur}px)` : '';
      let color = colors[index];
      if (amount < .2) {
        if (compact) color = options.closedColor || '#8490a1';
        else if (current < 0 && index === 0) color = '#92a0a9';
      }
      button.style.setProperty('--dot', color);
      pictograms[index].style.opacity = icon;
      pictograms[index].style.transform = `scale(${.55 + .45 * icon})`;
    });
    const opacity = clamp(hint.opacity.value);
    tooltip.style.opacity = opacity;
    tooltip.style.width = `${Math.max(0, hint.width.value)}px`;
    tooltip.style.transform = `translate(${hint.x.value - hint.width.value / 2}px,${hint.y.value}px)`;
    tooltip.style.filter = `blur(${(1 - opacity) * 4}px)`;
  }

  function hintLabel(index) {
    const row = rows[index];
    return compact && row.disabled && row.reason ? `${row.label} · ${row.reason}` : row.label;
  }

  function targetHint(index) {
    const label = hintLabel(index);
    measure.textContent = label;
    const width = clamp(Math.ceil(measure.offsetWidth) + 10, compact ? 62 : rows[index].id === 'dnd' ? 164 : 88, size.width - 6);
    const center = clamp((size.left + hitSize / 2 + size.step * index) * .65 + size.width / 2 * .35, width / 2 + 2, size.width - width / 2 - 2);
    return { width, center };
  }

  function clearOldText() {
    for (const [node, timer] of removals) {
      win.clearTimeout(timer);
      node.remove();
    }
    removals.clear();
  }

  function showHint(index, remeasure = false) {
    if (index < 0 || !opened) {
      hintIndex = -1;
      hint.opacity.target = 0;
      hint.y.target = 8;
      motion.schedule();
      return;
    }
    hintIndex = index;
    const label = hintLabel(index);
    if (compact) tooltip.dataset.long = String(Boolean(rows[index].disabled && rows[index].reason));
    const { width, center } = targetHint(index);
    if (hint.opacity.value <= .002) {
      snap(hint.width, width);
      snap(hint.x, center);
    }
    hint.width.target = width;
    hint.x.target = center;
    hint.opacity.target = 1;
    hint.y.target = 0;
    if (!remeasure && hintText !== label) {
      const old = textNode;
      if (old) {
        if (reduced) old.remove();
        else {
          old.classList.add('faded');
          const timer = win.setTimeout(() => { old.remove(); removals.delete(old); }, 250);
          removals.set(old, timer);
        }
      }
      textNode = doc.createElement('span');
      textNode.textContent = hintText = label;
      if (!reduced) textNode.classList.add('faded');
      tooltip.append(textNode);
      // Flush the entering state so it can transition on the same frame as the shell.
      if (!reduced) { textNode.getBoundingClientRect(); textNode.classList.remove('faded'); }
    }
    motion.schedule();
  }

  function interaction() {
    const index = hovered >= 0 ? hovered : focused;
    presses.forEach((press, idx) => {
      press.target = pressing === idx ? .94 : (hovered === idx || focused === idx) && !rows[idx].disabled ? 1.07 : 1;
    });
    showHint(index);
  }

  function available(index) { return index >= 0 && index < rows.length && !rows[index].disabled; }
  function firstAvailable() { return rows.findIndex((_, index) => available(index)); }
  function navigable(index) { return compact ? index >= 0 && index < rows.length : available(index); }

  function accessibility() {
    anchor.dataset.open = String(opened);
    choices.setAttribute('aria-label', options.actions ? '容器操作' : 'Status');
    choices.setAttribute('aria-hidden', String(!opened));
    if (trigger) {
      trigger.disabled = Boolean(options.disabled) && !options.keepTriggerFocus;
      trigger.tabIndex = opened || trigger.disabled ? -1 : 0;
      trigger.setAttribute('aria-disabled', String(Boolean(options.disabled)));
      trigger.setAttribute('aria-expanded', String(opened));
      trigger.setAttribute('aria-label', options.actions ? '展开容器操作' : `Change status: ${rows[current]?.label || 'Online'}`);
    }
    buttons.forEach((button, idx) => {
      const row = rows[idx];
      button.disabled = (!compact && Boolean(row.disabled)) || !opened;
      button.tabIndex = opened && idx === activeIndex && !button.disabled ? 0 : -1;
      button.setAttribute('aria-disabled', String(Boolean(row.disabled)));
      button.setAttribute('aria-label', row.ariaLabel || (options.actions ? hintLabel(idx) : `Set status to ${row.label}`));
      if (options.actions) button.removeAttribute('aria-pressed');
      else button.setAttribute('aria-pressed', String(idx === current));
      const icon = row.icon || statuses[idx].icon;
      if (pictograms[idx].dataset.icon !== icon) {
        pictograms[idx].innerHTML = icons[icon] || '';
        pictograms[idx].dataset.icon = icon;
      }
    });
  }

  function cancelShine(notify = true) {
    win.clearTimeout(shineStart);
    win.clearTimeout(shineEnd);
    shineStart = shineEnd = 0;
    sweeps.forEach(node => node.classList.remove('is-playing'));
    const done = shineDone;
    shineDone = null;
    if (notify) done?.();
  }

  function shine(index, done) {
    cancelShine();
    if (reduced) { done?.(); return; }
    shineDone = done;
    shineStart = win.setTimeout(() => {
      shineStart = 0;
      sweeps[index].classList.add('is-playing');
      shineEnd = win.setTimeout(cancelShine, 640);
    }, 180);
  }

  function setOpen(value, focus = false) {
    if (value === opened || (value && (options.disabled || (!compact && firstAvailable() < 0)))) return;
    opened = value;
    progress.target = opened ? 1 : 0;
    if (opened) {
      cancelShine();
      activeIndex = available(current) ? current : Math.max(0, firstAvailable());
    } else {
      hovered = focused = pressing = -1;
      glassPress.target = 1;
    }
    accessibility();
    if (focus) (opened ? buttons[activeIndex] : trigger)?.focus({ preventScroll: true });
    options.onOpenChange?.(opened, focus);
    interaction();
  }

  function select(index) {
    if (!opened || options.disabled || !available(index)) return;
    const changed = index !== current;
    const row = rows[index];
    current = index;
    setOpen(false, true);
    if (options.actions) {
      options.onAction?.(row.id);
      if (!destroyed) shine(index, () => options.onActionMotionEnd?.(row.id));
    } else {
      shine(index);
      if (changed) options.onStatusChange?.(row.id);
    }
  }

  function listen(target, type, fn) { target?.addEventListener(type, fn, { signal: listeners.signal }); }
  listen(trigger, 'pointerenter', event => {
    if (event.pointerType === 'touch' || options.disabled) return;
    glassPress.target = 1.06;
    motion.schedule();
  });
  listen(trigger, 'pointerleave', () => { glassPress.target = 1; motion.schedule(); });
  listen(trigger, 'pointerdown', () => { if (!options.disabled) { glassPress.target = .94; motion.schedule(); } });
  listen(trigger, 'pointerup', () => { glassPress.target = 1; motion.schedule(); });
  listen(trigger, 'pointercancel', () => { glassPress.target = 1; motion.schedule(); });
  listen(trigger, 'click', event => {
    setOpen(true, event.detail === 0);
    // A pointer-opened trigger becomes hidden, so move keyboard entry to the options.
    if (opened && event.detail !== 0) buttons[activeIndex]?.focus({ preventScroll: true });
  });

  buttons.forEach((button, index) => {
    listen(button, 'pointerenter', event => { if (event.pointerType !== 'touch') { hovered = index; interaction(); } });
    listen(button, 'pointerleave', () => { if (hovered === index) hovered = -1; pressing = -1; interaction(); });
    listen(button, 'pointerdown', () => { pressing = index; interaction(); });
    listen(button, 'pointerup', () => { pressing = -1; presses[index].target = 1; motion.schedule(); });
    listen(button, 'pointercancel', () => { pressing = -1; interaction(); });
    listen(button, 'focus', () => { focused = activeIndex = index; accessibility(); interaction(); });
    listen(button, 'blur', () => { if (focused === index) focused = -1; interaction(); });
    listen(button, 'click', event => {
      if (compact && event.detail > 0 && (anchor.dataset.hitReady !== 'true' || event.detail > 1)) return;
      select(index);
    });
  });

  listen(scene, 'pointerdown', event => { if (!anchor.contains(event.target)) setOpen(false); });
  listen(scene, 'focusout', event => {
    if (opened && event.relatedTarget && !anchor.contains(event.relatedTarget)) setOpen(false);
    else if (opened && !event.relatedTarget) win.queueMicrotask(() => {
      if (!destroyed && opened && !anchor.contains(root.activeElement)) setOpen(false);
    });
  });
  listen(scene, 'keydown', event => {
    if (!opened) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      event.stopPropagation();
      setOpen(false, true);
      return;
    }
    if (compact && event.key === 'Tab') { setOpen(false, true); return; }
    const direction = { ArrowLeft: -1, ArrowUp: -1, ArrowRight: 1, ArrowDown: 1 }[event.key];
    if (!direction && event.key !== 'Home' && event.key !== 'End') return;
    event.preventDefault();
    const enabled = rows.map((_, index) => index).filter(navigable);
    const position = enabled.indexOf(activeIndex);
    const next = event.key === 'Home' ? enabled[0] : event.key === 'End' ? enabled.at(-1)
      : enabled[(position + direction + enabled.length) % enabled.length];
    buttons[next]?.focus({ preventScroll: true });
  });

  function motionPreference() {
    const next = options.reducedMotion ?? preference.matches;
    if (next === reduced && scene.dataset.reduced !== undefined) return;
    reduced = next;
    scene.dataset.reduced = String(reduced);
    if (reduced) { cancelShine(); clearOldText(); }
    motion.setReduced(reduced);
  }
  listen(preference, 'change', motionPreference);
  const observer = new win.ResizeObserver(() => {
    stageWidth = scene.clientWidth;
    motion.schedule();
  });
  observer.observe(scene);
  stageWidth = scene.clientWidth;
  const clearFontCallback = onFontsReady(doc.fonts, () => { if (hintIndex >= 0) showHint(hintIndex, true); });

  function update(next = {}) {
    if (destroyed) return;
    const actionMode = Boolean(options.actions);
    options = { ...options, ...next };
    rows = options.actions?.length === 3 ? options.actions : statuses;
    if (!options.actions && (current < 0 || Object.hasOwn(next, 'status') || actionMode)) {
      const index = statuses.findIndex(row => row.id === (options.status ?? 'online'));
      if (current !== index) cancelShine();
      current = Math.max(0, index);
    } else if (options.actions && (!actionMode || next.resetSelection)) {
      cancelShine(false);
      current = -1;
    }
    if (!navigable(activeIndex)) activeIndex = firstAvailable();
    const height = options.height ?? 540;
    if (compact) tooltip.dataset.below = String(Boolean(options.tooltipBelow));
    else scene.style.height = typeof height === 'number' ? `${height}px` : height;
    accessibility();
    if (options.disabled || (!compact && firstAvailable() < 0)) setOpen(false);
    else if (Object.hasOwn(next, 'open')) setOpen(Boolean(next.open), Boolean(trigger && root.activeElement === trigger));
    if (hintIndex >= 0) showHint(hintIndex);
    motionPreference();
    motion.schedule();
  }

  update(initial);
  // Attach a stable first paint before the asynchronous animation loop begins.
  snap(progress, opened ? 1 : 0);
  paint();
  return {
    update,
    open() { setOpen(true, true); },
    close() { setOpen(false); },
    focus() { (opened ? buttons[activeIndex] : trigger)?.focus({ preventScroll: true }); },
    destroy() {
      if (destroyed) return;
      destroyed = true;
      listeners.abort();
      observer.disconnect();
      clearFontCallback();
      motion.destroy();
      cancelShine(false);
      clearOldText();
      mount.remove();
    },
  };
}
