/* Opening always shows the full catalogue; only user typing applies a filter. */
window.AIModelPicker = function createModelPicker() {
  const get = id => document.getElementById(id);
  const root = get('ai-model-picker'), input = get('ai-model'), toggle = get('ai-model-toggle');
  const menu = get('ai-model-menu'), list = get('ai-model-options');
  let models = [], visible = [], active = -1, query = '', applying = false;
  function position() {
    if (menu.hidden) return;
    const bounds = input.getBoundingClientRect();
    const below = window.innerHeight - bounds.bottom - 90;
    const above = bounds.top - 90;
    const upward = below < Math.min(280, visible.length * 44 + 45) && above > below;
    menu.classList.toggle('is-above', upward);
    list.style.maxHeight = `${Math.max(80, Math.min(240, (upward ? above : below) - 45))}px`;
  }
  function close() {
    menu.hidden = true; input.setAttribute('aria-expanded', 'false');
    input.removeAttribute('aria-activedescendant'); toggle.setAttribute('aria-expanded', 'false');
    toggle.setAttribute('aria-label', '展开全部模型');
  }
  function highlight() {
    [...list.children].forEach((node, i) => node.classList.toggle('is-active', i === active));
    const node = list.children[active];
    if (node) { input.setAttribute('aria-activedescendant', node.id); node.scrollIntoView({block:'nearest'}); }
    else input.removeAttribute('aria-activedescendant');
  }
  function choose(index) {
    if (input.disabled || !visible[index]) return;
    input.value = visible[index]; applying = true;
    input.dispatchEvent(new Event('input', {bubbles:true}));
    input.dispatchEvent(new Event('change', {bubbles:true}));
    applying = false; close(); input.focus();
  }
  function render() {
    visible = models.filter(id => id.toLowerCase().includes(query.toLowerCase()));
    active = query ? -1 : visible.indexOf(input.value);
    list.replaceChildren(...visible.map((id, i) => {
      const option = document.createElement('div');
      option.id = `ai-model-option-${i}`; option.role = 'option';
      option.className = 'ai-model-option'; option.setAttribute('aria-selected', String(id === input.value));
      const label = document.createElement('span'); label.textContent = id;
      const check = document.createElement('span'); check.textContent = id === input.value ? '✓' : '';
      check.setAttribute('aria-hidden','true'); option.append(label, check);
      option.addEventListener('mousedown', event => event.preventDefault());
      option.addEventListener('click', () => choose(i));
      return option;
    }));
    get('ai-model-menu-heading').textContent = query ? `匹配 ${visible.length} / ${models.length} 个模型` : `全部模型 · ${models.length}`;
    get('ai-model-empty').hidden = Boolean(visible.length);
    get('ai-model-empty').textContent = models.length ? '没有匹配项，可直接保存手动输入的模型 ID。' : '尚无模型列表，点击输入框右侧刷新；也可手动填写。';
    position(); highlight();
  }
  function open(filter = '') {
    if (input.disabled) return;
    query = filter; menu.hidden = false;
    input.setAttribute('aria-expanded', 'true'); toggle.setAttribute('aria-expanded', 'true');
    toggle.setAttribute('aria-label', '收起模型列表'); render();
  }
  toggle.addEventListener('click', () => { if(menu.hidden) { input.focus(); open(); } else close(); });
  input.addEventListener('click', () => open());
  input.addEventListener('input', event => { if(!applying && !event.isComposing) open(input.value.trim()); });
  input.addEventListener('compositionend', () => open(input.value.trim()));
  input.addEventListener('keydown', event => {
    if(event.isComposing) return;
    if(event.key === 'Escape' && !menu.hidden) { event.preventDefault(); event.stopPropagation(); close(); }
    if(event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      if(menu.hidden) { open(); if(active < 0) active = event.key === 'ArrowDown' ? 0 : visible.length - 1; }
      else active = visible.length ? (active + (event.key === 'ArrowDown' ? 1 : -1) + visible.length) % visible.length : -1;
      highlight();
    }
    if(event.key === 'Enter' && !menu.hidden) { event.preventDefault(); if(active >= 0) choose(active); else close(); }
    if(event.key === 'Tab') close();
  });
  document.addEventListener('pointerdown', event => { if(!root.contains(event.target)) close(); });
  root.addEventListener('focusout', event => { if(!root.contains(event.relatedTarget)) close(); });
  window.addEventListener('resize', position);
  document.addEventListener('scroll', event => { if(!menu.contains(event.target)) position(); }, true);
  return {open, close, setModels(items) {models = [...new Set(items.filter(x => typeof x === 'string' && x.trim()))];if(!menu.hidden)render();},clear(){models=[];close();},sync(){if(input.disabled)close();}};
};
