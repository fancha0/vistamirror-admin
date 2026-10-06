/* Independent server-backed editors for model, tools, and directory settings. */
(() => {
  const root = document.getElementById('view-ai-config');
  if (!root) return;
  const $ = id => document.getElementById(id);
  const definitions = {
    ai: {url:'/api/ai/config', field:'aiConfig', feedback:'ai-feedback', render:renderAiSettings},
    mp: {url:'/api/moviepilot/config', field:'moviePilotConfig', feedback:'moviepilot-feedback', render:renderMoviePilotSettings},
    directory: {url:'/api/ai/directory/config', field:'config', feedback:'library-directory-feedback', render:renderLibraryDirectorySettings}
  };
  const state = Object.fromEntries(Object.keys(definitions).map(k => [k, {loaded:false, dirty:false, busy:false, result:null}]));
  let selected = 'ai';
  const modelPicker = window.AIModelPicker?.();
  // Migrate existing browser caches without retaining legacy secrets.
  try { const old = JSON.parse(localStorage.getItem(STORAGE_KEYS.aiConfig) || '{}'); delete old.apiKey; delete old.extraHeaders; localStorage.setItem(STORAGE_KEYS.aiConfig, JSON.stringify(old)); } catch (_) {}
  const panel = key => $(`ai-panel-${key}`);
  function lockControls() {
    for (const [key, s] of Object.entries(state)) {
      if (!s.busy && s.loaded) continue;
      panel(key).querySelectorAll('input,textarea,select,button').forEach(el => {
        if (s.busy || !el.hasAttribute('data-ai-reload')) el.disabled = true;
      });
    }
  }
  function feedback(key, message, error=false) {
    const node = $(definitions[key].feedback);
    node.textContent = message; node.dataset.error = String(error);
  }
  function renderResult() {
    const result = state[selected].result;
    const node = $('ai-test-result');
    node.dataset.state = result?.kind || 'idle';
    node.querySelector('.ai-result-label').textContent = result?.title || '等待测试';
    node.querySelector('p').textContent = result?.message || '保存与测试独立进行，测试通过不代表已保存。';
    $('ai-test-target').textContent = selected === 'mp' ? ($('moviepilot-base-url').value || 'MoviePilot MCP') : ($('ai-model').value || '尚未选择模型');
  }
  function controls(key) {
    const s = state[key];
    panel(key).querySelectorAll('input,textarea,select,button').forEach(el => {
      el.disabled = s.busy || (!s.loaded && !el.hasAttribute('data-ai-reload'));
    });
    // Preserve environment locks after changing loading/saving state.
    renderEnvControlledState();
    lockControls();
    modelPicker?.sync();
    window.AICompatibility?.sync();
    root.querySelector(`[data-ai-save="${key}"]`).textContent = s.busy === 'save' ? '保存中…' : {ai:'保存模型配置',mp:'保存工具配置',directory:'保存目录配置'}[key];
    const badge = root.querySelector(`[data-ai-state="${key}"]`);
    badge.dataset.status = s.error ? 'error' : s.dirty ? 'dirty' : s.loaded ? 'saved' : '';
    badge.textContent = s.busy ? {load:'读取中',save:'保存中',test:'测试中',models:'读取中'}[s.busy] : s.error ? '待重试' : s.dirty ? '未保存' : s.loaded ? '已读取' : '未读取';
    if (key !== 'directory') {
      if(key==='ai') $('ai-test-mode').disabled=Boolean(s.busy||!s.loaded);
      const btn = $(key === 'ai' ? 'ai-test-btn' : 'moviepilot-test-btn');
      btn.disabled = Boolean(s.busy || !s.loaded);
      btn.textContent = s.busy === 'test' ? '正在测试…' : key === 'ai' ? '测试模型连接 ↗' : '测试 MCP 连接 ↗';
    }
  }
  async function request(url, options={}, timeout=30000) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeout);
    try {
      const result = await inviteApiFetch(url, {...options,signal:controller.signal});
      if (!result || result.ok === false) throw Error(result?.error || '服务返回失败');
      return result;
    } catch(error) {
      if (controller.signal.aborted) throw Error(options.method === 'POST' && url.endsWith('/config') ? '保存请求超时，结果尚未确认。请重新读取核对，当前草稿已保留。' : '请求超时，请检查服务地址与网络后重试。');
      throw error;
    } finally { clearTimeout(timer); }
  }
  function accept(key, result) {
    const config = result[definitions[key].field];
    if (!config || typeof config !== 'object' || Array.isArray(config)) throw Error('服务器返回的配置无效');
    if (key === 'ai') {
      appState.aiConfig = normalizeAiConfig({...config, apiKey:''});
      appState.envControlledFields = mergeEnvControlledFields(result.envControlledFields, 'aiConfig');
    } else if (key === 'mp') {
      appState.moviePilotConfig = normalizeMoviePilotConfig(config);
      appState.envControlledFields = mergeEnvControlledFields(result.envControlledFields, 'moviePilotConfig');
    } else appState.libraryDirectoryConfig = normalizeLibraryDirectoryConfig(config);
    state[key].dirty = false; state[key].loaded = true; state[key].error = false;
    state[key].hydrating = true;
    try { definitions[key].render(); } finally { state[key].hydrating = false; }
    persistLocalState();
  }
  async function load(key, explicit=false) {
    const s=state[key]; if(s.busy || (!explicit && (s.loaded || s.dirty))) return;
    if (explicit && s.dirty && !window.confirm('重新读取将替换这个分区的未保存修改，是否继续？')) return;
    s.busy='load'; controls(key); feedback(key,'正在读取服务器配置…');
    try { accept(key,await request(definitions[key].url)); s.result=null; feedback(key,'已读取服务器配置。修改后请在本区保存。'); }
    catch(error) {s.error=true;feedback(key,`读取失败：${error.message}。可点击重新读取。`,true);}
    finally {s.busy=false;controls(key);renderResult();}
  }
  function number(id,min,max,integer=true) {
    const el=$(id), value=Number(el.value);
    if(!el.value.trim() || !Number.isFinite(value) || value<min || value>max || (integer && !Number.isInteger(value))) {el.closest('details')?.setAttribute('open','');el.focus();throw Error(`${el.closest('label').querySelector('span').textContent}须为 ${min}–${max}${integer?' 的整数':''}`);}
    return value;
  }
  function url(value,required) {
    if (!value && !required) return;
    let parsed; try {parsed=new URL(value);} catch (_) {throw Error('请填写完整的 HTTP(S) 接口地址');}
    if(!['http:','https:'].includes(parsed.protocol)||parsed.username||parsed.password||parsed.search||parsed.hash) throw Error('接口地址须为不含账号、查询参数的 HTTP(S) 根地址');
  }
  function read(key, testing=false, models=false) {
    if(key==='ai') {
      const compat=window.AICompatibility?.read() || {};
      const config={...compat,enabled:$('ai-enabled').checked,baseUrl:$('ai-base-url').value.trim().replace(/\/+$/,''),model:$('ai-model').value.trim(),temperature:compat.temperatureMode==='default' ? (appState.aiConfig.temperature??0.4) : number('ai-temperature',0,2,false),maxTokens:compat.tokenLimitMode==='default' ? (appState.aiConfig.maxTokens??800) : number('ai-max-tokens',128,131072),contextTokensK:number('ai-context-tokens-k',4,1024)};
      const keyValue=$('ai-api-key').value.trim();if(keyValue)config.apiKey=keyValue;
      url(config.baseUrl, testing||config.enabled);
      if(/\/(chat\/completions|responses|models|messages)$/.test(config.baseUrl)) throw Error('填写接口根地址即可，请移除 /chat/completions、/responses 或 /models');
      if((testing||config.enabled) && !models && !config.model) throw Error('请填写模型 ID');
      if((testing||config.enabled) && config.authMode!=='none' && !keyValue && !appState.aiConfig.hasApiKey) throw Error('请填写 API Key');
      for(const field of appState.envControlledFields?.aiConfig||[]) delete config[field];
      return config;
    }
    if(key==='mp') {
      const config=readMoviePilotConfigFromInputs();config.timeoutSeconds=number('moviepilot-timeout-seconds',3,60);
      url(config.baseUrl,testing||config.enabled);
      if((testing||config.enabled)&&!config.apiToken&&!config.hasApiToken) throw Error('请填写 MoviePilot API Token');
      delete config.hasApiToken;if(!config.apiToken)delete config.apiToken;
      for(const field of appState.envControlledFields?.moviePilotConfig||[]) delete config[field];
      return config;
    }
    const path=$('library-directory-root-path').value.trim();const depth=number('library-directory-max-depth',1,8);
    const lines=$('library-directory-categories').value.split(/\r?\n/).map(x=>x.trim()).filter(Boolean);
    if(path && !path.startsWith('/'))throw Error('媒体根目录须为服务器容器内的绝对路径');
    if(!path && lines.length) throw Error('已填写分类映射，请同时填写媒体根目录');
    const labels=new Set();
    const categories=lines.map((line,i)=>{const parts=line.split('|').map(x=>x.trim());if(parts.length!==3||!parts[0]||!parts[2])throw Error(`第 ${i+1} 行请使用：分类名 | 别名（可空） | 相对路径`);if(labels.has(parts[0]))throw Error(`第 ${i+1} 行分类名称重复`);if(parts[2].startsWith('/')||parts[2].split('/').includes('..'))throw Error(`第 ${i+1} 行须使用根目录内的相对路径`);labels.add(parts[0]);return {label:parts[0],aliases:parts[1].split(/[,，]/).map(x=>x.trim()).filter(Boolean),path:parts[2]};});
    const roots=appState.libraryDirectoryConfig.roots?.slice(1)||[];
    if(path)roots.unshift({name:$('library-directory-root-name').value.trim()||'本地媒体库',path,enabled:true,maxDepth:depth,categories});
    return {roots};
  }
  async function save(key) {
    const s=state[key];if(s.busy||!s.loaded)return false;
    let config;try{config=read(key);}catch(error){feedback(key,error.message,true);return false;}
    s.busy='save';controls(key);feedback(key,'正在保存到服务器…');
    try {accept(key,await request(definitions[key].url,{method:'POST',body:JSON.stringify({[definitions[key].field]:config})}));s.result=null;feedback(key,'已保存到服务器。'+(key==='directory'?'目录查询将使用此配置。':'其他分区配置未改动。'));return true;}
    catch(error){s.error=true;feedback(key,`保存未完成：${error.message}`,true);return false;}
    finally{s.busy=false;controls(key);renderResult();}
  }
  async function test(key) {
    const s=state[key];if(s.busy||!s.loaded)return;
    let config;try{config=read(key,true);}catch(error){s.result={kind:'error',title:'请检查配置',message:error.message};renderResult();return;}
    s.busy='test';s.result={kind:'busy',title:'正在连接…',message:'正在使用当前表单测试，配置不会被保存。'};controls(key);renderResult();
    try {
      const result=await request(key==='ai'?'/api/ai/test':'/api/moviepilot/test',{method:'POST',body:JSON.stringify({[definitions[key].field]:config,testMode:key==='ai'?$('ai-test-mode').value:'text'})},key==='ai'?($('ai-test-mode').value==='tools'?135000:30000):Math.max(30000,(config.timeoutSeconds||12)*1000+10000));
      s.result={kind:'success',title:key==='ai'?`${result.testMode==='tools'?'工具调用':result.testMode==='stream'?'流式':'文字'}连接通过 · ${Number(result.elapsedMs)||0} ms`:'MCP 连接通过',message:key==='ai'?`模型回复：${result.sample||'已收到回复'}\n${s.dirty?'当前表单尚未保存。':'当前配置已保存。'}\n${result.testMode==='tools'?'已验证模型调用测试工具及结果回传；不包含 Telegram 消息或实际业务工具。':'此测试不包含 Telegram 消息和工具调用。'}`:`发现 ${Number(result.toolCount)||0} 个工具。\n测试没有执行订阅、下载或整理操作。`};
    } catch(error){s.result={kind:'error',title:'连接未通过',message:error.message};}
    finally{s.busy=false;controls(key);renderResult();}
  }
  async function models() {
    const s=state.ai;if(s.busy||!s.loaded)return;
    let config;try{config=read('ai',true,true);}catch(error){$('ai-models-feedback').textContent=error.message;return;}
    s.busy='models';controls('ai');$('ai-models-feedback').textContent='正在读取可用模型…';
    let loaded = false;
    try {
      const result = await request('/api/ai/models', {method:'POST',body:JSON.stringify({aiConfig:config})}, 22000);
      const list = Array.isArray(result.models) ? result.models : [];
      modelPicker?.setModels(list); loaded = true;
      $('ai-models-feedback').textContent = list.length ? `已读取 ${list.length} 个模型；点击箭头查看全部，输入文字筛选，也可手动填写。` : '服务未返回模型，可继续手动填写模型 ID。';
    } catch(error) { $('ai-models-feedback').textContent = `${error.message}。可手动填写服务商支持的模型 ID，再测试模型连接；列表读取失败不等于模型调用失败。`; }
    finally {s.busy=false;controls('ai');if(loaded)modelPicker?.open();}
  }

  function select(key,focus=false) {
    modelPicker?.close();
    selected=key;
    $('ai-test-mode').closest('label').hidden=key!=='ai';
    for(const k of Object.keys(state)) {const tab=$(`ai-tab-${k}`);tab.setAttribute('aria-selected',String(k===key));tab.tabIndex=k===key?0:-1;panel(k).hidden=k!==key;}
    if(focus)$(`ai-tab-${key}`).focus();
    $('ai-test-card').hidden=key==='directory';$('ai-test-btn').hidden=key!=='ai';$('moviepilot-test-btn').hidden=key!=='mp';
    $('ai-test-description').textContent=key==='mp'?'使用当前表单检查 MCP 连接和工具列表，不执行业务操作，也不保存配置。':'用当前表单发送一次简短对话，不会保存配置。可能产生少量模型调用费用。';
    $('ai-help-title').textContent={ai:'先连接，再启用',mp:'让工具各司其职',directory:'准确映射，避免猜测'}[key];
    $('ai-help-text').textContent={ai:'模型测试只验证当前服务能否返回回复。Telegram 消息、媒体查询及工具调用需要分别验证。',mp:'MoviePilot 独立保存。模型连接成功并不代表 MCP 工具可用；建议再运行一次 MCP 连接测试。',directory:'这里只配置目录映射，不会扫描或移动文件。保存后，AI 按服务器路径查询；配置成功不代表路径实际可访问。'}[key];renderResult();
  }
  function enter(){if(appState.activeView!=='ai-config'||!isAdminReady())return;for(const key of Object.keys(state))load(key);}
  for(const key of Object.keys(state)) {
    const edited=event=>{state[key].dirty=true;state[key].error=false;state[key].result=null;feedback(key,'有未保存的修改。请在本区保存。');if(key==='ai' && ['ai-base-url','ai-api-key','ai-protocol','ai-auth-mode','ai-extra-headers','ai-clear-headers'].includes(event.target?.id)){$('ai-models-feedback').textContent='使用当前地址与密钥读取模型列表；支持手动输入。';modelPicker?.clear();}controls(key);renderResult();};
    panel(key).addEventListener('input',edited);panel(key).addEventListener('change',edited);
    root.querySelector(`[data-ai-save="${key}"]`).addEventListener('click',()=>save(key));
    root.querySelector(`[data-ai-reload="${key}"]`).addEventListener('click',()=>load(key,true));
    $(`ai-tab-${key}`).addEventListener('click',()=>select(key));controls(key);
  }
  root.querySelector('.ai-nav').addEventListener('keydown',event=>{const keys=Object.keys(state),i=keys.indexOf(selected);let next;if(event.key==='ArrowRight')next=keys[(i+1)%keys.length];if(event.key==='ArrowLeft')next=keys[(i+keys.length-1)%keys.length];if(event.key==='Home')next=keys[0];if(event.key==='End')next=keys[keys.length-1];if(next){event.preventDefault();select(next,true);}});
  $('ai-models-btn').addEventListener('click',models);
  window.AISettings={save,test,lockControls,preserveDraft:key=>Boolean(!state[key]?.hydrating && (state[key]?.dirty || state[key]?.busy)),enter};
  document.addEventListener('adaptive:viewchange',()=>{modelPicker?.close();enter();});window.addEventListener('vistamirror:auth-ready',enter);
  select('ai');enter();
})();
