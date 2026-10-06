/* Form-only compatibility preferences; transport lives in backend ai_protocols. */
(() => {
  const $ = id => document.getElementById(id);
  const fields = {agentEnabled:'ai-agent-enabled',agentMaxSteps:'ai-agent-max-steps',protocol:'ai-protocol',authMode:'ai-auth-mode',temperatureMode:'ai-temperature-mode',tokenLimitMode:'ai-token-limit-mode',chatTokenField:'ai-chat-token-field',reasoningEffort:'ai-reasoning-effort',streamEnabled:'ai-stream-enabled'};
  const defaults = {agentEnabled:false,agentMaxSteps:6,protocol:'chat',authMode:'auto',temperatureMode:'custom',tokenLimitMode:'custom',chatTokenField:'max_tokens',reasoningEffort:'default',streamEnabled:true};
  function sync() {
    const protocol=$('ai-protocol').value;
    const native=['anthropic','gemini'].includes(protocol);
    const disabled=$('ai-protocol').disabled;
    $('ai-chat-token-field').disabled=disabled||protocol!=='chat';
    $('ai-reasoning-effort').disabled=disabled||native;
    $('ai-temperature').disabled=disabled||$('ai-temperature-mode').value==='default';
    $('ai-max-tokens').disabled=disabled||($('ai-token-limit-mode').value==='default'&&protocol!=='anthropic');
    $('ai-token-limit-mode').disabled=disabled||protocol==='anthropic';
    $('ai-api-key').disabled=disabled||$('ai-auth-mode').value==='none'||appState.envControlledFields?.aiConfig?.includes('apiKey');
    $('ai-extra-headers').disabled=disabled||$('ai-clear-headers').checked;
    $('ai-protocol-label').textContent={chat:'Chat Completions',responses:'Responses API',anthropic:'Claude Messages',gemini:'Gemini API'}[protocol];
    const paths={chat:'/v1 → /chat/completions',responses:'/v1 → /responses',anthropic:'/v1 → /messages',gemini:'/v1beta → /models/{模型}:generateContent'};
    $('ai-protocol-hint').textContent=paths[protocol]+(protocol==='anthropic'?'。Claude 必须提供回复上限，始终发送 max_tokens。':'。切换协议后，请核对接口根地址和密钥。');
  }
  function read() {
    const result=Object.fromEntries(Object.entries(fields).map(([key,id])=>[key,$(id).value]));
    result.streamEnabled=result.streamEnabled==='true';
    result.agentEnabled=result.agentEnabled==='true';
    result.agentMaxSteps=Number(result.agentMaxSteps);
    if(!Number.isInteger(result.agentMaxSteps)||result.agentMaxSteps<2||result.agentMaxSteps>10)throw Error('Agent 轮次须为 2–10 的整数');
    if(['anthropic','gemini'].includes(result.protocol))result.reasoningEffort='default';
    if(result.protocol==='anthropic')result.tokenLimitMode='custom';
    if($('ai-clear-headers').checked)result.clearExtraHeaders=true;
    else if($('ai-extra-headers').value.trim()) {
      try {result.extraHeaders=JSON.parse($('ai-extra-headers').value);} catch(_){throw Error('自定义请求头须为有效的 JSON 对象');}
      if(!result.extraHeaders||Array.isArray(result.extraHeaders)||typeof result.extraHeaders!=='object')throw Error('自定义请求头须为 JSON 对象');
      if(Object.keys(result.extraHeaders).length>20)throw Error('最多支持 20 项自定义请求头');
      for(const [key,value] of Object.entries(result.extraHeaders)) {
        if(!/^[A-Za-z0-9!#$%&'*+.^_`|~-]{1,100}$/.test(key)||['authorization','x-api-key','x-goog-api-key','host','content-length','content-type','accept','connection','transfer-encoding','cookie'].includes(key.toLowerCase()))throw Error('请求头名称无效；鉴权请使用 API Key 与鉴权方式');
        if(typeof value!=='string'||value.length>4096||/[^\x20-\x7e]/.test(value))throw Error('请求头值须为不含换行的 ASCII 文本');
      }
    }
    return result;
  }
  function render(config) {
    for(const [key,id] of Object.entries(fields))$(id).value=String(config[key]??defaults[key]);
    $('ai-extra-headers').value='';$('ai-clear-headers').checked=false;
    $('ai-extra-headers-hint').textContent=config.hasExtraHeaders?'已保存自定义请求头，留空保留；填写 JSON 将整体替换。值不回传浏览器。':'可填写 User-Agent、API 版本等请求头；值只保存在服务器。';
    sync();
  }
  window.AICompatibility={read,render,sync};
  render(appState.aiConfig);
})();
