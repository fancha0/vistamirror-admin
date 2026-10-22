/* Overview UI: read-only data, independent panels, no service writes. */
(() => {
  "use strict";
  const preview = document.body.dataset.dashboardPreview === "true";
  const host = document.getElementById(preview ? "dashboard-preview-root" : "view-overview");
  if (!host) return;
  const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
  const icons = {
    home:'<path d="m3 10 9-7 9 7v10H3Z"/><path d="M9 20v-7h6v7"/>',
    film:'<rect x="4" y="3" width="16" height="18" rx="2"/><path d="M8 3v18M16 3v18M4 8h4m8 0h4M4 16h4m8 0h4"/>',
    tv:'<rect x="3" y="7" width="18" height="14" rx="3"/><path d="m8 3 4 4 4-4"/>',
    layers:'<path d="m3 8 9-5 9 5-9 5Zm0 5 9 5 9-5M3 18l9 5 9-5"/>',
    users:'<circle cx="9" cy="8" r="3"/><path d="M3 21v-3a6 6 0 0 1 12 0v3M16 5a3 3 0 0 1 0 6m1 4a5 5 0 0 1 4 5"/>',
    server:'<rect x="3" y="3" width="18" height="7" rx="2"/><rect x="3" y="14" width="18" height="7" rx="2"/><path d="M7 6.5h.1M7 17.5h.1"/>',
    task:'<rect x="5" y="3" width="14" height="18" rx="2"/><path d="M9 8h6M9 12h6M9 16h4"/>',
    sync:'<path d="M20 8a8 8 0 0 0-14-3L3 8m0-5v5h5M4 16a8 8 0 0 0 14 3l3-3m0 5v-5h-5"/>',
    chart:'<path d="M4 3v17h17M8 15v-4m5 4V6m5 9V9"/>',
    arrow:'<path d="m9 5 7 7-7 7"/>',
    play:'<path d="m8 4 12 8-12 8Z"/>',
    history:'<path d="M3 11a9 9 0 1 1 2.6 6.4M3 4v7h7"/><path d="M12 7v5l3 2"/>',
    drive:'<path d="m5 4-3 12v4h20v-4L19 4ZM2 16h20M16 18h.1M19 18h.1"/>',
    search:'<circle cx="10" cy="10" r="7"/><path d="m15 15 6 6"/>',
    sun:'<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1 1m12 12 1 1M5 19l1-1M18 6l1-1"/>'
  };
  const icon = name => `<svg class="db-icon" viewBox="0 0 24 24" aria-hidden="true">${icons[name] || icons.layers}</svg>`;
  const root = document.createElement("div");
  root.id = "vm-dashboard";
  host.prepend(root);
  const head = (glyph, title, subtitle, right = "") => `<header class="db-panel-head"><div class="db-heading">${icon(glyph)}<div><h2>${title}</h2><p>${subtitle}</p></div></div>${right}</header>`;
  const arrows = id => `<button class="db-arrow" type="button" data-scroll="${id}" data-direction="-1" aria-controls="${id}" aria-label="向左浏览" disabled><span style="display:flex;transform:rotate(180deg)">${icon("arrow")}</span></button><button class="db-arrow" type="button" data-scroll="${id}" data-direction="1" aria-controls="${id}" aria-label="向右浏览" disabled>${icon("arrow")}</button>`;
  const mediaTrack = (id, title, classes = "") => `<div class="db-media-viewport"><div class="db-track ${classes}" id="${id}" tabindex="0" role="region" aria-labelledby="${title}" aria-describedby="${id}-help"${id === "db-resume" ? ' aria-live="polite"' : ""}></div></div><p class="db-browse-hint" id="${id}-help">悬停后滚轮横向浏览 · 聚焦后按 ← → 键切换</p>`;
  root.innerHTML = `
    <div class="db-top">
      <section class="db-panel db-welcome"><div class="db-welcome-copy">${icon("sun")}<h1 id="db-greeting">你好，admin</h1><p>媒体概览</p></div><div class="db-calendar"><small id="db-month"></small><strong id="db-day"></strong><span id="db-week"></span></div></section>
      <section class="db-panel db-storage" aria-label="媒体库统计"><div class="db-counts">${[["film","movies","电影"],["tv","series","电视剧"],["layers","episodes","剧集"],["users","users","用户"]].map(([i,id,l]) => `<div class="db-count">${icon(i)}<strong id="db-${id}">—</strong><small>${l}</small></div>`).join("")}</div><div class="db-storage-foot">${icon("server")}<span id="db-emby-name">Emby Server</span><span>·</span><span id="db-library-count">媒体库待同步</span><i class="db-dot" id="db-online-dot"></i><span id="db-connection">等待连接</span><button class="db-button db-refresh-icon vm-refresh-btn" id="db-refresh" type="button" aria-label="刷新仪表盘" title="刷新仪表盘"></button><span id="db-refresh-time" class="db-refresh-status" role="status" ${preview ? "" : "hidden"}>${preview ? "设计预览 · 示例数据" : ""}</span></div></section>
    </div>
    <div class="db-middle">
      <section class="db-panel db-tasks-panel">${head("task","任务动态","同步进度与近期任务")}<div id="db-tasks"></div></section>
      <section class="db-panel db-host-panel">${head("server","服务器状态",'<span id="db-host-label">Docker 宿主机</span>', '<button class="db-arrow" data-go="infra-docker" aria-label="打开 Docker 管理">'+icon("arrow")+'</button>')}<div id="db-resources"></div><p class="db-resource-note" id="db-resource-note">只显示已采集的指标</p></section>
      <section class="db-panel db-trend-panel">${head("chart","入库趋势",'<span id="db-trend-caption">最近 7 天新增媒体项</span>','<div class="db-range"><button data-days="7" aria-pressed="true">7天</button><button data-days="30" aria-pressed="false">30天</button></div>')}
        <div class="db-trend-counts">${["新增合计（项）","电影（部）","剧集（集）"].map((l,i)=>`<div>${l}<b id="db-trend-${i}">—</b></div>`).join("")}</div>
        <div class="db-trend-tools"><div class="db-trend-insights"><span id="db-trend-today">今日新增 —</span><span id="db-trend-peak">单日最多 —</span></div><div class="db-range db-chart-modes" aria-label="图表类型"><button data-chart-mode="bar" aria-pressed="true">柱状</button><button data-chart-mode="line" aria-pressed="false">折线</button></div></div>
        <div class="db-chart" id="db-chart"></div>
        <div class="db-trend-legend"><span>电影</span><span>剧集</span><small id="db-trend-updated">等待更新</small></div>
        <div class="db-trend-selection"><p id="db-trend-detail" class="db-trend-detail" role="status">选择日期查看每日入库</p><button class="db-button" id="db-trend-open" disabled>查看当天入库 ${icon("arrow")}</button></div>
        <p id="db-trend-warning" class="db-warning" hidden>统计未完整，当前数量仅为已读取部分。</p><p id="db-trend-review" class="db-warning" hidden></p>
        <details class="db-trend-basis"><summary>统计口径</summary><p>按 Emby 入库日期和原始分类统计；电影按部、剧集按集。修改文件时间、重新识别或重新入库可能影响日期。分类待核对条目仍计入 Emby 返回的类型。</p></details>
      </section>
    </div>
    <section class="db-panel db-media-panel"><header class="db-media-head"><div><h2 id="db-watching-title">继续观看</h2><p id="db-resume-caption">每部作品保留最近一个未看完的条目</p></div><div class="db-media-actions"><select id="db-user" aria-label="选择观看记录的媒体用户"><option value="">选择用户</option></select><button class="db-button" data-go="logs">播放历史</button>${arrows("db-resume")}</div></header>${mediaTrack("db-resume", "db-watching-title")}</section>
    <section class="db-panel db-media-panel"><header class="db-media-head"><div><h2 id="db-recent-title">最近入库</h2><p id="db-recent-caption">剧集按作品聚合，保留 Emby 原始分类</p></div><div class="db-media-actions"><div class="db-range" id="db-recent-modes"><button data-recent-mode="works" aria-pressed="true">作品</button><button data-recent-mode="review" aria-pressed="false" hidden>待核对</button></div>${arrows("db-recent")}</div></header><p id="db-recent-warning" class="db-warning" hidden></p>${mediaTrack("db-recent", "db-recent-title", "db-posters")}</section>
    <section class="db-panel db-media-panel"><header class="db-media-head"><div><h2>我的媒体库</h2><p id="db-libraries-caption">与 Emby 媒体库保持一致</p></div><button class="db-button" id="db-expand" aria-expanded="false">展开全部 ${icon("arrow")}</button></header><div class="db-libraries" id="db-libraries"></div></section>`;
  const $ = id => root.querySelector(`#${id}`);
  const text = (id, value) => { if ($(id).textContent !== String(value)) $(id).textContent = value; };
  const html = (id, value) => { if ($(id).innerHTML !== value) $(id).innerHTML = value; };
  const empty = message => `<div class="db-empty">${esc(message)}</div>`;
  const loading = message => `<div class="db-loading" role="status"><span></span><span></span><span></span><small>${esc(message)}</small></div>`;
  const app = () => typeof appState !== "undefined" ? appState : {};
  const active = () => preview || document.querySelector(".main-content")?.dataset.activeView === "overview";
  const state = { days:7, chartMode:"bar", trendSelected:"", user:"", users:[], recent:null, recentMode:"works", libraries:[], expanded:false, busy:false, generation:0, total:0, timer:0, toastTimer:0, refreshFeedbackTimer:0, numberTweens:new Map(), trendData:null, trendBins:[], panels:{}, pending:false, connectionKey:"", resourceTimer:0, resourceBusy:false, hostMetrics:null, disk:"", interface:"", watchKey:"", watchReady:false, taskData:{}, posterItems:new Map(), posterFailures:new Map() };
  const timeLabel = value => value ? new Date(value).toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit"}) : "尚未运行";
  function notify(message) {
    document.querySelector(".db-toast")?.remove();
    clearTimeout(state.toastTimer);
    const el = document.createElement("div"); el.className="db-toast"; el.setAttribute("role","status"); el.textContent=message; document.body.append(el);
    state.toastTimer=setTimeout(()=>el.remove(),2600);
  }
  function calendar() {
    const now=new Date(); const hour=now.getHours();
    text("db-greeting",`${hour<6 ? "夜深了" : hour<12 ? "上午好" : hour<18 ? "下午好" : "晚上好"}，${app().authUser || "admin"}`);
    text("db-month",`${now.getMonth()+1}月`); text("db-day",String(now.getDate()).padStart(2,"0")); text("db-week",now.toLocaleDateString("zh-CN",{weekday:"long"}));
  }
  function summary(counts, users, info) {
    [["movies",counts?.MovieCount],["series",counts?.SeriesCount],["episodes",counts?.EpisodeCount],["users",users?.length]].forEach(([id,v])=>animateMetric(`db-${id}`,v,n=>Math.round(n).toLocaleString("zh-CN")));
    text("db-emby-name",info?.ServerName || "Emby Server"); text("db-connection",info?`已连接${info.Version ? " · "+info.Version : ""}`:"等待连接"); $("db-online-dot").classList.toggle("ok",Boolean(info));
  }
  function taskRows(strm, operations) {
    const progress=strm?.running?strm.progress||{}:strm?.lastSummary||{};
    const failed = Number(progress.failed||0), remaining=Number(progress.remainingDirectories??strm?.syncState?.pending?.length??0);
    const sync = !strm ? "状态读取中" : strm.running ? `${strm.operationLabel||"正在同步"} · ${progress.scanned==null?"等待扫描结果":`已扫描 ${Number(progress.scanned)} 项`} · ${remaining} 个目录待处理${failed?` · ${failed} 项失败`:""}` : failed ? `上次 ${failed} 项失败 · 查看同步日志` : remaining ? `本批已完成 · ${remaining} 个目录等待续跑` : `${Number(strm.fileCount||0).toLocaleString()} 个文件 · ${timeLabel(strm.lastSyncedAt)}`;
    const mediaEvent=(app().syncEvents||[]).find(e=>["数据同步完成","连接 Emby 失败"].includes(e.title));
    const media=state.taskData.media || (mediaEvent?{status:mediaEvent.tone==="danger"?"failed":"success",detail:mediaEvent.title}:{status:"idle",detail:"尚无媒体数据同步记录"});
    const activeOps=(operations||[]).filter(o=>["queued","running"].includes(o.status));
    const latest=(operations||[]).filter(o=>!["queued","running"].includes(o.status)).slice().sort((a,b)=>(Date.parse(b.finishedAt||b.createdAt)||0)-(Date.parse(a.finishedAt||a.createdAt)||0))[0];
    const dockerStatus=!operations?"unknown":activeOps.some(o=>o.status==="running")?"running":activeOps.length?"queued":latest?.status==="failed"?"failed":latest?.status==="success"?"success":"idle";
    const dockerDetail=!operations?"正在读取 Docker 任务状态":activeOps.length?`${activeOps.length} 项任务${dockerStatus==="queued"?"排队中":"执行中"} · 最近 ${operations.length} 条记录`:latest?.status==="failed"?`最近任务失败${latest.target?` · ${latest.target}`:""} · 点击查看操作记录`:`暂无执行中任务 · 最近 ${operations.length} 条记录`;
    const syncStatus=!strm?"unknown":strm.running?"running":failed?"failed":remaining?"queued":strm.lastSyncedAt||Object.keys(strm.lastSummary||{}).length?"success":"idle";
    return [
      {key:"media",icon:"layers",title:"媒体库同步",view:"media-config",status:media.status,label:{running:"同步中",success:"已完成",failed:"失败",idle:"空闲"}[media.status]||"未确认",detail:media.detail},
      {key:"strm",icon:"sync",title:"STRM 同步",view:"strm-115",status:state.taskData.strmUnavailable?"unknown":syncStatus,label:state.taskData.strmUnavailable?"未确认":{running:"执行中",success:"已完成",failed:"有失败",queued:"待续跑",unknown:"读取中",idle:"空闲"}[syncStatus],detail:state.taskData.strmUnavailable?`状态读取失败${strm?" · 保留上次记录":" · 点击检查连接"}`:sync},
      {key:"docker",icon:"server",title:"Docker 任务",view:"infra-docker",status:state.taskData.operationsUnavailable?"unknown":dockerStatus,label:state.taskData.operationsUnavailable?"未确认":{running:"执行中",queued:"排队中",success:"最近成功",failed:"最近失败",unknown:"读取中",idle:"空闲"}[dockerStatus],detail:state.taskData.operationsUnavailable?`状态读取失败${operations?" · 保留上次记录":" · 点击检查连接"}`:dockerDetail}
    ];
  }
  function tasks(strm, operations) {
    const rows=taskRows(strm,operations);
    if(!$("db-tasks").querySelector("[data-task-key]"))html("db-tasks",rows.map(row=>`<button class="db-task" data-task-key="${row.key}" data-go="${row.view}" type="button">${icon(row.icon)}<div class="db-task-copy"><strong>${row.title}</strong><small></small></div><span class="db-task-status"></span>${icon("arrow")}</button>`).join(""));
    rows.forEach(row=>{
      const node=$("db-tasks").querySelector(`[data-task-key="${row.key}"]`);
      node.className=`db-task is-${row.status}`;node.dataset.status=row.status;
      const detail=node.querySelector("small"),badge=node.querySelector(".db-task-status");
      if(detail.textContent!==row.detail)detail.textContent=row.detail;
      detail.title=row.detail;if(badge.textContent!==row.label)badge.textContent=row.label;
      node.setAttribute("aria-label",`${row.title} · ${row.label} · ${row.detail}`);
    });
  }
  const metricNumber = value => typeof value === "number" && Number.isFinite(value);
  const metricPercent = value => metricNumber(value) ? `${value.toFixed(1)}%` : "—";
  const metricTone = value => !metricNumber(value)?"#a4afbd":value>=90?"#df6464":value>=75?"#d5a135":"#43ad8a";
  function animateMetric(id, value, format=metricPercent, source="", animate=true) {
    const node=$(id), previous=state.numberTweens.get(id);
    if(previous?.frame)cancelAnimationFrame(previous.frame);
    const target=metricNumber(value)?value:null;
    const next={value:target,target,source,frame:0};state.numberTweens.set(id,next);
    const reduced=typeof matchMedia==="function"&&matchMedia("(prefers-reduced-motion: reduce)").matches;
    if(!animate||reduced||typeof requestAnimationFrame!=="function"||target===null||!metricNumber(previous?.value)||previous.source!==source||previous.value===target){text(id,target===null?"—":format(target));return;}
    const from=previous.value;let started=null;
    function step(now) {
      if(state.numberTweens.get(id)!==next)return;
      if(started===null)started=now;
      const progress=Math.min(1,(now-started)/360);
      next.value=from+(target-from)*(1-(1-progress)**3);
      const value=format(progress===1?target:next.value);
      if(node.textContent!==value)node.textContent=value;
      if(progress<1)next.frame=requestAnimationFrame(step);else {next.value=target;next.frame=0;}
    }
    next.value=from;next.frame=requestAnimationFrame(step);
  }
  function refreshFeedback(busy, done=false) {
    clearTimeout(state.refreshFeedbackTimer);
    const button=$("db-refresh");button.disabled=busy;button.setAttribute("aria-busy",String(busy));
    button.setAttribute("aria-label",busy?"正在刷新仪表盘":"刷新仪表盘");
    button.classList.toggle("is-done",done&&!busy);
    if(done&&!busy)state.refreshFeedbackTimer=setTimeout(()=>button.classList.remove("is-done"),1300);
  }
  function metricAlert(id, value) { $(id).style.color=metricNumber(value)&&value>=75?metricTone(value):""; }
  function metricSize(value) {
    if(!metricNumber(value))return "—";
    const units=["B","KiB","MiB","GiB","TiB"];let index=0;
    while(value>=1024&&index<units.length-1){value/=1024;index++;}
    return `${value.toFixed(index?1:0)} ${units[index]}`;
  }
  function hostPreference(key, value) {
    try {
      const name=`vm-host-${state.hostMetrics?.hostname||"local"}-${key}`;
      if(value===undefined)return localStorage.getItem(name)||"";
      localStorage.setItem(name,value);
    } catch (_) {}
    return "";
  }
  function metricChart(values, second=null, label="最近一分钟") {
    const finite=[...values,...(second||[])].filter(metricNumber);
    if(!finite.length)return '<div class="db-spark-empty">等待下一次采样</div>';
    const max=second?Math.max(1,...finite):100;
    const path=list=>{let connected=false;return list.map((value,i)=>{
      if(!metricNumber(value)){connected=false;return "";}
      const point=`${list.length>1?i/(list.length-1)*300:300},${32-Math.min(max,value)/max*28}`;
      const segment=(connected?"L":"M")+point;connected=true;return segment;
    }).join(" ");};
    return `<svg viewBox="0 0 300 36" preserveAspectRatio="none" role="img" aria-label="${esc(label)}"><path d="M0 34H300" stroke="#e4edf8" fill="none"/><path d="${path(values)}" stroke="#69a1f6" stroke-width="2" fill="none" vector-effect="non-scaling-stroke"/>${second?`<path d="${path(second)}" stroke="#47bba3" stroke-width="2" fill="none" vector-effect="non-scaling-stroke"/>`:""}</svg>`;
  }
  function setupResources() {
    if($("db-cpu-value"))return;
    html("db-resources",`
      <div class="db-resource db-cpu-resource"><div class="db-cpu-ring" id="db-cpu-ring" role="img" aria-label="CPU 使用率尚未采集"><svg viewBox="0 0 112 112" aria-hidden="true"><circle class="db-ring-track" cx="56" cy="56" r="46"/><circle class="db-ring-value" id="db-cpu-arc" cx="56" cy="56" r="46" pathLength="100" stroke-dasharray="100" stroke-dashoffset="100"/></svg><div class="db-cpu-reading"><b id="db-cpu-value">—</b><span>CPU</span></div></div><div class="db-cpu-history"><div class="db-resource-head"><strong>CPU 使用率</strong></div><span class="db-cpu-info" id="db-cpu-info">整机使用率</span><div class="db-spark" id="db-cpu-chart"></div><small id="db-cpu-status">等待采集</small></div></div>
      <div class="db-resource"><div class="db-resource-head"><strong>内存</strong><span id="db-memory-info">等待采集</span><b id="db-memory-value">—</b></div><div class="db-meter"><i id="db-memory-meter" style="--fill:0%;--tone:#58c9a7"></i></div></div>
      <div class="db-resource"><div class="db-resource-head"><label for="db-disk-select"><strong>存储</strong></label><select id="db-disk-select" aria-label="选择宿主机存储卷"></select><b id="db-disk-value">—</b></div><div class="db-resource-caption" id="db-disk-info">等待采集</div><div class="db-meter"><i id="db-disk-meter" style="--fill:0%;--tone:#e5c76e"></i></div><details id="db-storage-details" open><summary>全部存储卷</summary><div id="db-disk-list"></div></details></div>
      <div class="db-resource"><div class="db-resource-head"><label for="db-interface-select"><strong>网络</strong></label><select id="db-interface-select" aria-label="选择宿主机网卡"></select><b id="db-interface-state"></b></div><div class="db-network-rates"><span>↓ 下载 <b id="db-network-down">—</b></span><span>↑ 上传 <b id="db-network-up">—</b></span></div><div class="db-spark" id="db-network-chart"></div></div>`);
  }
  function resources(hostInfo) {
    setupResources();
    // Preview data is deliberately separate from live host readings.
    if(preview&&hostInfo?.online&&!hostInfo.status)hostInfo={...hostInfo,status:"ready",cpuPercent:23.4,
      memory:{...hostInfo.memory,percent:59.7},disks:[{mountpoint:"/vol3",device:"/dev/md1",...hostInfo.disk,percent:70.2}],
      interfaces:[{name:"bond0",receivePerSecond:12582912,transmitPerSecond:2097152,state:"up"}],history:[],checkedAt:new Date().toISOString()};
    state.hostMetrics=hostInfo;
    const host=hostInfo||{},mem=host.memory,disks=host.disks||[],interfaces=host.interfaces||[];
    const status=host.status||"starting";
    const old=status==="stale";
    const labels={disabled:"未配置采集器",starting:"采集器正在启动",warming:"正在计算实时速率",unavailable:"采集器暂不可用",stale:"数据已过期",ready:"实时监控"};
    text("db-host-label",host.hostname?`${host.hostname} · ${host.cpuCount||"—"} 核`:(labels[status]||"等待采集"));
    text("db-cpu-info",host.cpuCount?`${host.cpuCount} 核 · 最近一分钟`:"整机使用率");
    const metricSource=host.hostname||"local",live=status==="ready"||status==="warming";
    animateMetric("db-cpu-value",host.cpuPercent,metricPercent,metricSource,live);
    metricAlert("db-cpu-value",host.cpuPercent);
    const cpu=metricNumber(host.cpuPercent)?Math.max(0,Math.min(100,host.cpuPercent)):null;
    $("db-cpu-arc").style.strokeDashoffset=String(cpu===null?100:100-cpu);
    $("db-cpu-arc").style.stroke=cpu===null?"#a4afbd":cpu>=75?metricTone(cpu):"#468bfa";
    $("db-cpu-ring").classList.toggle("is-unavailable",cpu===null||!live);
    $("db-cpu-ring").setAttribute("aria-label",`CPU 使用率 ${metricPercent(host.cpuPercent)}${!live?` · ${labels[status]||"等待采集"}`:""}`);
    text("db-cpu-status",live?"实时采样 · 每 5 秒":labels[status]||"等待采集");
    html("db-cpu-chart",metricChart((host.history||[]).map(item=>item.cpuPercent),null,"最近一分钟 CPU 使用率"));
    text("db-memory-info",mem?`${metricSize(mem.used)} / ${metricSize(mem.total)}`:"等待采集");
    animateMetric("db-memory-value",mem?.percent,metricPercent,metricSource,live);
    $("db-memory-meter").style.setProperty("--fill",`${metricNumber(mem?.percent)?Math.max(0,Math.min(100,mem.percent)):0}%`);
    $("db-memory-meter").style.setProperty("--tone",metricTone(mem?.percent)); metricAlert("db-memory-value",mem?.percent);
    if(!disks.some(item=>item.mountpoint===state.disk))state.disk=hostPreference("disk")||host.preferredDisk||disks[0]?.mountpoint||"";
    if(!disks.some(item=>item.mountpoint===state.disk))state.disk=disks[0]?.mountpoint||"";
    html("db-disk-select",disks.length?disks.map(item=>`<option value="${esc(item.mountpoint)}">${esc(item.mountpoint)}</option>`).join(""):'<option value="">暂无存储卷</option>');
    $("db-disk-select").value=state.disk;$("db-disk-select").disabled=!disks.length;
    const disk=disks.find(item=>item.mountpoint===state.disk);
    animateMetric("db-disk-value",disk?.percent,metricPercent,`${metricSource}:${state.disk}`,live&&!host.disksStale);
    text("db-disk-info",disk?`已用 ${metricSize(disk.used)} / ${metricSize(disk.total)} · 可用 ${metricSize(disk.available??disk.free??(disk.total-disk.used))}${host.disksStale?" · 存储数据已过期":""}`:"尚未取得存储卷信息");
    $("db-disk-meter").style.setProperty("--fill",`${metricNumber(disk?.percent)?Math.max(0,Math.min(100,disk.percent)):0}%`);
    $("db-disk-meter").style.setProperty("--tone",metricTone(disk?.percent)); metricAlert("db-disk-value",disk?.percent);
    $("db-storage-details").hidden=!disks.length;
    html("db-disk-list",disks.map(item=>`<div class="db-disk-detail"><strong>${esc(item.mountpoint)}${item.readOnly?" · 只读":""}</strong><span style="color:${metricTone(item.percent)}">可用 ${metricSize(item.available??item.free??(item.total-item.used))} · 已用 ${metricPercent(item.percent)}</span></div>`).join(""));
    if(!interfaces.some(item=>item.name===state.interface))state.interface=hostPreference("interface")||host.preferredInterface||interfaces[0]?.name||"";
    if(!interfaces.some(item=>item.name===state.interface))state.interface=interfaces[0]?.name||"";
    html("db-interface-select",interfaces.length?interfaces.map(item=>`<option value="${esc(item.name)}">${esc(item.name)}</option>`).join(""):'<option value="">暂无网卡</option>');
    $("db-interface-select").value=state.interface;$("db-interface-select").disabled=!interfaces.length;
    const network=interfaces.find(item=>item.name===state.interface);
    text("db-interface-state",network?.state==="down"?"未连接":"单接口");
    animateMetric("db-network-down",network?.receivePerSecond,v=>`${metricSize(v)}/s`,`${metricSource}:${state.interface}`,live);
    animateMetric("db-network-up",network?.transmitPerSecond,v=>`${metricSize(v)}/s`,`${metricSource}:${state.interface}`,live);
    html("db-network-chart",metricChart((host.history||[]).map(item=>item.network?.[state.interface]?.receivePerSecond),
      (host.history||[]).map(item=>item.network?.[state.interface]?.transmitPerSecond),"最近一分钟上传和下载速率"));
    const stamp=host.checkedAt?new Date(host.checkedAt).toLocaleTimeString("zh-CN"):"";
    text("db-resource-note",`${labels[status]||"等待采集"}${stamp?` · ${old?"最后成功":"更新于"} ${stamp}`:""}${status==="ready"?" · 每 5 秒":""}`);
    $("db-resource-note").title=host.error||"数据来源：宿主机 Node Exporter；存储容量每 30 秒更新。";
    $("db-resources").closest(".db-panel").classList.toggle("db-host-stale",old||status==="unavailable");
  }
  async function refreshResources() {
    if(preview||state.resourceBusy||!active()||document.hidden||typeof isAdminReady!=="function"||!isAdminReady())return;
    state.resourceBusy=true;
    try {const data=await api("/api/dashboard/host-metrics",{signal:AbortSignal.timeout(4000)});resources(data.status);return true;}
    catch {resources({...state.hostMetrics,status:state.hostMetrics?.checkedAt?"stale":"unavailable"});return false;}
    finally {state.resourceBusy=false;}
  }
  function imageFor(item) {
    if (preview) return {url:item.previewImage||"",source:"preview"};
    if (typeof getQualityPosterPayload === "function") return getQualityPosterPayload(item,{maxWidth:440,excludeItemIds:state.posterFailures.get(posterKey(item))||[]});
    return {url:"",source:"none"};
  }
  const posterKey = item => JSON.stringify([item.Id,item.SeriesId,item.SeriesPrimaryImageTag,item.ImageTags?.Primary,item.ParentId,item.ParentPrimaryImageTag,item.PrimaryImageItemId]);
  function cover(item) {
    if(preview&&item.previewImages?.length) return `<div class="db-cover db-library-collage"><div>${item.previewImages.map(url=>`<img src="${esc(url)}" alt="" loading="lazy" decoding="async">`).join("")}</div><b>${esc(item.Name)}</b><small>我的媒体收藏</small></div>`;
    const p=imageFor(item);
    const key=posterKey(item);state.posterItems.set(key,item);
    return `<div class="db-cover">${p.url?`<img src="${esc(p.url)}" alt="${esc(item.SeriesName||item.Name)}" loading="lazy" decoding="async" data-poster-key="${esc(key)}" data-image-source="${esc(p.source||"")}" data-image-item="${esc(p.itemId||"")}" data-image-tag="${esc(p.imageTag||"")}" data-candidate-count="${p.candidateCount||0}">`:""}<span>暂无封面</span><div class="db-play">${icon("arrow")}<small>查看详情</small></div></div>`;
  }
  const itemTitle = item => item.Type==="Episode" ? item.SeriesName||item.Name : item.Name;
  function mediaCard(item, type) {
    const title=itemTitle(item)||"未命名媒体";
    const id=item.Id||"";
    const pct=watchProgress(item);
    const episode=item.Type==="Episode"?`S${String(item.ParentIndexNumber||1).padStart(2,"0")}E${String(item.IndexNumber||1).padStart(2,"0")}`:item.Type==="Movie"?"电影":"媒体库";
    if(type==="poster"||type==="history") {
      const watching=type==="history";
      const kind=item.Type==="Movie"?"电影":"剧集";
      const detail=watching?`${episode} · ${watchStatus(item)}`:item.Type==="Episode"?`本次入库 ${item.addedEpisodes||1} 集`:item.needsReview?"Emby 原始分类：电影":item.ProductionYear||kind;
      const label=`打开 ${title}${watching?`，${detail}，已观看 ${Math.round(pct)}%`:""}`;
      return `<button type="button" class="${watching?"db-media-card db-watch-card":"db-poster"} db-poster-only" data-item="${esc(!watching&&item.Type==="Episode"?item.SeriesId||id:id)}" aria-label="${esc(label)}"><span class="db-type ${!watching&&item.needsReview?"is-warning":item.Type==="Movie"?"is-movie":"is-series"}">${!watching&&item.needsReview?"分类待核对":kind}</span>${cover(item)}<div class="db-poster-info"><strong>${esc(title)}</strong><small>${esc(detail)}</small>${watching?`<small class="db-watch-date">${esc(watchDate(item))}</small>`:""}</div>${watching&&pct>0&&pct<100?`<div class="db-progress" aria-hidden="true"><i style="width:${pct}%"></i></div>`:""}</button>`;
    }
    const subtitle=type==="library" ? (item.ChildCount==null ? "" : `${Number(item.ChildCount).toLocaleString()} 项`) : `${episode} · ${watchStatus(item)}`;
    return `<button class="db-media-card${type==="history"?" db-watch-card":""}" data-item="${esc(id)}" aria-label="打开 ${esc(title)}"><div class="db-card-art">${cover(item)}${type==="history"&&pct>0&&pct<100?`<div class="db-progress"><i style="width:${pct}%"></i></div>`:""}</div><div class="db-media-copy"><strong>${esc(title)}</strong>${subtitle ? `<small>${esc(subtitle)}</small>` : ""}${type==="history"?`<small class="db-watch-date">${esc(watchDate(item))}</small>`:""}</div></button>`;
  }
  function recent(items) {
    const groups=recentGroups(items);
    const review=root.querySelector('[data-recent-mode="review"]');
    review.hidden=!groups.review.length;review.textContent=`待核对 ${groups.review.length}`;
    if(!groups.review.length)state.recentMode="works";
    root.querySelectorAll('[data-recent-mode]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.recentMode===state.recentMode)));
    text("db-recent-caption",state.recentMode==="review"?"以下条目含集数标记，但 Emby 返回为电影；请核对媒体库类型与识别结果。":"最近 100 个入库条目中的作品 · 剧集按关联信息聚合");
    const warning=$("db-recent-warning");warning.hidden=!groups.review.length;
    warning.textContent=`${groups.review.length} 个条目分类待核对，已单独列出。可切换“待核对”查看；未修改 Emby 数据。`;
    const list=state.recentMode==="review"?groups.review:groups.works;
    const track=$("db-recent"),left=track.scrollLeft;
    html("db-recent",list.length?list.slice(0,20).map(i=>mediaCard(i,"poster")).join(""):empty(groups.review.length?"当前入库条目需要核对分类，请查看“待核对”。":"最近还没有新内容入库"));
    track.scrollLeft=left;
  }
  function recentGroups(items) {
    const works=[],review=[],groups=new Map();
    for(const item of items) {
      if(item.Type==="Movie"&&/\bS\d{1,3}E\d{1,4}\b/i.test(item.Name||"")) { review.push({...item,needsReview:true});continue; }
      const key=item.Type==="Episode"&&item.SeriesId?`series:${item.SeriesId}`:`item:${item.Id}`;
      if(!groups.has(key)){const row={...item,addedEpisodes:item.Type==="Episode"?1:0};groups.set(key,row);works.push(row);}
      else if(item.Type==="Episode")groups.get(key).addedEpisodes++;
    }
    return {works,review};
  }
  function libraries() {
    const items=state.expanded?state.libraries:state.libraries.slice(0,12);
    html("db-libraries",items.length?items.map(i=>mediaCard(i,"library")).join(""):empty("连接 Emby 后，这里会显示你的媒体库"));
    text("db-library-count",state.libraries.length?`${state.libraries.length} 个媒体库`:"媒体库待同步");
    text("db-libraries-caption",state.libraries.length?`显示 ${items.length} / ${state.libraries.length} 个媒体库`:"与 Emby 媒体库保持一致");
    $("db-expand").hidden=state.libraries.length<=12; $("db-expand").setAttribute("aria-expanded",String(state.expanded));
    $("db-expand").innerHTML=`${state.expanded?"收起":"展开全部"} ${icon("arrow")}`;
  }
  function trend() {
    root.querySelectorAll("[data-days]").forEach(b=>b.setAttribute("aria-pressed",String(Number(b.dataset.days)===state.days)));
    root.querySelectorAll("[data-chart-mode]").forEach(b=>b.setAttribute("aria-pressed",String(b.dataset.chartMode===state.chartMode)));
    text("db-trend-caption",`最近 ${state.days} 天新增媒体项${state.trendData?.partial?" · 统计未完整":""}`);
    $("db-trend-warning").hidden=!state.trendData?.partial;
    if(preview ? state.recent===null : state.trendData===null) {
      html("db-chart",'<div class="db-chart-empty">正在读取入库趋势…</div>');
      $("db-trend-open").disabled=true;$("db-trend-review").hidden=true;state.trendBins=[];
      text("db-trend-detail","读取完成后可查看每日入库");text("db-trend-today","今日新增 —");text("db-trend-peak","单日最多 —");text("db-trend-updated","等待更新");return;
    }
    const days=Array.from({length:state.days},(_,i)=>{const d=new Date();d.setHours(0,0,0,0);d.setDate(d.getDate()-state.days+1+i);return d;});
    const bins=days.map(day=>({day,date:trendDateKey(day),movies:0,episodes:0,review:0}));
    if(preview) for(const item of state.recent) { const date=new Date(item.DateCreated);const idx=days.findIndex(d=>date>=d&&date<new Date(d.getFullYear(),d.getMonth(),d.getDate()+1)); if(idx>=0)bins[idx][item.Type==="Movie"?"movies":"episodes"]++; }
    if(!preview) days.forEach((day,i)=>{
      const bin=state.trendData.days.find(item=>item.date===bins[i].date);
      if(bin){bins[i].movies=Number(bin.movies)||0;bins[i].episodes=Number(bin.episodes)||0;bins[i].review=Number(bin.review)||0;}
    });
    const movies=bins.reduce((s,b)=>s+b.movies,0),episodes=bins.reduce((s,b)=>s+b.episodes,0);
    state.trendBins=bins;
    [movies+episodes,movies,episodes].forEach((v,i)=>text(`db-trend-${i}`,v));
    const best=bins.reduce((a,b)=>b.movies+b.episodes>=a.movies+a.episodes?b:a),today=bins.at(-1);
    text("db-trend-today",`今日新增 ${today.movies+today.episodes} 项`);
    text("db-trend-peak",movies+episodes?`单日最多 ${best.day.getMonth()+1}/${best.day.getDate()} · ${best.movies+best.episodes} 项`:"本期暂无新增");
    text("db-trend-updated",preview?"示例数据":state.trendData.checkedAt?`更新于 ${new Date(state.trendData.checkedAt).toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"})}`:"更新时间未知");
    const review=bins.reduce((n,b)=>n+b.review,0);$("db-trend-review").hidden=!review;
    text("db-trend-review",`本期 ${review} 项含集数标记，Emby 归类为电影，已计入电影数量。点击日期可核对条目。`);
    if(!bins.some(b=>b.date===state.trendSelected))state.trendSelected=today.date;
    renderTrendChart();selectTrendDay(bins.findIndex(b=>b.date===state.trendSelected));
  }
  const trendDateKey = day => `${day.getFullYear()}-${String(day.getMonth()+1).padStart(2,"0")}-${String(day.getDate()).padStart(2,"0")}`;
  const trendDescription = b => `${b.day.toLocaleDateString("zh-CN")} · 电影 ${b.movies} 部 · 剧集 ${b.episodes} 集 · 合计 ${b.movies+b.episodes} 项`;
  function renderTrendChart() {
    const bins=state.trendBins;if(!bins.length)return;
    const w=Math.max(240,$("db-chart").clientWidth||580),h=184,left=34,right=w-12,bottom=155,top=18,slot=(right-left)/bins.length;
    const peak=Math.max(1,...bins.map(b=>state.chartMode==="line"?Math.max(b.movies,b.episodes):b.movies+b.episodes));
    const raw=peak/4,magnitude=10**Math.floor(Math.log10(Math.max(1,raw))),step=[1,2,5,10].map(n=>n*magnitude).find(n=>n>=raw)||10*magnitude,max=step*4;
    const x=i=>left+slot*(i+.5),y=v=>bottom-v/max*(bottom-top);
    const grid=Array.from({length:5},(_,i)=>`<path d="M${left} ${y(i*step)}H${right}" stroke="#e5ebf3" stroke-dasharray="3 5"/><text x="${left-8}" y="${y(i*step)+4}" text-anchor="end" fill="#728198" font-size="11">${i*step}</text>`).join("");
    const every=bins.length===7&&w>=390?1:Math.ceil(bins.length/Math.max(3,Math.floor((right-left)/65)));
    const labels=bins.map((b,i)=>i%every===0||(i===bins.length-1&&bins.length-1-Math.floor((bins.length-1)/every)*every>=every/2)?`<text x="${x(i)}" y="178" text-anchor="middle" font-size="11" fill="#65758b">${b.day.getMonth()+1}/${b.day.getDate()}</text>`:"").join("");
    let marks="";
    if(state.chartMode==="line"){
      const line=key=>bins.map((b,i)=>`${i?"L":"M"}${x(i).toFixed(1)},${y(b[key]).toFixed(1)}`).join(" ");
      marks=`<path d="${line("episodes")}" stroke="#9273d9" stroke-width="2.5" fill="none"/><path d="${line("movies")}" stroke="#438ff2" stroke-width="2.5" fill="none"/>`+bins.map((b,i)=>["movies","episodes"].filter(k=>b[k]>0).map(k=>`<circle cx="${x(i)}" cy="${y(b[k])}" r="3" fill="${k==="movies"?"#438ff2":"#9273d9"}"/>`).join("")).join("");
    }else{
      const width=Math.max(3,Math.min(32,slot*.52));
      marks=bins.map((b,i)=>{
        const total=b.movies+b.episodes;
        return `${b.movies?`<rect x="${x(i)-width/2}" y="${y(b.movies)}" width="${width}" height="${bottom-y(b.movies)}" rx="2" fill="#438ff2"/>`:""}${b.episodes?`<rect x="${x(i)-width/2}" y="${y(total)}" width="${width}" height="${y(b.movies)-y(total)}" rx="2" fill="#9273d9"/>`:""}${!total?`<circle cx="${x(i)}" cy="${bottom}" r="2" fill="#cad5e3"/>`:bins.length===7||total===peak?`<text x="${x(i)}" y="${y(total)-6}" text-anchor="middle" font-size="11" fill="#536b87">${total}</text>`:""}`;
      }).join("");
    }
    html("db-chart",`<svg viewBox="0 0 ${w} ${h}" role="group" aria-label="最近 ${state.days} 天入库，电影 ${bins.reduce((n,b)=>n+b.movies,0)} 部，剧集 ${bins.reduce((n,b)=>n+b.episodes,0)} 集"><text x="2" y="11" fill="#728198" font-size="10">数量</text>${grid}${marks}${bins.map((b,i)=>`<rect class="db-day-hit${b.date===state.trendSelected?" is-selected":""}" x="${left+i*slot}" y="14" width="${slot}" height="${bottom-10}" fill="transparent" tabindex="0" role="button" aria-haspopup="dialog" data-trend-day="${i}" aria-label="${esc(trendDescription(b))}，查看当天入库"/>`).join("")}${labels}</svg><div class="db-trend-tooltip" role="tooltip" hidden></div>`);
  }
  function selectTrendDay(index, showTooltip=false) {
    const bin=state.trendBins[index];if(!bin)return;
    state.trendSelected=bin.date;text("db-trend-detail",trendDescription(bin));$("db-trend-open").disabled=false;
    root.querySelectorAll('[data-trend-day]').forEach(node=>node.classList.toggle("is-selected",Number(node.dataset.trendDay)===index));
    const tooltip=$("db-chart").querySelector('.db-trend-tooltip');
    if(!tooltip)return;
    tooltip.hidden=!showTooltip;
    if(showTooltip){
      tooltip.innerHTML=`<strong>${bin.day.toLocaleDateString("zh-CN",{month:"long",day:"numeric"})}</strong><span>电影 <b>${bin.movies} 部</b></span><span>剧集 <b>${bin.episodes} 集</b></span><span>合计 <b>${bin.movies+bin.episodes} 项</b></span>${bin.review?`<small>${bin.review} 项分类待核对</small>`:""}`;
      const chart=$("db-chart"),target=chart.querySelector(`[data-trend-day="${index}"]`),r=target.getBoundingClientRect(),c=chart.getBoundingClientRect();
      tooltip.style.left=`${Math.max(4,Math.min(c.width-tooltip.offsetWidth-4,r.left-c.left+r.width/2-tooltip.offsetWidth/2))}px`;
    }
  }
  function openEmbyItem(id) {
    if(preview){notify("预览模式：实际首页将打开 Emby 媒体详情");return;}
    const base=app().config?.serverUrl?.replace(/\/emby\/?$/i,"").replace(/\/$/,"");
    if(base&&id)window.open(`${base}/web/index.html#!/item?id=${encodeURIComponent(id)}`,"_blank","noopener,noreferrer");
  }
  async function openTrendDay(date) {
    if(!date||document.getElementById("db-trend-dialog"))return;
    const previousFocus=document.activeElement,config={...app().config},key=JSON.stringify([config.serverUrl,config.apiKey]);
    const dialog=document.createElement('dialog');dialog.id="db-trend-dialog";dialog.className="db-trend-dialog";dialog.setAttribute('aria-labelledby','db-day-title');
    dialog.innerHTML=`<header><div><small>每日入库</small><h2 id="db-day-title">${esc(date.replace(/-/g,"/"))}</h2><p id="db-day-count">正在读取当天条目…</p></div><button class="db-button" data-day-close aria-label="关闭每日入库" autofocus>×</button></header><div class="db-day-body"><p class="db-day-warning" hidden></p><div class="db-day-list"></div><p class="db-day-status" role="status"></p></div><footer><span>按 Emby 入库日期 · 保留原始分类</span><button class="db-button" data-day-more hidden>加载更多</button></footer>`;
    const scroller=document.querySelector('.main-content'),oldOverflow=scroller?.style.overflow;
    let start=0,busy=false;const controller=new AbortController();
    dialog.addEventListener('close',()=>{controller.abort();dialog.remove();if(scroller)scroller.style.overflow=oldOverflow;if(previousFocus?.isConnected)previousFocus.focus({preventScroll:true});},{once:true});
    dialog.addEventListener('click',event=>{
      if(event.target.closest('[data-day-close]'))dialog.close();
      else if(event.target===dialog){const r=dialog.getBoundingClientRect();if(event.clientX<r.left||event.clientX>r.right||event.clientY<r.top||event.clientY>r.bottom)dialog.close();}
      else if(event.target.closest('[data-item]'))openEmbyItem(event.target.closest('[data-item]').dataset.item);
    });
    dialog.addEventListener('error',handlePosterError,true);
    const load=async()=>{
      if(busy)return;busy=true;const more=dialog.querySelector('[data-day-more]'),status=dialog.querySelector('.db-day-status');more.disabled=true;status.textContent='正在读取…';
      try{
        const data=preview?{day:{items:(state.recent||[]).filter(i=>trendDateKey(new Date(i.DateCreated))===date),checkedAt:new Date().toISOString()}}:await api(`/api/dashboard/library-trend?offset=${-new Date().getTimezoneOffset()}&date=${encodeURIComponent(date)}&start=${start}`,{signal:controller.signal,headers:{"X-Emby-Base-Url":config.serverUrl,"X-Emby-Api-Key":config.apiKey}});
        if(!dialog.isConnected||key!==JSON.stringify([app().config?.serverUrl,app().config?.apiKey])){if(dialog.isConnected)dialog.close();return;}
        const day=data.day,items=day.items||[],total=day.total??items.length;
        dialog.querySelector('#db-day-count').textContent=`电影 ${day.movies??items.filter(i=>i.Type==='Movie').length} 部 · 剧集 ${day.episodes??items.filter(i=>i.Type==='Episode').length} 集 · 合计 ${total} 项`;
        const warning=dialog.querySelector('.db-day-warning');warning.hidden=!day.partial&&!day.review;
        warning.textContent=[day.partial?'统计尚未完整，以下为已读取条目。':'',day.review?`${day.review} 项含集数标记，但 Emby 归类为电影；已标出供核对。`:''].filter(Boolean).join(' ');
        dialog.querySelector('.db-day-list').insertAdjacentHTML('beforeend',items.map(item=>`<button class="db-day-card" data-item="${esc(item.Type==='Episode'?item.SeriesId||item.Id:item.Id)}">${cover(item)}<strong title="${esc(itemTitle(item))}">${esc(itemTitle(item)||'未命名媒体')}</strong><small>${item.needsReview?'分类待核对':item.Type==='Episode'?`剧集 · S${String(item.ParentIndexNumber||1).padStart(2,'0')}E${String(item.IndexNumber||1).padStart(2,'0')}`:'电影'} · ${esc(new Date(item.DateCreated).toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit'}))}</small></button>`).join(''));
        start+=items.length;more.hidden=start>=total||!items.length;more.textContent='加载更多';more.onclick=load;
        status.textContent=total?`已显示 ${start} / ${total} 项${day.checkedAt?` · 更新于 ${new Date(day.checkedAt).toLocaleTimeString('zh-CN',{hour:'2-digit',minute:'2-digit'})}`:''}`:'当天没有新增电影或剧集';
      }catch(error){if(controller.signal.aborted)return;status.textContent='读取失败，请重试';more.hidden=false;more.textContent='重试';more.onclick=load;}
      finally{busy=false;more.disabled=false;}
    };
    document.body.append(dialog);dialog.showModal();if(scroller)scroller.style.overflow='hidden';await load();
  }
  const fields="DateCreated,ImageTags,SeriesId,SeriesName,SeriesPrimaryImageTag,ParentId,ParentPrimaryImageTag,PrimaryImageItemId,UserData,UserDataLastPlayedDate,RunTimeTicks,ProductionYear";
  const rows = data => Array.isArray(data)?data:data?.Items||[];
  const readEmby = path => embyFetch(path,{signal:AbortSignal.timeout(30000)});
  async function api(path, options={}) { const r=await fetch(path,{signal:AbortSignal.timeout(60000),...options});if(!r.ok)throw new Error(`HTTP ${r.status}`);const data=await r.json();if(data.ok===false)throw new Error(data.error||"读取失败");return data; }
  function watchProgress(item) {
    const u=item.UserData||{};
    if(u.Played && !Number(u.PlaybackPositionTicks)) return 100;
    const percentage=Number(u.PlayedPercentage);
    const ratio=Number(item.RunTimeTicks)>0?Number(u.PlaybackPositionTicks||0)/Number(item.RunTimeTicks)*100:0;
    const value=Number(u.PlaybackPositionTicks)>0&&Number(item.RunTimeTicks)>0?ratio:u.PlayedPercentage!=null&&Number.isFinite(percentage)?percentage:ratio;
    return Math.max(0,Math.min(100,value));
  }
  function watchStatus(item) {
    const pct=watchProgress(item),u=item.UserData||{};
    if(u.Played&&!Number(u.PlaybackPositionTicks))return "已看完";
    const left=Number(item.RunTimeTicks||0)-Number(u.PlaybackPositionTicks||0);
    return left>0&&Number(u.PlaybackPositionTicks)>0?`剩余 ${Math.max(1,Math.ceil(left/600000000))} 分钟`:`已看 ${Math.round(pct)}%`;
  }
  function watchDate(item) {
    const timestamp=Date.parse(item.UserData?.LastPlayedDate||'');
    if(!Number.isFinite(timestamp))return "播放时间未提供";
    return new Date(timestamp).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});
  }
  function watchedRows(data, limit=12) {
    const seen=new Set();
    return rows(data).filter(i=>i.Id&&(i.UserData?.LastPlayedDate||i.UserData?.Played||Number(i.UserData?.PlayCount)>0||Number(i.UserData?.PlaybackPositionTicks)>0||Number(i.UserData?.PlayedPercentage)>0)).sort((a,b)=>(Date.parse(b.UserData?.LastPlayedDate)||0)-(Date.parse(a.UserData?.LastPlayedDate)||0)).filter(i=>{if(seen.has(i.Id))return false;seen.add(i.Id);return true;}).slice(0,limit);
  }
  function continuingRows(data) {
    const seen=new Set();
    return watchedRows(data,100).filter(item=>{
      const pct=watchProgress(item),u=item.UserData||{};
      if(pct<=0||pct>=100||(u.Played&&!Number(u.PlaybackPositionTicks)))return false;
      const key=item.Type==="Episode"&&item.SeriesId?`series:${item.SeriesId}`:`item:${item.Id}`;
      if(seen.has(key))return false;seen.add(key);return true;
    }).slice(0,12);
  }
  function watchPreference(value) {
    const key='vm-dashboard-watch-user:'+String(app().config?.serverUrl||'preview');
    try { if(value!==undefined)localStorage.setItem(key,value);return localStorage.getItem(key)||''; }catch{return '';}
  }
  async function loadWatching() {
    const user=state.user,generation=++state.generation;
    const connection=JSON.stringify([app().config?.serverUrl,app().config?.apiKey]);
    const current=()=>generation===state.generation&&connection===JSON.stringify([app().config?.serverUrl,app().config?.apiKey]);
    const key=connection+':'+user,same=state.watchKey===key&&state.watchReady,track=$('db-resume');
    text('db-resume-caption',`${state.users.find(u=>u.Id===user)?.Name||'媒体用户'} · 每部作品保留最近一个未看完的条目`);
    if(!user){html('db-resume',empty('选择用户后查看观看记录'));return;}
    if(!same){state.watchKey=key;state.watchReady=false;html('db-resume',loading('正在读取继续观看…'));}
    track.setAttribute('aria-busy','true');
    try {
      let data;
      if(preview) data=state.recent.slice(user==='preview2'?3:0,user==='preview2'?9:6);
      else {
        const base=`/Users/${encodeURIComponent(user)}/Items`;
        data=await readEmby(`${base}/Resume?Recursive=true&IncludeItemTypes=Movie,Episode&SortBy=DatePlayed&SortOrder=Descending&Limit=100&EnableUserData=true&Fields=${fields}`);
      }
      if(!current())return;
      const items=continuingRows(data);
      const left=same?track.scrollLeft:0;
      html('db-resume',items.length?items.map(i=>mediaCard(i,'history')).join(''):empty('该用户暂无未看完的内容，可前往播放历史查看完整记录'));
      state.watchReady=true;track.scrollLeft=left;panelStatus('db-resume');
    } catch {
      if(!current())return;
      if(!same)html('db-resume',empty('继续观看读取失败，请检查连接或用户权限')+'<button class="db-button db-watch-empty vm-refresh-btn" data-watch-retry>重新加载</button>');
      panelStatus('db-resume',same?'更新失败 · 保留上次的继续观看内容，可点击刷新重试':'继续观看暂不可用，可重新加载');
      throw new Error('观看记录读取失败');
    } finally {if(current())$('db-resume').setAttribute('aria-busy','false');}
  }
  function users(list) {
    state.users=list;
    if(!list.some(u=>u.Id===state.user)) {
      const saved=watchPreference();
      state.user=list.some(u=>u.Id===saved)?saved:list.some(u=>u.Id===app().selectedUserId)?app().selectedUserId:list[0]?.Id||'';
    }
    html('db-user',list.length?list.map(u=>`<option value="${esc(u.Id)}">${esc(u.Name)}</option>`).join(''):'<option value="">暂无用户</option>');$('db-user').value=state.user;
  }
  function panelStatus(id, message="") {
    const panel=$(id)?.closest(".db-panel");
    if(!panel)return;
    let note=panel.querySelector(`.db-data-status[data-source="${id}"]`);
    if(!note){note=document.createElement("p");note.className="db-data-status";note.dataset.source=id;note.setAttribute("role","status");panel.append(note);}
    note.textContent=message; note.hidden=!message;
  }
  function resetConnectionData() {
    document.getElementById("db-trend-dialog")?.close();state.trendSelected="";
    state.generation++;state.user="";state.users=[];state.recent=null;state.trendData=null;state.libraries=[];state.panels={};state.watchKey="";state.watchReady=false;state.posterItems.clear();state.posterFailures.clear();state.taskData={};
    summary(null,null,null);users([]);libraries();trend();tasks(null,null);
    [0,1,2].forEach(i=>text(`db-trend-${i}`,"—"));
    const configured=app().config?.serverUrl&&app().config?.apiKey;
    ["db-resume","db-recent","db-libraries"].forEach(id=>html(id,configured?loading("正在读取媒体数据…"):empty("配置 Emby 连接后查看媒体数据")));
    if(!configured)html("db-chart",empty("配置 Emby 连接后查看入库趋势"));
    ["db-movies","db-recent","db-chart","db-libraries","db-user","db-resume","db-connection"].forEach(id=>panelStatus(id));
  }
  async function refresh(force=false) {
    if(!active())return;
    if(state.busy){if(force)state.pending=true;return;}
    calendar();
    if(preview) { await loadPreview(); return; }
    if(typeof isAdminReady!=="function"||!isAdminReady())return;
    const config=app().config || {};
    const connectionKey=JSON.stringify([config.serverUrl,config.apiKey,app().selectedUserId]);
    if(connectionKey!==state.connectionKey){resetConnectionData();state.connectionKey=connectionKey;}
    state.busy=true; refreshFeedback(true);
    if(force)state.posterFailures.clear();
    const jobs=[]; let errors=0,mediaRequests=0,mediaErrors=0;
    const run=(id,ttl,fn,onSuccess)=>{
      const previous=state.panels[id];
      if(!force&&previous&&Date.now()-previous.at<ttl)return;
      if(id!=="db-tasks")mediaRequests++;
      jobs.push(Promise.resolve().then(fn).then(data=>{
        if(connectionKey!==JSON.stringify([app().config?.serverUrl,app().config?.apiKey,app().selectedUserId])){state.pending=true;return;}
        return Promise.resolve(onSuccess(data)).then(()=>{state.panels[id]={at:Date.now()};panelStatus(id);});
      }).catch(()=>{
        if(connectionKey!==JSON.stringify([app().config?.serverUrl,app().config?.apiKey,app().selectedUserId]))return;
        errors++;
        if(id!=="db-tasks")mediaErrors++;
        if(id==="db-connection"){$("db-online-dot").classList.remove("ok");text("db-connection",previous?"状态已过期":"连接未确认");}
        if(id==="db-user"&&!previous)html("db-resume",empty("用户列表读取失败，请点击刷新重试"));
        if(!previous&&["db-chart","db-recent","db-libraries"].includes(id))html(id,empty("读取失败，请点击刷新重试"));
        panelStatus(id,previous?`读取失败 · 保留 ${new Date(previous.at).toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"})} 的数据`:"暂时无法读取，稍后重试");
      }));
    };
    if(config.serverUrl&&config.apiKey) {
      run("db-movies",300000,()=>readEmby("/Items/Counts"),c=>{
        [["movies",c.MovieCount],["series",c.SeriesCount],["episodes",c.EpisodeCount]].forEach(([id,v])=>animateMetric(`db-${id}`,v,n=>Math.round(n).toLocaleString("zh-CN"),connectionKey));
      });
      run("db-user",60000,()=>readEmby("/Users"),u=>{users(rows(u));animateMetric("db-users",rows(u).length,n=>Math.round(n).toLocaleString("zh-CN"),connectionKey);return loadWatching().catch(()=>{});});
      run("db-connection",60000,()=>readEmby("/System/Info"),info=>{text("db-emby-name",info.ServerName||"Emby Server");text("db-connection",`已连接${info.Version?" · "+info.Version:""}`);$("db-online-dot").classList.add("ok");});
      run("db-recent",60000,()=>readEmby(`/Items?Recursive=true&IncludeItemTypes=Movie,Episode&SortBy=DateCreated&SortOrder=Descending&Limit=100&Fields=${fields}`),data=>{state.recent=rows(data);recent(state.recent);});
      run("db-chart",300000,()=>api(`/api/dashboard/library-trend?offset=${-new Date().getTimezoneOffset()}${force?"&force=1":""}`,{headers:{"X-Emby-Base-Url":config.serverUrl,"X-Emby-Api-Key":config.apiKey}}),data=>{state.trendData=data.trend;trend();});
      run("db-libraries",300000,()=>readEmby(app().selectedUserId?`/Users/${encodeURIComponent(app().selectedUserId)}/Views`:"/UserViews"),data=>{state.libraries=rows(data);libraries();});
    }
    if(mediaRequests){state.taskData.media={status:"running",detail:"正在读取媒体库数据"};tasks(state.taskData.strm,state.taskData.operations);}
    if(force)jobs.push(refreshResources().then(ok=>{if(ok===false)errors++;}));
    run("db-tasks",10000,async()=>{
      const values=await Promise.allSettled([api("/api/drive115/strm/status"),api("/api/infra/operations?limit=12")]);
      if(connectionKey!==JSON.stringify([app().config?.serverUrl,app().config?.apiKey,app().selectedUserId]))return;
      if(values[0].status==="fulfilled")state.taskData.strm=values[0].value.status;
      if(values[1].status==="fulfilled")state.taskData.operations=values[1].value.operations;
      state.taskData.strmUnavailable=values[0].status==="rejected";
      state.taskData.operationsUnavailable=values[1].status==="rejected";
      tasks(state.taskData.strm,state.taskData.operations);
      if(values.some(v=>v.status==="rejected"))throw new Error("部分任务状态不可用");
    },()=>{});
    await Promise.allSettled(jobs);state.busy=false;refreshFeedback(false,force&&!errors);
    if(connectionKey===JSON.stringify([app().config?.serverUrl,app().config?.apiKey,app().selectedUserId])&&mediaRequests){
      state.taskData.media={status:mediaErrors?"failed":"success",detail:mediaErrors?`本次 ${mediaErrors} 项媒体读取失败 · 点击检查连接`:`媒体数据已更新 · ${new Date().toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"})}`};
      tasks(state.taskData.strm,state.taskData.operations);
    }
    $("db-refresh").title=`刷新仪表盘 · ${new Date().toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"})} 更新${errors?" · 部分服务暂不可用":""}`;
    text("db-refresh-time",errors?"部分服务暂不可用，可点击刷新重试":"");
    $("db-refresh-time").hidden=!errors;
    if(state.pending){state.pending=false;refresh(true);}
  }
  async function loadPreview() {
    state.busy=true;refreshFeedback(true);
    try {
      const data=await api("/api/public/login-backdrop");
      const posters=(data.posters||[]).slice(0,20);
      state.recent=posters.map((p,i)=>({Id:`preview-${i}`,Name:p.title||"影视预览",Type:i%3===0?"Episode":"Movie",SeriesName:p.title,ProductionYear:2026,IndexNumber:i+1,ParentIndexNumber:1,DateCreated:new Date(Date.now()-[0,0,1,2,2,3,4,4,4,5,6,7,8,11,12,17,22,26,28,29][i]*86400000).toISOString(),previewImage:p.url,RunTimeTicks:72000000000,UserData:{Played:i%3===0,PlayedPercentage:i%3===0?100:[28,63,44,18,75,36][i%6],LastPlayedDate:new Date(Date.now()-i*3600000).toISOString()}}));
      state.total=state.recent.length; users([{Id:"preview1",Name:"admin"},{Id:"preview2",Name:"家人"}]);
      summary({MovieCount:171,SeriesCount:183,EpisodeCount:18175},Array(20),{ServerName:"家庭影院",Version:"4.9"});
      state.libraries=["华语电影","欧美电影","国产剧集","欧美剧集","国产动漫","动画电影","亚洲剧集","纪录片","综艺","音乐现场","收藏夹","家庭影像","儿童天地"].map((Name,i)=>({...state.recent[i%Math.max(1,state.recent.length)],Id:`library-${i}`,Name,SeriesName:"",Type:"CollectionFolder",previewImages:[0,1,2].map(j=>state.recent[(i*2+j)%Math.max(1,state.recent.length)]?.previewImage).filter(Boolean),ChildCount:[79,58,70,21,36,25,23,18,12,8,32,15,7][i]}));
      tasks({fileCount:1286,lastSyncedAt:new Date(Date.now()-720000).toISOString(),lastSummary:{}},[]);
      resources({online:true,hostname:"家庭 NAS",hostId:"preview",cpuCount:8,dockerVersion:"28.5",memory:{total:32*1073741824,used:19.1*1073741824},disk:{total:890*1073741824,used:625*1073741824}});
      text("db-resource-note","示例指标 · 实际首页仅显示已采集数据");
      recent(state.recent);libraries();trend();await loadWatching();
    } catch {html("db-recent",empty("预览图片暂不可用；请通过本地预览服务打开"));}
    finally {state.busy=false;refreshFeedback(false);}
  }
  function handlePosterError(event) {
    const img=event.target;if(!(img instanceof HTMLImageElement))return;
    const item=state.posterItems.get(img.dataset.posterKey);
    if(!item||preview){img.remove();return;}
    const failed=state.posterFailures.get(img.dataset.posterKey)||[];
    if(img.dataset.imageItem&&!failed.includes(img.dataset.imageItem))failed.push(img.dataset.imageItem);
    state.posterFailures.set(img.dataset.posterKey,failed);
    const next=imageFor(item);
    if(!next.url){img.remove();return;}
    img.dataset.imageItem=next.itemId;img.dataset.imageTag=next.imageTag;img.dataset.imageSource=next.source;img.src=next.url;
  }
  root.addEventListener("error",handlePosterError,true);
  function setupMediaBrowsing() {
    const controllers = new Map();
    const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
    ["db-resume", "db-recent"].forEach(id => {
      const track = $(id);
      const viewport = track.parentElement;
      const buttons = Array.from(root.querySelectorAll(`[data-scroll="${id}"]`));
      const limit = () => Math.max(0, track.scrollWidth - track.clientWidth);
      const clamp = left => Math.max(0, Math.min(limit(), left));
      let frame = 0, target = track.scrollLeft, lastTime = 0;
      const update = () => {
        const max = limit();
        viewport.classList.toggle("db-can-scroll", max > 1);
        viewport.classList.toggle("db-can-left", max > 1 && track.scrollLeft > 1);
        viewport.classList.toggle("db-can-right", max > 1 && track.scrollLeft < max - 1);
        buttons.forEach(button => { button.disabled = max <= 1 || (Number(button.dataset.direction) < 0 ? track.scrollLeft <= 1 : track.scrollLeft >= max - 1); });
      };
      const stop = () => {
        if (frame) cancelAnimationFrame(frame);
        frame = 0; lastTime = 0; target = track.scrollLeft;
      };
      const animate = time => {
        frame = 0;
        target = clamp(target);
        const remaining = target - track.scrollLeft;
        const elapsed = lastTime ? Math.min(64, time - lastTime) : 16;
        lastTime = time;
        const left = Math.abs(remaining) <= 1 ? target : track.scrollLeft + remaining * (1 - Math.exp(-elapsed / 55));
        track.scrollTo({left, behavior:"instant"});
        update();
        if (Math.abs(target - track.scrollLeft) > 1) frame = requestAnimationFrame(animate);
        else { track.scrollTo({left:target, behavior:"instant"}); lastTime = 0; update(); }
      };
      const moveTo = (left, smooth = false) => {
        const destination = clamp(left);
        if (!smooth || reducedMotion.matches) {
          stop(); track.scrollTo({left:destination, behavior:"instant"}); update();
        } else {
          target = destination;
          if (!frame) frame = requestAnimationFrame(animate);
        }
      };
      controllers.set(id, {scrollBy:delta => moveTo((frame ? target : track.scrollLeft) + delta, true), reset:() => moveTo(0)});
      track.addEventListener("wheel", event => {
        // Keep wheel gestures inside populated shelves, including at either edge; zoom remains native.
        if (event.ctrlKey || event.metaKey) { stop(); return; }
        if (!event.deltaX && !event.deltaY) return;
        const card = track.querySelector("button[data-item]");
        if (!card) { stop(); return; }
        event.preventDefault();
        const scale = event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? track.clientWidth : 1;
        // Touchpad inertia already arrives as successive deltas; apply it without a second animation.
        if (event.deltaX || event.shiftKey) {
          moveTo(track.scrollLeft + (event.deltaX || event.deltaY) * scale);
          return;
        }
        const delta = event.deltaY * scale;
        const max = limit();
        if (!delta || max <= 1 || (delta < 0 && track.scrollLeft <= 1) || (delta > 0 && track.scrollLeft >= max - 1)) { stop(); return; }
        if (frame && Math.sign(delta) !== Math.sign(target - track.scrollLeft)) stop();
        const step = (card?.offsetWidth || 140) + (parseFloat(getComputedStyle(track).columnGap) || 0);
        const amount = Math.sign(delta) * Math.min(Math.abs(delta), step * 1.5);
        moveTo((frame ? target : track.scrollLeft) + amount, true);
      }, {passive:false});
      track.addEventListener("scroll", update, {passive:true});
      track.addEventListener("pointerdown", event => {
        stop();
        if (!event.target.closest("button")) track.focus({preventScroll:true});
      });
      track.addEventListener("keydown", event => {
        if (event.altKey || event.ctrlKey || event.metaKey || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
        if (event.target.closest("input, textarea, select, [contenteditable]")) return;
        const cards = Array.from(track.querySelectorAll("button[data-item]"));
        if (!cards.length) return;
        stop();
        event.preventDefault();
        const card = event.target.closest("button[data-item]");
        const direction = event.key === "ArrowLeft" ? -1 : 1;
        if (card) {
          const index = cards.indexOf(card);
          const next = cards[event.key === "Home" ? 0 : event.key === "End" ? cards.length - 1 : Math.max(0, Math.min(cards.length - 1, index + direction))];
          next.focus({preventScroll:true});
          const left = next.getBoundingClientRect().left - track.getBoundingClientRect().left + track.scrollLeft;
          const right = left + next.offsetWidth;
          if (left < track.scrollLeft) moveTo(left);
          else if (right > track.scrollLeft + track.clientWidth) moveTo(right - track.clientWidth);
        } else {
          const step = cards[0].offsetWidth + (parseFloat(getComputedStyle(track).columnGap) || 0);
          moveTo(event.key === "Home" ? 0 : event.key === "End" ? track.scrollWidth : track.scrollLeft + direction * step);
        }
      });
      new ResizeObserver(update).observe(track);
      new MutationObserver(update).observe(track, {childList:true});
      reducedMotion.addEventListener("change", () => { if (reducedMotion.matches && frame) moveTo(target); });
      update();
    });
    return controllers;
  }
  const mediaBrowsing = setupMediaBrowsing();
  const inspectDay = event => {const target=event.target.closest('[data-trend-day]');if(target)selectTrendDay(Number(target.dataset.trendDay),true);};
  root.addEventListener('pointerover',inspectDay);root.addEventListener('focusin',inspectDay);
  $("db-chart").addEventListener('pointerleave',()=>{const tip=$("db-chart").querySelector('.db-trend-tooltip');if(tip)tip.hidden=true;});
  root.addEventListener('focusout',event=>{if(event.target.hasAttribute('data-trend-day')){const tip=$("db-chart").querySelector('.db-trend-tooltip');if(tip)tip.hidden=true;}});
  root.addEventListener('keydown',event=>{
    if(!event.target.hasAttribute('data-trend-day'))return;
    const index=Number(event.target.dataset.trendDay);
    if(['Enter',' '].includes(event.key)){event.preventDefault();openTrendDay(state.trendBins[index]?.date);}
    else if(['ArrowLeft','ArrowRight','Home','End'].includes(event.key)){
      event.preventDefault();const next=event.key==='Home'?0:event.key==='End'?state.trendBins.length-1:Math.max(0,Math.min(state.trendBins.length-1,index+(event.key==='ArrowLeft'?-1:1)));
      $("db-chart").querySelector(`[data-trend-day="${next}"]`)?.focus();
    }
  });
  if(typeof ResizeObserver!=='undefined'){
    let lastWidth=0,frame=0;
    new ResizeObserver(entries=>{const width=entries[0].contentRect.width;if(width>0&&Math.abs(width-lastWidth)>1){lastWidth=width;cancelAnimationFrame(frame);frame=requestAnimationFrame(renderTrendChart);}}).observe($("db-chart"));
  }
  root.addEventListener("change",event=>{
    if(event.target.id==="db-disk-select"){state.disk=event.target.value;hostPreference("disk",state.disk);resources(state.hostMetrics);}
    if(event.target.id==="db-interface-select"){state.interface=event.target.value;hostPreference("interface",state.interface);resources(state.hostMetrics);}
    if(event.target.id==="db-user"){mediaBrowsing.get("db-resume").reset();state.user=event.target.value;watchPreference(state.user);loadWatching().catch(()=>{});}});
  root.addEventListener("click",event=>{
    inspectDay(event);
    const day=event.target.closest('[data-trend-day]');if(day){openTrendDay(state.trendBins[Number(day.dataset.trendDay)]?.date);return;}
    const b=event.target.closest("button");if(!b)return;
    if(b.hasAttribute("data-watch-retry"))loadWatching().catch(()=>{});
    else if(b.dataset.days){state.days=Number(b.dataset.days);trend();}
    else if(b.dataset.chartMode){state.chartMode=b.dataset.chartMode;trend();}
    else if(b.id==="db-trend-open")openTrendDay(state.trendSelected);
    else if(b.dataset.recentMode){state.recentMode=b.dataset.recentMode;mediaBrowsing.get("db-recent").reset();recent(state.recent||[]);}
    else if(b.dataset.scroll)mediaBrowsing.get(b.dataset.scroll).scrollBy($(b.dataset.scroll).clientWidth*.8*Number(b.dataset.direction));
    else if(b.id==="db-refresh")refresh(true);
    else if(b.id==="db-expand"){state.expanded=!state.expanded;libraries();}
    else if(b.dataset.go){if(preview)notify("预览模式：实际首页将打开对应管理页面");else switchView(b.dataset.go);}
    else if(b.dataset.item)openEmbyItem(b.dataset.item);
  });
  function schedule() {
    clearInterval(state.timer);clearInterval(state.resourceTimer);state.timer=0;state.resourceTimer=0;
    if(active()&&!document.hidden){refresh();refreshResources();state.timer=setInterval(()=>refresh(),10000);state.resourceTimer=setInterval(refreshResources,5000);}
  }
  calendar();summary(null,null,null);tasks(null,null);resources(null);libraries();trend();
  html("db-resume",loading("正在读取继续观看…")); html("db-recent",loading("正在读取最近入库…"));html("db-libraries",loading("正在读取媒体库…"));
  if(preview) { document.querySelectorAll("[data-preview-icon]").forEach(e=>e.innerHTML=icon(e.dataset.previewIcon));refresh(); }
  else { document.addEventListener("adaptive:viewchange",schedule);window.addEventListener("vistamirror:auth-ready",schedule);window.addEventListener("vistamirror:emby-data-ready",schedule);document.addEventListener("visibilitychange",schedule);schedule(); }
})();
