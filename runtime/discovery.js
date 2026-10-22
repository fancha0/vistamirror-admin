(() => {
  "use strict";
  const root = document.getElementById("discovery-root");
  if (!root) return;
  const esc = escapeHtml;
  const sources = [ ["tmdb", "TheMovieDb"], ["douban", "豆瓣"], ["bangumi", "Bangumi 动画"], ["bangumi_calendar", "每日放送"], ["platform_tencent", "腾讯视频"], ["platform_bilibili", "哔哩哔哩"], ["platform_iqiyi", "爱奇艺"], ["platform_youku", "优酷"] ];
  const movieGenres = "动作 冒险 动画 喜剧 犯罪 纪录 剧情 家庭 奇幻 历史 恐怖 音乐 悬疑 爱情 科幻 惊悚 战争 西部".split(" ");
  const tvGenres = "动作冒险 动画 喜剧 犯罪 纪录 剧情 家庭 儿童 悬疑 真人秀 科幻奇幻 战争政治 西部".split(" ");
  const state = { source: "tmdb", type: "movie", filters: {}, query: "", searchType: "all", provider: "auto", searchNote: "", status: "all", items: [], page: 0, hasMore: false, loading: false, loaded: false, generation: 0, error: "", availability: {}, checkedAvailability: false };
  const key = item => `${item.mediaType}:${item.tmdbId || item.bangumiId || item.imdbId || `${item.title}|${item.year}`}`;
  const typeLabel = item => item.mediaType === "movie" ? "电影" : "剧集";
  const libraryLabel = item => ({ owned: "已入库", missing: "未入库", unknown: "未核对" }[item.libraryStatus] || "核对中");
  const mpReady = () => Boolean(appState.moviePilotConfig?.enabled && appState.moviePilotConfig?.baseUrl);
  let activeDetailClose = null;
  const artwork = (url, size = "w342") => moviePilotListPosterUrl({posterUrl:url}).replace(/size=w342\b/, `size=${size}`);
  // Large detail panels can contain dozens of uncached images. Load nearby
  // artwork in small batches so the server's image proxy is not overwhelmed.
  function loadDetailArtwork(container) {
    const queue = [], waiting = new Set(), retries = new Set(), handlers = new Map();
    let active = 0, disposed = false;
    function pump() {
      while (!disposed && active < 4 && queue.length) {
        const image = queue.shift();
        if (!image.isConnected) continue;
        active++;
        const finish = success => {
          image.removeEventListener("load", loaded);
          image.removeEventListener("error", failed);
          handlers.delete(image); active--;
          if (disposed) return;
          if (success) image.style.opacity = "1";
          else if (image.isConnected && !image.dataset.artworkRetried) {
            image.dataset.artworkRetried = "true";
            const timer = window.setTimeout(() => {retries.delete(timer);if(!disposed && image.isConnected){queue.push(image);pump();}}, 750);
            retries.add(timer);
          } else image.remove();
          pump();
        };
        const loaded = () => finish(true), failed = () => finish(false);
        handlers.set(image, {loaded, failed});
        image.addEventListener("load", loaded);
        image.addEventListener("error", failed);
        image.loading = "eager"; image.decoding = "async";
        image.src = image.dataset.artwork + (image.dataset.artworkRetried ? "&retry=1" : "");
      }
    }
    function enqueue(image) {if(waiting.has(image) || disposed)return;waiting.add(image);queue.push(image);pump();}
    const observer = "IntersectionObserver" in window ? new IntersectionObserver(entries => {
      entries.forEach(entry => {if(entry.isIntersecting){observer.unobserve(entry.target);enqueue(entry.target);}});
    }, {root:container,rootMargin:"220px"}) : null;
    container.querySelectorAll("img[data-artwork]").forEach(image => {image.style.opacity="0";if(observer)observer.observe(image);else enqueue(image);});
    return () => {disposed=true;observer?.disconnect();retries.forEach(timer=>window.clearTimeout(timer));queue.length=0;handlers.forEach(({loaded,failed},image)=>{image.removeEventListener("load",loaded);image.removeEventListener("error",failed);});handlers.clear();};
  }
  function relatedCard(item, index, group) {
    const poster = moviePilotListPosterUrl(item);
    return `<button type="button" class="discover-related-card" data-related="${index}" data-group="${group}" aria-label="查看《${esc(item.title)}》详情"><span class="discover-poster"><i>暂无海报</i>${poster ? `<img data-artwork="${esc(poster)}" alt="${esc(item.title)}">` : ""}${Number(item.rating)>0 ? `<span class="discover-rating">★ ${Number(item.rating).toFixed(1)}</span>` : ""}</span><strong title="${esc(item.title)}">${esc(item.title)}</strong><small>${esc(item.year || "年份待定")} · ${typeLabel(item)}</small></button>`;
  }
  function relatedSection(data, field, label) {
    const items = data[field] || [];
    return `<section class="discover-detail-section"><h3>${label}<span>${items.length ? `${items.length} 部` : ""}</span></h3>${items.length ? `<div class="discover-related-grid">${items.map((item,index)=>relatedCard(item,index,field)).join("")}</div>` : `<p class="discover-section-empty">${data.tmdbId ? data[`${field}Available`] ? `当前作品暂无${label}。` : `${label}暂时无法读取。` : `当前来源未提供${label}，可通过来源详情继续浏览。`}</p>`}</section>`;
  }
  const select = (name, label, options, value = state.filters[name] || "") => `<label class="discover-field"><span>${label}</span><select data-filter="${name}" aria-label="${label}">${options.map(([id, text]) => `<option value="${esc(id)}" ${String(id) === String(value) ? "selected" : ""}>${esc(text)}</option>`).join("")}</select></label>`;
  function renderFilters() {
    const years = [["", "全部年份"], ...Array.from({length: 27}, (_, i) => [String(new Date().getFullYear() - i), String(new Date().getFullYear() - i)])];
    let html = "";
    if (state.query) {
      html += select("searchType", "作品类型", [["all", "电影与剧集"], ["movie", "电影"], ["tv", "电视剧"]], state.searchType);
    } else if (["tmdb", "douban"].includes(state.source)) {
      html += select("type", "类型", [["movie", "电影"], ["tv", "电视剧"]], state.type);
      html += state.source === "tmdb" ? select("sortBy", "排序", [["popularity.desc", "热度从高到低"], ["popularity.asc", "热度从低到高"], ["vote_average.desc", "评分从高到低"], ["vote_average.asc", "评分从低到高"], ["date.desc", "最新上映"], ["date.asc", "最早上映"]], state.filters.sortBy || "popularity.desc") : select("sort", "排序", [["U", "综合排序"], ["T", "上映时间"], ["S", "近期热度"], ["R", "高分优先"]], state.filters.sort || "U");
      html += select("genre", "风格", [["", "全部风格"], ...(state.type === "tv" && state.source === "tmdb" ? tvGenres : movieGenres).map(v => [v, v])]);
      html += select("year", "年份", years);
      if (state.source === "tmdb") {
        html += select("language", "语言", [["", "全部语言"], ["zh", "中文"], ["en", "英语"], ["ja", "日语"], ["ko", "韩语"], ["fr", "法语"], ["de", "德语"], ["es", "西班牙语"], ["it", "意大利语"], ["ru", "俄语"], ["th", "泰语"]]);
        html += select("rating", "最低评分", [["", "不限评分"], ...[5,6,7,8,9].map(v => [String(v), `${v} 分以上`])]);
        html += select("votes", "评分人数", [["10", "至少 10 人"], ["100", "至少 100 人"], ["500", "至少 500 人"], ["1000", "至少 1000 人"]], state.filters.votes || "10");
      } else html += select("region", "地区", [["", "全部地区"], ..."华语 欧美 韩国 日本 中国大陆 美国 中国香港 中国台湾 英国 法国 德国 印度 泰国".split(" ").map(v => [v,v])]);
    } else if (state.source === "bangumi") {
      html += select("category", "分类", [["", "全部动画"], ["1", "TV"], ["2", "OVA"], ["3", "剧场版"], ["0", "其他"], ["5", "WEB"]]);
      html += select("sort", "排序", [["rank", "排名优先"], ["date", "最新播出"]], state.filters.sort || "rank");
      html += select("year", "年份", years);
    } else if (state.source === "bangumi_calendar") html += select("weekday", "播出日", [["", "一周放送"], ...["一","二","三","四","五","六","日"].map((v,i) => [String(i+1), `星期${v}`])]);
    else html += `<p class="discover-source-note">平台榜单由 MoviePilot 插件提供；可在下方筛选已加载作品。</p>`;
    root.querySelector(".discover-filters").innerHTML = html;
    root.querySelector(".discover-search input").placeholder = "搜索片名、片名＋年份或 TMDB 编号";

  }
  function renderSources() {
    root.querySelector(".discover-sources").innerHTML = sources.map(([id,label]) => {
      const unavailable = id.startsWith("platform_") && state.checkedAvailability && !state.availability[id.slice(9)];
      return `<button type="button" data-source="${id}" aria-pressed="${!state.query && state.source === id}" ${unavailable ? 'disabled title="MoviePilot 未提供该平台来源"' : ""}>${esc(label)}</button>`;
    }).join("");
  }
  function render() {
    const items = state.items.filter(item => state.status === "all" || (item.libraryStatus || "unknown") === state.status);
    const grid = root.querySelector(".discover-grid");
    grid.setAttribute("aria-busy", String(state.loading));
    grid.innerHTML = items.map(item => {
      const index = state.items.indexOf(item), poster = moviePilotListPosterUrl(item), rating = Number(item.rating);
      return `<article class="discover-card"><button class="discover-card-open" type="button" data-detail="${index}" aria-label="查看《${esc(item.title)}》详情"><span class="discover-poster"><i>暂无海报</i>${poster ? `<img src="${esc(poster)}" alt="${esc(item.title)}" loading="lazy" decoding="async">` : ""}<span class="discover-type">${typeLabel(item)}</span>${rating > 0 ? `<span class="discover-rating">★ ${rating.toFixed(1)}</span>` : ""}</span><span class="discover-card-title">${esc(item.title || "未命名作品")}</span><span class="discover-card-meta">${esc(item.year || "年份待定")}<span class="discover-library ${item.libraryStatus || "unknown"}">${libraryLabel(item)}</span></span></button><button type="button" class="discover-card-subscribe" data-subscribe="${index}" ${!item.tmdbId || !mpReady() ? 'disabled title="需确认 TMDB 身份并连接 MoviePilot"' : ""}>＋ 订阅</button></article>`;
    }).join("");
    grid.querySelectorAll("img").forEach(image => image.addEventListener("error", () => image.remove(), {once:true}));
    const notice = root.querySelector(".discover-notice");
    notice.hidden = !state.error;
    notice.innerHTML = state.error ? `<span>${esc(state.error)}</span><button type="button" data-retry>重试</button><button type="button" data-settings>连接设置</button>` : "";
    const empty = root.querySelector(".discover-empty");
    empty.hidden = Boolean(items.length) || Boolean(state.error);
    empty.textContent = state.loading ? state.query ? "正在搜索作品…" : "正在读取推荐内容…" : state.status !== "all" ? "已加载作品中没有符合入库状态的结果，可继续加载更多。" : "暂无匹配作品，试试调整筛选条件。";
    root.querySelector(".discover-mp-note").hidden = mpReady();
    root.querySelector(".discover-scope-note").textContent = state.query ? `${state.searchNote || "优先通过 MoviePilot 搜索作品。"} 入库状态仅核对已加载作品。` : "入库筛选作用于已加载作品；未核对表示暂无可靠入库结论。搜索作品会统一调用 MoviePilot，与推荐来源无关。";
    root.querySelector(".discover-count").textContent = state.loading ? "正在读取…" : `已加载 ${state.items.length} 部 · 显示 ${items.length} 部${state.query ? ` · 搜索：${state.query}` : ""}`;
    const more = root.querySelector(".discover-pagination");
    more.hidden = !state.hasMore && !state.items.length;
    more.textContent = state.loading ? "正在加载更多…" : state.hasMore ? "下滑继续浏览 · 自动加载更多" : "已展示全部结果";
    root.querySelector("[data-refresh]").disabled = state.loading;
    window.requestAnimationFrame(autoLoad);
  }
  async function availability() {
    if (!mpReady() || state.checkedAvailability) return;
    try { const result = await inviteApiFetch("/api/moviepilot/discover-sources"); state.availability = result.sources || {}; state.checkedAvailability = true; renderSources(); } catch (_) { /* Keep sources selectable; their own request explains errors. */ }
  }
  async function load(append = false) {
    if (append && (state.loading || !state.hasMore)) return;
    const generation = ++state.generation;
    const page = append ? state.page + 1 : 1;
    state.loading = true; state.error = "";
    if (!append) {state.provider = "auto"; state.searchNote = ""; state.items = []; state.page = 0; state.hasMore = false;root.closest(".main-content")?.scrollTo({top:0});}
    render();
    const native = ["tmdb", "bangumi", "bangumi_calendar"].includes(state.source);
    let payload = {source: state.source, mediaType: state.type, filters: {...state.filters}, page, query: state.query};
    let url = native ? "/api/discovery/feed" : "/api/moviepilot/explore";
    if (state.query) {url = "/api/discovery/search"; payload = {query: state.query, mediaType: state.searchType, page, provider: state.provider};}
    if (state.source === "douban" && !state.query) payload = {...payload, source: "douban_movies", filters: {sort: state.filters.sort || "U", tags: [state.filters.genre, state.filters.year, state.filters.region].filter(Boolean)}};
    try {
      const result = await inviteApiFetch(url, {method:"POST", body:JSON.stringify(payload)});
      if (generation !== state.generation) return;
      if (state.query) {state.provider = result.provider || "auto"; state.searchNote = result.note || "";}
      const previous = new Set(state.items.map(key));
      const incoming = (result.items || []).filter(item => !previous.has(key(item)) && previous.add(key(item)));
      state.items.push(...incoming); state.page = page; state.loaded = true;
      state.hasMore = Boolean(result.hasMore) && Boolean(incoming.length) && page < 500;
      render();
      // Library failures remain unknown; they never imply that a work is absent.
      const chunks = [];
      for (let offset = 0; offset < incoming.length; offset += 80) chunks.push(incoming.slice(offset, offset + 80));
      chunks.forEach(chunk => inviteApiFetch("/api/discovery/library", {method:"POST", body:JSON.stringify({items:chunk.map(item => ({tmdbId:item.tmdbId,mediaType:item.mediaType}))})}).then(result => {
        chunk.forEach((item,index) => {if(state.items.includes(item)) Object.assign(item, {libraryStatus:result.items?.[index]?.libraryStatus || "unknown", libraryId:result.items?.[index]?.libraryId || ""});}); render();
      }).catch(() => {chunk.forEach(item => {if(state.items.includes(item)) item.libraryStatus = "unknown";});render();}));
    } catch(error) {if (generation === state.generation) state.error = error?.message || (state.query ? "作品搜索失败，请重试。" : "推荐读取失败，请重试。");}
    finally {if (generation === state.generation) {state.loading = false;render();}}
  }
  function detailRuntime(value) {
    let values = value;
    if (typeof values === "string" && values.startsWith("[")) {
      try { values = JSON.parse(values); } catch (_) { return ""; }
    }
    const minutes = [...new Set((Array.isArray(values) ? values : [values]).map(Number).filter(value => Number.isInteger(value) && value > 0))];
    return minutes.length ? `${minutes.join(" / ")} 分钟` : "";
  }
  function detailStory(data) {
    const credits = data.credits || {}, overview = String(data.overview || "").trim(), tagline = String(data.tagline || "").trim();
    const regionNames = {China:"中国",Japan:"日本","South Korea":"韩国","United States of America":"美国","United States":"美国","United Kingdom":"英国","Hong Kong":"中国香港",Taiwan:"中国台湾",France:"法国",Germany:"德国",Italy:"意大利",Spain:"西班牙",Canada:"加拿大",Australia:"澳大利亚",India:"印度",Thailand:"泰国",Russia:"俄罗斯"};
    const facts = [[data.mediaType === "tv" ? "首播时间" : "上映时间", data.releaseDate], [data.mediaType === "tv" ? "单集片长" : "影片时长", detailRuntime(data.runtime)], ["制作地区", (data.countries || []).map(country=>regionNames[country] || country).join(" / ")]].filter(([,value]) => value);
    const people = [["导演", credits.directors], ["编剧", credits.writers], ["主创", credits.creators]].filter(([,values]) => values?.length);
    const hasInfo = Boolean(facts.length || people.length);
    return `<div class="discover-story-layout ${hasInfo ? "" : "discover-story-only"}"><section class="discover-story-card" aria-labelledby="discover-synopsis-heading"><h3 id="discover-synopsis-heading">剧情简介</h3>${tagline && tagline !== overview ? `<p class="discover-tagline">${esc(tagline)}</p>` : ""}<p id="discover-synopsis-text" class="discover-overview ${overview ? "" : "discover-overview-empty"}">${esc(overview || "当前来源暂未提供简介，可查看来源详情。")}</p><button type="button" class="discover-overview-toggle" data-overview-toggle aria-controls="discover-synopsis-text" aria-expanded="false" hidden>展开全文</button></section>${hasInfo ? `<aside class="discover-info-card" aria-labelledby="discover-info-heading"><h3 id="discover-info-heading">影片资料</h3>${facts.length ? `<dl class="discover-facts">${facts.map(([label,value])=>`<div><dt>${label}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl>` : ""}${people.length ? `<dl class="discover-credits">${people.map(([label,values])=>`<div><dt>${label}</dt><dd>${values.slice(0,12).map(value=>`<span class="discover-credit-name">${esc(value)}</span>`).join("")}</dd></div>`).join("")}</dl>` : ""}</aside>` : ""}</div>`;
  }
  function setupDetailOverview(container) {
    const overview = container.querySelector(".discover-overview"), button = container.querySelector("[data-overview-toggle]");
    let expanded = false;
    const update = () => {
      const lineHeight = parseFloat(window.getComputedStyle(overview).lineHeight);
      const overflowing = overview.scrollHeight > lineHeight * 6 + 2;
      overview.classList.toggle("is-collapsed", overflowing && !expanded);
      button.hidden = !overflowing;
      button.setAttribute("aria-expanded", String(expanded));
      button.textContent = expanded ? "收起简介" : "展开全文";
    };
    button.addEventListener("click", () => {expanded = !expanded;update();});
    const frame = window.requestAnimationFrame(update);
    const observer = typeof ResizeObserver !== "undefined" ? new ResizeObserver(update) : null;
    observer?.observe(overview);
    window.addEventListener("resize", update);
    return () => {window.cancelAnimationFrame(frame);observer?.disconnect();window.removeEventListener("resize", update);};
  }
  async function detail(item, subscribe = false) {
    if (!item) return;
    activeDetailClose?.();
    const modal = document.createElement("div"); modal.id = "discover-detail"; modal.className = "discover-modal";
    modal.innerHTML = `<section role="dialog" aria-modal="true" aria-label="影视详情" tabindex="-1"><div class="discover-detail-background" aria-hidden="true"></div><button class="discover-close" type="button" aria-label="关闭">×</button><div class="discover-detail-content"><p class="discover-detail-loading">正在读取《${esc(item.title)}》的资料…</p></div></section>`;
    let disposeArtwork = () => {}, disposeOverview = () => {};
    const previousFocus = document.activeElement;
    const scroller = root.closest(".main-content"), previousOverflow = scroller?.style.overflow;
    if(scroller)scroller.style.overflow="hidden";
    const close = () => {disposeArtwork();disposeOverview();modal.remove(); document.removeEventListener("keydown", onKey);if(scroller)scroller.style.overflow=previousOverflow;if(activeDetailClose===close)activeDetailClose=null;if(previousFocus?.isConnected)previousFocus.focus({preventScroll:true});};
    activeDetailClose=close;
    const onKey = event => {if(event.key === "Escape")close();if(event.key === "Tab") {const buttons=[...modal.querySelectorAll('button:not(:disabled),a[href]')];const first=buttons[0],last=buttons.at(-1);if(event.shiftKey && (document.activeElement === first || document.activeElement === modal.querySelector("[role=dialog]"))){event.preventDefault();last?.focus();}else if(!event.shiftKey && document.activeElement === last){event.preventDefault();first?.focus();}}};
    modal.addEventListener("click", event => {if(event.target === modal || event.target.closest(".discover-close")) close();});
    document.addEventListener("keydown",onKey);document.body.appendChild(modal);modal.querySelector("section").focus();
    const setBackground = value => {const image=artwork(value,"w500"), background=image ? `url(${JSON.stringify(image)})` : "none";modal.querySelector(".discover-detail-background").style.backgroundImage=background;modal.style.setProperty("--discover-artwork",background);};
    setBackground(item.posterUrl);
    let data = {...item}, error = "";
    if (item.tmdbId || item.bangumiId) try {const result=await inviteApiFetch("/api/discovery/detail",{method:"POST",body:JSON.stringify(item)});data={...data,...result.detail};} catch(_) {error="完整资料暂时无法读取，以下为卡片信息。";}
    if (!modal.isConnected) return;
    setBackground(data.posterUrl);
    const poster=artwork(data.posterUrl,"w500"), credits=data.credits || {}, canSubscribe=Boolean(data.tmdbId && data.year && mpReady());
    const originalTitle = String(data.originalTitle || "").trim();
    const showOriginalTitle = originalTitle && originalTitle.replace(/\s/g, "").toLocaleLowerCase() !== String(data.title || "").replace(/\s/g, "").toLocaleLowerCase();
    const official=data.tmdbId ? `https://www.themoviedb.org/${data.mediaType}/${encodeURIComponent(data.tmdbId)}` : data.bangumiId ? `https://bgm.tv/subject/${encodeURIComponent(data.bangumiId)}` : "";
    const cast = data.castMembers?.length ? data.castMembers : (credits.cast || []).map(name=>({name}));
    modal.querySelector(".discover-detail-content").innerHTML=`<div class="discover-detail-hero">${poster ? `<img data-artwork="${esc(poster)}" alt="${esc(data.title)}">` : ""}<div><p class="discover-eyebrow">${typeLabel(data)} · ${esc(data.year || "年份待定")}</p><h2>${esc(data.title)}</h2>${showOriginalTitle ? `<p class="discover-original-title">${esc(originalTitle)}</p>` : ""}<div class="discover-detail-meta">${Number(data.rating)>0 ? `<span class="discover-detail-score" aria-label="评分 ${Number(data.rating).toFixed(1)} 分"><span aria-hidden="true">★</span> ${Number(data.rating).toFixed(1)}<small>评分</small></span>` : ""}${(data.genres || []).map(genre=>`<span class="discover-genre">${esc(genre)}</span>`).join("")}</div><span class="discover-library ${item.libraryStatus || "unknown"}">${libraryLabel(item)}</span>${official ? `<a href="${esc(official)}" target="_blank" rel="noopener noreferrer">查看来源详情 ↗</a>` : ""}<div class="discover-detail-actions"><button type="button" data-resource ${!mpReady() ? "disabled" : ""}>搜索资源</button><button type="button" class="primary-btn" data-confirm-subscribe ${!canSubscribe ? "disabled" : ""}>${subscribe ? "确认订阅" : "订阅到 MoviePilot"}</button></div><p class="discover-action-help">${canSubscribe ? "订阅使用当前 MoviePilot 规则；电视剧需再选择季。" : "连接 MoviePilot 并确认 TMDB 身份后可搜索资源和订阅。"}</p></div></div><div class="discover-detail-body">${error ? `<p class="discover-warning">${error}</p>` : ""}${detailStory(data)}<section class="discover-detail-section"><h3>演员阵容<span>${cast.length ? `${cast.length} 位` : ""}</span></h3>${cast.length ? `<div class="discover-cast-row">${cast.map(person=>`<article class="discover-cast-card"><span class="discover-person-image"><i aria-hidden="true">${esc(person.name.slice(0,1))}</i>${person.profileUrl ? `<img data-artwork="${esc(artwork(person.profileUrl,"w185"))}" alt="${esc(person.name)}">` : ""}</span><strong title="${esc(person.name)}">${esc(person.name)}</strong><small title="${esc(person.character || "")}">${esc(person.character || "角色信息未提供")}</small></article>`).join("")}</div>` : `<p class="discover-section-empty">当前来源暂未提供演员资料。</p>`}</section>${relatedSection(data,"recommendations","推荐内容")}${relatedSection(data,"similar","相似影视")}</div>`;
    disposeOverview = setupDetailOverview(modal);
    disposeArtwork = loadDetailArtwork(modal.querySelector("[role=dialog]"));
    modal.querySelectorAll("[data-related]").forEach(button=>button.addEventListener("click",()=>detail(data[button.dataset.group]?.[Number(button.dataset.related)])));
    modal.querySelector("[data-resource]").addEventListener("click",()=>{close();openMoviePilotResources(data,item);});
    modal.querySelector("[data-confirm-subscribe]").addEventListener("click",()=>{close();openMoviePilotSubscribeConfirm(data,item);});
  }
  root.innerHTML = `<p class="discover-mp-note">MoviePilot 尚未连接，资源搜索和订阅暂不可用。<button type="button" data-mp-settings>连接 MoviePilot →</button></p><div class="discover-controls"><div class="discover-search-toolbar"><form class="discover-search"><input name="query" placeholder="搜索片名、片名＋年份或 TMDB 编号" aria-label="搜索作品" maxlength="100"><button type="submit" class="primary-btn">搜索</button><button type="button" data-reset>重置</button></form><div class="discover-heading-actions"><button type="button" class="ghost-btn" data-management>订阅与任务</button><button type="button" class="ghost-btn" data-refresh><img src="assets/icons/refresh.svg" alt="" width="17" height="17">刷新推荐</button></div></div><nav class="discover-sources" aria-label="推荐来源"></nav><div class="discover-filters"></div></div><div class="discover-results-toolbar"><span class="discover-count" role="status"></span><label>入库状态<select data-status aria-label="入库状态"><option value="all">全部作品</option><option value="owned">已入库</option><option value="missing">未入库</option><option value="unknown">未核对</option></select></label></div><p class="discover-scope-note">入库筛选作用于已加载作品；未核对表示暂无可靠入库结论。搜索作品统一调用 MoviePilot。</p><div class="discover-notice" role="alert" hidden></div><div class="discover-grid"></div><div class="discover-empty" role="status">正在准备推荐内容…</div><div class="discover-pagination" role="status" hidden></div>`;
  renderSources();renderFilters();
  root.querySelector("form").addEventListener("submit",event=>{event.preventDefault();state.query=root.querySelector("input").value.trim();renderSources();renderFilters();load();});
  root.addEventListener("change",event=>{const name=event.target.dataset.filter;if(name){if(name==="searchType"){state.searchType=event.target.value;}else if(name==="type"){state.type=event.target.value;state.filters.genre="";renderFilters();}else state.filters[name]=event.target.value;load();}if(event.target.matches("[data-status]")){state.status=event.target.value;render();}});
  root.addEventListener("click",event=>{
    const button=event.target.closest("button");if(!button)return;
    if(button.dataset.source){state.source=button.dataset.source;state.filters={};state.query="";root.querySelector("input").value="";renderSources();renderFilters();load();}
    if(button.hasAttribute("data-reset")){state.filters={};state.query="";state.status="all";root.querySelector("input").value="";root.querySelector("[data-status]").value="all";renderSources();renderFilters();load();}
    if(button.hasAttribute("data-refresh") || button.hasAttribute("data-retry"))load();
    if(button.hasAttribute("data-management")){appState.taskCenterTab="moviepilot";switchView("task-center");}
    if(button.hasAttribute("data-mp-settings"))switchView("ai-config");
    if(button.hasAttribute("data-settings"))switchView(state.source === "tmdb" || state.source.includes("bangumi") ? "network-services" : "ai-config");
    if(button.hasAttribute("data-detail"))detail(state.items[Number(button.dataset.detail)]);
    if(button.hasAttribute("data-subscribe"))detail(state.items[Number(button.dataset.subscribe)],true);
  });
  window.VMDiscovery={openDetail:detail,loadArtwork:loadDetailArtwork};
  function autoLoad() {
    if(appState.activeView!=="discover" || state.loading || state.error || !state.hasMore || activeDetailClose)return;
    if(state.status!=="all" && !state.items.some(item=>(item.libraryStatus || "unknown")===state.status))return;
    const sentinel=root.querySelector(".discover-pagination"), bounds=sentinel.getBoundingClientRect();
    const container=root.closest(".main-content"), viewport=container?.getBoundingClientRect();
    if(bounds.top < Math.min(window.innerHeight,viewport?.bottom || window.innerHeight)+260 && bounds.bottom>0)load(true);
  }
  root.closest(".main-content")?.addEventListener("scroll",autoLoad,{passive:true});
  window.addEventListener("scroll",autoLoad,{passive:true});
  window.addEventListener("resize",autoLoad,{passive:true});
  if("IntersectionObserver" in window)new IntersectionObserver(autoLoad,{root:root.closest(".main-content"),rootMargin:"260px"}).observe(root.querySelector(".discover-pagination"));
  function ensureLoaded(){if(appState.activeView !== "discover" || !isAdminReady())return;availability();if(!state.loaded && !state.loading)load();}
  document.addEventListener("vistamirror:moviepilot-configchange",()=>{render();availability();});document.addEventListener("adaptive:viewchange",ensureLoaded);window.addEventListener("vistamirror:auth-ready",ensureLoaded);ensureLoaded();
})();
