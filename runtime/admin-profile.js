(function mountAdminProfile() {
  "use strict";

  const $ = id => document.getElementById(id);
  const dialog = $("admin-profile-dialog");
  const entry = $("profile-open-settings");
  if (!dialog || !entry) return;

  const trigger = $("profile-menu-btn");
  const navAvatar = $("profile-nav-avatar");
  const menu = $("profile-menu-panel");
  const tabs = [$("profile-tab-basics"), $("profile-tab-security")];
  const panels = [$("profile-panel-basics"), $("profile-panel-security")];
  const nickname = $("profile-nickname");
  const preview = $("profile-avatar-preview");
  const picker = $("profile-avatar-file");
  const presets = $("profile-avatar-presets");
  const status = $("profile-save-status");
  const basics = $("profile-basics-submit");
  const security = $("admin-credential-submit");
  const DEFAULT = { kind: "preset", id: "default" };
  const MAX_AVATAR_BYTES = 2 * 1024 * 1024;
  const MAX_NICKNAME = 24;

  const svg = markup => `data:image/svg+xml,${encodeURIComponent(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 48 48">${markup}</svg>`)}`;
  const art = { default: navAvatar.getAttribute("src") };
  const choices = [
    { id: "sky", name: "晴空", bg: "#e2edff", cloth: "#537dcc", skin: "#f2c39f", hairColor: "#28364e", hair: "M13 22c-1-8 3-14 11-14s12 5 11 13l-5-2-5-5c-3 4-7 6-12 8Z" },
    { id: "breeze", name: "微风", bg: "#eee6fb", cloth: "#8c6ac0", skin: "#efc8b8", hairColor: "#563d48", hair: "M13 30V19c0-8 4-12 11-12 8 0 12 5 12 13v10l-6 2v-9c0-6-1-8-6-8-4 3-7 4-7 10v7Z" },
    { id: "sun", name: "暖阳", bg: "#fff0dd", cloth: "#bc7847", skin: "#c98b65", hairColor: "#493845", hair: "M14 22c-4-5-1-10 2-11 1-4 6-5 8-3 4-3 9 0 9 2 5 3 5 8 1 12l-4-4c-3 2-7 0-9-1Z" },
    { id: "night", name: "星夜", bg: "#e7e8f7", cloth: "#7577a6", skin: "#edb69f", hairColor: "#2c314d", hair: "M13 23c-1-9 3-15 11-15s13 6 11 14c-4-1-7-4-8-7-4 5-9 5-14 8Z" },
    { id: "mint", name: "薄荷", bg: "#e1f4ed", cloth: "#438e7c", skin: "#edc4a1", hairColor: "#5a4039", hair: "M13 22c-2-6 1-12 7-13 6-3 13 0 14 6 2 3 1 7 0 9l-4-4-5-5c-5 1-5 4-12 7Z M29 10a6 6 0 1 1 10-3 6 6 0 0 1-10 3Z" },
  ];

  for (const option of choices) {
    const { id, name, bg, cloth, skin, hairColor, hair } = option;
    const glasses = id === "night" ? '<g fill="none" stroke="#343950" stroke-width="1"><rect x="16.7" y="20" width="6.1" height="4.5" rx="1.2"/><rect x="25.2" y="20" width="6.1" height="4.5" rx="1.2"/><path d="M22.8 22h2.4"/></g>' : "";
    art[id] = svg(`<circle cx="24" cy="24" r="24" fill="${bg}"/><path d="M6.8 40c1.5-6 7-9.5 17.2-9.5S39.7 34 41.2 40a23.4 23.4 0 0 1-34.4 0Z" fill="${cloth}"/><path d="M20.5 28h7v4.7a5 5 0 0 1-7 0Z" fill="${skin}"/><circle cx="24" cy="21.5" r="9.2" fill="${skin}"/><path d="${hair}" fill="${hairColor}"/><g fill="#453638"><circle cx="20.4" cy="22" r=".85"/><circle cx="27.6" cy="22" r=".85"/></g>${glasses}<path d="M22.3 25.6c.9 1 2.5 1 3.4 0" fill="none" stroke="#9e574a" stroke-width=".9" stroke-linecap="round"/>`);
    const button = document.createElement("button");
    button.type = "button";
    button.className = "profile-preset";
    button.dataset.preset = id;
    button.setAttribute("aria-pressed", "false");
    const image = Object.assign(document.createElement("img"), { className: "profile-avatar", alt: "", src: art[id] });
    const label = Object.assign(document.createElement("span"), { textContent: name });
    button.append(image, label);
    presets.append(button);
  }

  let saved = null;
  let avatarDraft = null;
  let localAvatar = "";
  let selectedFile = null;
  let fileChoice = 0;
  let selectingFile = false;
  let activeTab = 0;
  let readTask = null;
  let saveTask = null;
  let credentialsTask = null;
  let credentialMetaLoaded = false;
  let restoreFocus = true;

  function message(text = "", state = "") {
    status.textContent = text;
    status.dataset.state = state;
  }

  function avatarSource(avatar) {
    if (avatar?.kind === "upload" && /^\/api\/auth\/profile\/avatar(?:\?v=[a-f0-9]+)?$/.test(avatar.url || "")) return avatar.url;
    return Object.hasOwn(art, avatar?.id) ? art[avatar.id] : art.default;
  }

  function setImage(image, source) {
    if (image.getAttribute("src") !== source) image.src = source;
  }

  function renderTopbar() {
    $("profile-menu-name").textContent = saved?.nickname || saved?.username || appState.authUser || "VistaMirror";
    setImage(navAvatar, avatarSource(saved?.avatar));
  }

  function editable() { return Boolean(saved?.editable && !readTask && !saveTask && !selectingFile); }
  function draftChanges() {
    return nickname.value.trim() !== (saved?.nickname || "") || Boolean(avatarDraft && (avatarDraft.kind === "upload" || saved?.avatar?.kind !== "preset" || avatarDraft.id !== saved.avatar.id));
  }

  function renderBasics() {
    setImage(preview, localAvatar || avatarSource(avatarDraft || saved?.avatar));
    const available = editable();
    const length = Array.from(nickname.value.trim()).length;
    $("profile-avatar-field").disabled = !available;
    nickname.disabled = !available;
    nickname.setAttribute("aria-invalid", String(length > MAX_NICKNAME));
    $("profile-nickname-count").textContent = `${length} / ${MAX_NICKNAME}`;
    $("profile-login-name").textContent = saved?.username || appState.authUser || "—";
    $("profile-account-role").textContent = saved?.role || "管理员";
    basics.disabled = !available || !draftChanges() || length > MAX_NICKNAME;
    basics.textContent = saveTask ? "正在保存…" : "保存修改";
    for (const button of presets.children) {
      const selected = avatarDraft || saved?.avatar;
      button.setAttribute("aria-pressed", String(selected?.kind === "preset" && selected.id === button.dataset.preset));
    }
  }

  function clearFile() {
    fileChoice++;
    selectingFile = false;
    if (localAvatar) URL.revokeObjectURL(localAvatar);
    localAvatar = "";
    selectedFile = null;
    picker.value = "";
  }

  function setDraftFromSaved() {
    clearFile();
    avatarDraft = null;
    nickname.value = saved?.nickname || "";
    renderBasics();
  }

  function isExpired(error) {
    if (error?.status !== 401 || error?.payload?.error !== "unauthorized") return false;
    onUnauthorizedDetected();
    return true;
  }

  function readProfile() {
    if (readTask) return readTask.promise;
    const controller = new AbortController();
    const task = { controller };
    readTask = task;
    task.promise = (async () => {
      try {
        const result = await inviteApiFetch("/api/auth/profile", { signal: controller.signal, cache: "no-store" });
        if (controller.signal.aborted) return false;
        if (!result?.profile || typeof result.profile !== "object") throw Error("未收到个人资料。");
        saved = result.profile;
        renderTopbar();
        if (dialog.open) message(saved.editable ? "资料已同步" : "请启用后台登录鉴权后修改资料。", saved.editable ? "success" : "");
        return true;
      } catch (error) {
        if (!controller.signal.aborted && !isExpired(error) && dialog.open) message(error.message || "读取资料失败，请重新打开后重试。", "error");
        return false;
      } finally {
        if (readTask === task) readTask = null;
      }
    })();
    return task.promise;
  }

  async function readCredentials() {
    if (credentialsTask || credentialMetaLoaded) return;
    if (!appState.authEnabled) {
      setAdminCredentialFeedback("请启用后台登录鉴权后更新凭据。", "warning");
      return;
    }
    const request = new AbortController();
    credentialsTask = request;
    setAdminCredentialFeedback("正在读取账号安全设置…");
    const ok = await loadAdminCredentialMeta({ signal: request.signal });
    if (credentialsTask !== request) return;
    credentialsTask = null;
    credentialMetaLoaded = ok;
    if (ok && appState.adminCredentialMeta?.allowUpdate) {
      $("admin-credential-next-username").value = appState.adminCredentialMeta.username || "";
      setAdminCredentialFeedback("");
    }
  }

  function switchTab(index, { focus = false, load = true } = {}) {
    if (saveTask || appState.adminCredentialLoading) return;
    activeTab = index;
    tabs.forEach((tab, i) => {
      tab.setAttribute("aria-selected", String(i === index));
      tab.tabIndex = i === index ? 0 : -1;
      panels[i].hidden = i !== index;
    });
    basics.hidden = index !== 0;
    security.hidden = index !== 1;
    status.hidden = index !== 0;
    if (focus) tabs[index].focus();
    if (index === 1 && load) void readCredentials();
  }

  function clearSecurity() {
    credentialsTask?.abort();
    credentialsTask = null;
    credentialMetaLoaded = false;
    $("admin-credential-form").reset();
    for (const id of ["admin-credential-current-password", "admin-credential-next-username", "admin-credential-next-password", "admin-credential-confirm-password", "admin-credential-submit"]) $(id).disabled = true;
    $("admin-credential-env-hint").hidden = true;
    $("admin-credential-current-username").value = saved?.username || appState.authUser || "—";
    setAdminCredentialFeedback("");
  }

  async function openDialog() {
    if (!isAdminReady() || dialog.open) return;
    closeProfileMenu();
    message("正在读取资料…");
    switchTab(0, { load: false });
    clearSecurity();
    const request = readProfile();
    setDraftFromSaved();
    restoreFocus = true;
    dialog.showModal();
    tabs[0].focus();
    if (await request) {
      if (dialog.open) setDraftFromSaved();
    } else if (dialog.open) {
      renderBasics();
      basics.disabled = true;
      nickname.disabled = true;
      $("profile-avatar-field").disabled = true;
    }
  }

  function requestClose() {
    if (!saveTask && !appState.adminCredentialLoading) dialog.close();
  }

  entry.addEventListener("click", openDialog);
  $("profile-dialog-close").addEventListener("click", requestClose);
  $("profile-dialog-cancel").addEventListener("click", requestClose);
  dialog.addEventListener("cancel", event => { event.preventDefault(); requestClose(); });
  dialog.addEventListener("click", event => {
    if (event.target !== dialog) return;
    const box = dialog.getBoundingClientRect();
    if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) requestClose();
  });
  dialog.addEventListener("close", () => {
    clearSecurity();
    setDraftFromSaved();
    if (restoreFocus && isAdminReady()) trigger.focus();
  });

  tabs.forEach((tab, index) => {
    tab.addEventListener("click", () => switchTab(index));
    tab.addEventListener("keydown", event => {
      if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
      event.preventDefault();
      switchTab(event.key === "Home" ? 0 : event.key === "End" ? 1 : 1 - index, { focus: true });
    });
  });

  function selectPreset(id) {
    if (!editable()) return;
    clearFile();
    avatarDraft = { kind: "preset", id };
    message("");
    renderBasics();
  }
  presets.addEventListener("click", event => {
    const button = event.target.closest("[data-preset]");
    if (button) selectPreset(button.dataset.preset);
  });
  $("profile-avatar-default").addEventListener("click", () => selectPreset("default"));
  $("profile-avatar-upload").addEventListener("click", () => picker.click());
  picker.addEventListener("change", async () => {
    const file = picker.files[0];
    picker.value = "";
    if (!file || !editable()) return;
    if (file.size > MAX_AVATAR_BYTES) { message("头像文件不能超过 2 MB。", "error"); return; }
    if (file.type ? !/^image\/(?:jpeg|png|webp)$/.test(file.type) : !/\.(?:jpe?g|png|webp)$/i.test(file.name)) {
      message("头像仅支持 JPG、PNG 和 WebP。", "error");
      return;
    }
    const ticket = ++fileChoice;
    selectingFile = true;
    renderBasics();
    const url = URL.createObjectURL(file);
    const image = new Image();
    image.src = url;
    try {
      await image.decode();
      if (ticket !== fileChoice || !dialog.open) { URL.revokeObjectURL(url); return; }
      if (localAvatar) URL.revokeObjectURL(localAvatar);
      localAvatar = url;
      selectedFile = file;
      avatarDraft = { kind: "upload" };
      message("头像已选，保存后生效。");
    } catch {
      URL.revokeObjectURL(url);
      if (ticket === fileChoice) message("无法预览这张图片，请选择有效图片。", "error");
    } finally {
      if (ticket === fileChoice) { selectingFile = false; renderBasics(); }
    }
  });
  nickname.addEventListener("input", () => {
    message(Array.from(nickname.value.trim()).length > MAX_NICKNAME ? `昵称最多 ${MAX_NICKNAME} 个字符。` : "", "error");
    renderBasics();
  });

  function base64(file) {
    return new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onload = () => resolve(String(reader.result).split(",", 2)[1]);
      reader.onerror = () => reject(Error("无法读取头像文件。"));
      reader.readAsDataURL(file);
    });
  }

  $("profile-basics-form").addEventListener("submit", async event => {
    event.preventDefault();
    if (!editable() || !draftChanges() || Array.from(nickname.value.trim()).length > MAX_NICKNAME) return;
    const controller = new AbortController();
    saveTask = controller;
    message("正在保存资料…");
    renderBasics();
    try {
      const avatar = avatarDraft?.kind === "upload" ? { kind: "upload", data: await base64(selectedFile) } : avatarDraft || { kind: "keep" };
      if (controller.signal.aborted) return;
      const result = await inviteApiFetch("/api/auth/profile", {
        method: "POST", body: JSON.stringify({ nickname: nickname.value.trim(), avatar }), signal: controller.signal,
      });
      if (controller.signal.aborted) return;
      if (!result?.profile || typeof result.profile !== "object") throw Error("未收到保存结果，请稍后重试。");
      saved = result.profile;
      renderTopbar();
      setDraftFromSaved();
      message("资料已同步", "success");
    } catch (error) {
      if (!controller.signal.aborted && !isExpired(error)) message(error.message || "保存失败，请稍后重试。", "error");
    } finally {
      if (saveTask === controller) { saveTask = null; renderBasics(); }
    }
  });

  for (const image of [preview, navAvatar]) {
    image.addEventListener("error", () => setImage(image, art.default));
  }

  trigger.addEventListener("click", event => {
    if (event.detail === 0 && !menu.hidden) entry.focus();
  });
  trigger.addEventListener("keydown", event => {
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      openProfileMenu();
      const items = [...menu.querySelectorAll('[role="menuitem"]')].filter(button => !button.hidden);
      (event.key === "ArrowUp" ? items.at(-1) : items[0])?.focus();
    } else if (event.key === "Escape") closeProfileMenu();
  });
  menu.addEventListener("keydown", event => {
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      closeProfileMenu();
      trigger.focus();
      return;
    }
    if (!["ArrowDown", "ArrowUp", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    const items = [...menu.querySelectorAll('[role="menuitem"]')].filter(button => !button.hidden);
    const index = items.indexOf(document.activeElement);
    const next = event.key === "Home" ? 0 : event.key === "End" ? items.length - 1
      : (index + (event.key === "ArrowDown" ? 1 : -1) + items.length) % items.length;
    items[next]?.focus();
  });
  trigger.closest(".profile-menu")?.addEventListener("focusout", event => {
    if (event.relatedTarget && !trigger.closest(".profile-menu").contains(event.relatedTarget)) closeProfileMenu();
  });

  function authReady() {
    renderTopbar();
    void readProfile();
  }
  window.addEventListener("vistamirror:auth-ready", authReady);
  window.addEventListener("vistamirror:auth-lock", () => {
    restoreFocus = false;
    readTask?.controller.abort();
    readTask = null;
    saveTask?.abort();
    saveTask = null;
    saved = null;
    clearSecurity();
    setDraftFromSaved();
    message("");
    if (dialog.open) dialog.close();
    $("profile-menu-name").textContent = "VistaMirror";
    setImage(navAvatar, art.default);
  });
  if (isAdminReady()) authReady();
})();
