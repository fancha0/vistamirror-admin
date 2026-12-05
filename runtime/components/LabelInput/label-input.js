/*
 * LabelInput, adapted for native HTML from Bencho's MIT-licensed Label input.
 * https://bencho.dev/blocks/label-input
 *
 * ONE THING MOVES. The outline is always whole; focus changes its ink and
 * opens the gap. The label is the event, and the line makes room for it.
 * The gap is two short paths across the notch, each retracted from the
 * middle outward by a negative dash offset.
 */
(() => {
  const svgNS = "http://www.w3.org/2000/svg";
  const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
  const labelScale = 0.78;
  // The stroke sits half a stroke inside the box so its edge is not clipped.
  const inset = 0.75;

  // Reuse VistaMirror's eye artwork, with the two states sharing one position.
  const eyeOutline = '<path d="M2.4 12c0 0 3.6-6.3 9.6-6.3S21.6 12 21.6 12s-3.6 6.3-9.6 6.3S2.4 12 2.4 12z" fill="currentColor" fill-opacity=".12" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"/><circle cx="12" cy="12" r="3.1" fill="currentColor"/>';
  const eyeIcon = (detail) => `<svg viewBox="0 0 24 24" aria-hidden="true" focusable="false">${eyeOutline}${detail}</svg>`;

  function LabelInput(root) {
    const label = root.querySelector(".vm-floating-label");
    const input = root.querySelector("input");
    const eye = root.querySelector(".lbi-eye");
    if (!label || !input || root.hasAttribute("data-lbi-ready")) return;
    const surface = input.closest(".password-field") || input;

    // The demo uses controlled values and suppresses the on-screen keyboard.
    // Real fields keep their native value, autofill, input type and keyboard.
    const nativeText = document.createElement("span");
    nativeText.className = "lbi-native-text";
    nativeText.append(...label.childNodes);
    const letters = document.createElement("span");
    letters.className = "lbi-letters";
    letters.setAttribute("aria-hidden", "true");
    // Stagger the hop by grapheme, retaining a single accessible label.
    const text = nativeText.textContent.trim();
    const graphemes = typeof Intl.Segmenter === "function"
      ? Array.from(new Intl.Segmenter().segment(text), ({ segment }) => segment)
      : Array.from(text);
    graphemes.forEach((letter, index) => {
      const glyph = document.createElement("span");
      glyph.className = "lbi-glyph";
      if (letter === "*") glyph.classList.add("lbi-required");
      glyph.style.setProperty("--lbi-order", index);
      glyph.textContent = letter;
      letters.append(glyph);
    });
    label.append(nativeText, letters);

    const ring = document.createElementNS(svgNS, "svg");
    ring.classList.add("lbi-ring");
    ring.setAttribute("aria-hidden", "true");
    ring.setAttribute("focusable", "false");
    const [right, left, gapL, gapR] = Array.from({ length: 4 }, () => {
      const path = document.createElementNS(svgNS, "path");
      ring.append(path);
      return path;
    });
    for (const gap of [gapL, gapR]) {
      gap.classList.add("lbi-gap");
      gap.setAttribute("pathLength", "1");
    }
    root.prepend(ring);

    let shown = false;
    let revealAnimation;
    const hiddenLabel = eye?.getAttribute("aria-label");
    const shownLabel = hiddenLabel?.replace(/^显示/, "隐藏");

    function setReveal(show, animate) {
      if (!eye || shown === show) return;
      shown = show;
      input.type = show ? "text" : "password";
      eye.dataset.show = String(show);
      eye.setAttribute("aria-label", show ? shownLabel : hiddenLabel);
      revealAnimation?.cancel();
      // The reveal passes through a soft blur instead of snapping between dots and letters.
      if (animate && !reducedMotion.matches && input.animate) {
        revealAnimation = input.animate(
          [{ filter: "blur(2px)", opacity: 0.65 }, { filter: "none", opacity: 1 }],
          { duration: 220, easing: "ease-out" }
        );
      }
    }

    if (eye) {
      eye.innerHTML = eyeIcon('<path d="M4.3 19.4 19.7 4.6" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round"/>') +
        eyeIcon('<circle cx="11.1" cy="10.9" r="1.1" fill="white"/>');
      // An eye click while typing keeps input focus. Tab still reaches the button.
      eye.addEventListener("pointerdown", (event) => {
        if (document.activeElement === input) event.preventDefault();
      });
      eye.addEventListener("click", () => {
        if (!input.disabled) setReveal(!shown, true);
      });
      input.addEventListener("blur", () => {
        if (!input.value) setReveal(false, false);
      });
      input.form?.addEventListener("reset", (event) => {
        queueMicrotask(() => {
          if (!event.defaultPrevented) setReveal(false, false);
        });
      });
      const syncDisabled = () => {
        eye.disabled = input.disabled;
        if (input.disabled) setReveal(false, false);
      };
      new MutationObserver(syncDisabled).observe(input, { attributes: true, attributeFilter: ["disabled"] });
      syncDisabled();
    }

    function redraw() {
      // Measure layout dimensions so the ring scales to the field without
      // stretching its corners, even while the login card itself animates.
      const width = surface.offsetWidth;
      const height = surface.offsetHeight;
      if (!width || !height) {
        setReveal(false, false);
        return;
      }
      root.setAttribute("data-lbi-ready", "");
      const radius = Math.min(parseFloat(getComputedStyle(surface).borderTopLeftRadius) || 0, height / 2, width / 2);

      // Keep the notch on the straight part of the top edge. Its width is
      // the measured label at its lifted scale, plus breathing room.
      const labelX = Math.max(12, radius + 2);
      root.style.setProperty("--lbi-x", `${labelX}px`);
      const x0 = Math.max(radius, labelX - 2);
      const x1 = Math.max(x0, Math.min(width - radius, labelX + label.offsetWidth * labelScale + 2));
      const notchMid = (x0 + x1) / 2;
      const arc = radius - inset;
      const end = width - inset;
      const bottom = height - inset;
      const mid = width / 2;

      ring.setAttribute("viewBox", `0 0 ${width} ${height}`);
      // Each half goes from the notch round a side to the middle of the bottom.
      right.setAttribute("d", arc > 0
        ? `M${x1},${inset} H${width - radius} A${arc},${arc} 0 0 1 ${end},${radius} V${height - radius} A${arc},${arc} 0 0 1 ${width - radius},${bottom} H${mid}`
        : `M${x1},${inset} H${end} V${bottom} H${mid}`);
      left.setAttribute("d", arc > 0
        ? `M${x0},${inset} H${radius} A${arc},${arc} 0 0 0 ${inset},${radius} V${height - radius} A${arc},${arc} 0 0 0 ${radius},${bottom} H${mid}`
        : `M${x0},${inset} H${inset} V${bottom} H${mid}`);
      gapL.setAttribute("d", `M${notchMid},${inset} H${x0}`);
      gapR.setAttribute("d", `M${notchMid},${inset} H${x1}`);
      if (eye) eye.hidden = false;
    }

    const observer = new ResizeObserver(redraw);
    observer.observe(surface);
    observer.observe(label);
    redraw();
  }

  document.querySelectorAll("[data-label-input]").forEach(LabelInput);
})();
