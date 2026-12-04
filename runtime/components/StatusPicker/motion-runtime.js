// Generated from motion-runtime.ts.








export const clamp = (value        , min = 0, max = 1) => Math.min(max, Math.max(min, value));
export const lerp = (from        , to        , progress        ) => from + (to - from) * progress;

export function spring(value        , stiffness        , damping        )         {
  return { value, target: value, velocity: 0, stiffness, damping };
}

export function snap(state        , value = state.target) {
  state.value = state.target = value;
  state.velocity = 0;
}

export function stepSpring(state        , delta        )          {
  if (state.value === state.target && state.velocity === 0) return false;
  const steps = delta > .012 ? 2 : 1;
  const dt = delta / steps;
  for (let index = 0; index < steps; index++) {
    state.velocity += (-state.stiffness * (state.value - state.target) - state.damping * state.velocity) * dt;
    state.value += state.velocity * dt;
  }
  if (Math.abs(state.value - state.target) < .002 && Math.abs(state.velocity) < .01) {
    snap(state);
    return false;
  }
  return true;
}

export function createMotionRuntime(win        , springs          , render            ) {
  let reduced = false;
  let disposed = false;
  let frame = 0;
  let previous = 0;

  function tick(now        ) {
    frame = 0;
    const delta = clamp(previous ? (now - previous) / 1000 : .016, .001, .05);
    previous = now;
    let active = false;
    for (const state of springs) if (stepSpring(state, delta)) active = true;
    render();
    if (active) schedule();
    else previous = 0;
  }

  function schedule() {
    if (disposed) return;
    if (reduced) {
      for (const state of springs) snap(state);
      render();
    } else if (!frame) frame = win.requestAnimationFrame(tick);
  }

  return {
    schedule,
    setReduced(value         ) {
      reduced = value;
      win.cancelAnimationFrame(frame);
      frame = previous = 0;
      schedule();
    },
    destroy() {
      disposed = true;
      win.cancelAnimationFrame(frame);
    },
  };
}
