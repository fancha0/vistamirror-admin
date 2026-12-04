import { createEffect, createComponent, onCleanup, onMount } from 'solid-js';
import { Dynamic } from 'solid-js/web';
import { createStatusPicker } from '../StatusPickerEngine.js';

export function StatusPicker(props) {
  let host;
  let instance;
  onMount(() => { instance = createStatusPicker(host, props.options); });
  createEffect(() => { const options = props.options; instance?.update(options); });
  onCleanup(() => instance?.destroy());
  return createComponent(Dynamic, { component: 'div', ref: node => { host = node; } });
}
