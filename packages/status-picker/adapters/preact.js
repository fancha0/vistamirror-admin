import { h } from 'preact';
import { useEffect, useRef } from 'preact/hooks';
import { createStatusPicker } from '../StatusPickerEngine.js';

export function StatusPicker({ options, className }) {
  const host = useRef(null), picker = useRef(null);
  useEffect(() => {
    const instance = createStatusPicker(host.current);
    picker.current = instance;
    return () => { instance.destroy(); picker.current = null; };
  }, []);
  useEffect(() => { picker.current?.update(options); }, [options]);
  return h('div', { ref: host, class: className });
}
