'use client';

import { useEffect, useRef } from 'react';
import { createStatusPicker } from './StatusPickerEngine.js';
import type { StatusPickerInstance, StatusPickerOptions } from './StatusPickerEngine.js';

export type { Status, StatusPickerOptions } from './StatusPickerEngine.js';

export function StatusPicker({ options, className }: { options?: StatusPickerOptions; className?: string }) {
  const host = useRef<HTMLDivElement>(null);
  const picker = useRef<StatusPickerInstance | null>(null);

  useEffect(() => {
    const instance = createStatusPicker(host.current!);
    picker.current = instance;
    return () => { instance.destroy(); picker.current = null; };
  }, []);
  useEffect(() => { picker.current?.update(options); }, [options]);

  return <div ref={host} className={className} />;
}
