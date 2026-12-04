export type Status = 'online' | 'focus' | 'dnd';

export interface StatusPickerOptions {
  status?: Status;
  open?: boolean;
  height?: number | string;
  reducedMotion?: boolean;
  onStatusChange?(status: Status): void;
}

export interface ActionDescriptor {
  id: string;
  label: string;
  icon?: Status | 'start' | 'restart' | 'update' | 'stop';
  ariaLabel?: string;
  disabled?: boolean;
  reason?: string;
}

export interface PickerEngineOptions extends StatusPickerOptions {
  actions?: [ActionDescriptor, ActionDescriptor, ActionDescriptor];
  disabled?: boolean;
  keepTriggerFocus?: boolean;
  resetSelection?: boolean;
  compact?: boolean;
  closedColor?: string;
  expandLeft?: boolean;
  tooltipBelow?: boolean;
  onOpenChange?(open: boolean, returnFocus: boolean): void;
  onAction?(id: string): void;
  onActionMotionEnd?(id: string): void;
}

export interface StatusPickerInstance {
  update(options?: PickerEngineOptions): void;
  open(): void;
  close(): void;
  focus(): void;
  destroy(): void;
}

export function createStatusPicker(host: HTMLElement, options?: PickerEngineOptions): StatusPickerInstance;
