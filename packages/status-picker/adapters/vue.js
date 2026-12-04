import { defineComponent, h, onMounted, onBeforeUnmount, ref, watch } from 'vue';
import { createStatusPicker } from '../StatusPickerEngine.js';

export const StatusPicker = defineComponent({
  name: 'StatusPicker',
  props: { options: Object },
  setup(props) {
    const host = ref(null);
    let instance;
    onMounted(() => { instance = createStatusPicker(host.value, props.options); });
    onBeforeUnmount(() => instance?.destroy());
    watch(() => props.options, options => instance?.update(options));
    return () => h('div', { ref: host });
  },
});
