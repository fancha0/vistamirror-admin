<script>
  import { onMount } from 'svelte';
  import { createStatusPicker } from '../StatusPickerEngine.js';

  let { options } = $props();
  let host;
  let picker = $state();

  onMount(() => {
    const instance = createStatusPicker(host, options);
    picker = instance;
    return () => instance.destroy();
  });
  $effect(() => { picker?.update(options); });
</script>

<div bind:this={host}></div>
