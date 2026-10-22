const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { runInNewContext } = require('node:vm');
const source = readFileSync(require('node:path').join(__dirname, '../runtime/infra.js'), 'utf8');

for (const status of ['success', 'failed']) {
  test(`completion ${status} retains other update candidates and refreshes inventory`, () => {
    const state = {
      activeHostId: 'local', dockerTab: 'containers', activeUpdateKeys: '',
      summary: { operations: [{ id: 'task', hostId: 'local', target: 'cms', action: 'container_update', status }] },
      opSeen: { task: 'running' }, imageUpdates: { cms: { updateAvailable: true }, emby: { updateAvailable: true } },
      updateSequence: 3, updateChecking: true,
    };
    let refreshed = 0;
    const render = runInNewContext(source.slice(source.indexOf('  function renderOperations('), source.indexOf('  function scheduleOperationPoll(')) + '\nrenderOperations', {
      clearTimeout, state, $: () => null, activeView: () => 'infra-docker', toast: () => {},
      renderDocker: () => {}, updateProgressStrip: () => {}, scheduleOperationPoll: () => {},
      renderUpdateToolbar: () => {}, loadDockerInventory: async force => { assert.equal(force, true); refreshed++; },
    });
    render();
    assert.equal(state.imageUpdates.emby.updateAvailable, true);
    assert.equal(Boolean(state.imageUpdates.cms), status === 'failed');
    assert.equal(state.updateSequence, 4);
    assert.equal(state.updateChecking, false);
    assert.equal(refreshed, 1);
    render();
    assert.equal(refreshed, 1, 'same terminal state does not repeatedly reset detection');
  });
}
