const { test } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { runInNewContext } = require('node:vm');
const source = readFileSync(require('node:path').join(__dirname, '../runtime/infra.js'), 'utf8');
function harness() {
  const root = { innerHTML: '', scrollTop: 125, contains: () => false };
  const count = {}, live = {};
  const state = { activityQuery: '', activityFilter: 'all', activityExpanded: new Set() };
  const helpers = runInNewContext(source.slice(source.indexOf('  function activityMarkup('), source.indexOf('  function renderOperations(')) + '\n({activityMarkup, renderActivityRecords})', {
    state, Date, document: { activeElement: null },
    esc: value => String(value ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/"/g, '&quot;'),
    empty: value => value,
    formatTime: value => value || '—', hostById: () => ({name: '飞牛'}),
    $: selector => ({'#infra-docker-operations': root, '#infra-activity-result-count': count, '#infra-operation-live': live}[selector]), $$: () => []
  });
  return { ...helpers, state, root, count, live };
}
const rows = [
  {id: 'done', target: 'emby', status: 'success', action: 'container_update', createdAt: '2026-10-05T12:00:00Z', finishedAt: '2026-10-05T12:01:00Z'},
  {id: 'running', target: 'cms', status: 'running', action: 'container_update', createdAt: '2026-10-05T10:00:00Z', progress: {step: '拉取镜像', percent: 42}},
  {id: 'failed', target: 'clash', status: 'failed', action: 'container_update', error: '网络不可达', createdAt: '2026-10-05T11:00:00Z'}
];
test('prioritizes active tasks, retains scroll and switches polling label', () => {
  const h = harness(); h.renderActivityRecords(rows);
  assert.ok(h.root.innerHTML.indexOf('data-activity-record="running"') < h.root.innerHTML.indexOf('data-activity-record="done"'));
  assert.equal(h.root.scrollTop, 125); assert.equal(h.live.textContent, '每 2 秒刷新');
});
test('combines failure filter and error search without changing records', () => {
  const h = harness(); h.state.activityFilter = 'failed'; h.state.activityQuery = '网络'; h.renderActivityRecords(rows);
  assert.match(h.root.innerHTML, /clash/); assert.doesNotMatch(h.root.innerHTML, /data-activity-record="done"/);
  assert.match(h.count.textContent, /1 \/ 3/);
  h.state.activityQuery = '不存在'; h.renderActivityRecords(rows); assert.match(h.root.innerHTML, /没有符合条件/);
});
test('escapes server text, restores details and limits retry to failed container updates', () => {
  const h = harness(); h.state.activityExpanded.add('failed');
  const html = h.activityMarkup({...rows[2], error: '<script>bad</script>', logs: ['<img src=x>']});
  assert.match(html, / open>/); assert.match(html, /&lt;script>/); assert.doesNotMatch(html, /<img/); assert.match(html, /retry-activity/);
  assert.doesNotMatch(h.activityMarkup({...rows[2], action: 'compose_update'}), /retry-activity/);
  assert.match(h.activityMarkup(rows[1]), /42%/); assert.match(h.activityMarkup(rows[1]), /拉取镜像/);
});
