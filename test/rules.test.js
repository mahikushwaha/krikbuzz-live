import test from 'node:test';
import assert from 'node:assert';
import { bucketOf, points, grounded } from '../rules.js';
test('buckets and points', () => {
  assert.deepEqual([5, 6, 10, 11].map(bucketOf), ['0-5', '6-10', '6-10', '11+']);
  assert.deepEqual(['0-5', '6-10', '11+'].map(p => points(p, '0-5')), [10, 3, 0]);
});
test('invented numbers are rejected', () => {
  assert.ok(grounded('4 runs!', { runs: 4 }));
  assert.ok(!grounded('his 50 comes up', { runs: 4 }));
});
test('live contract', { skip: !process.env.BASE_URL }, async () => {
  const api = p => fetch(process.env.BASE_URL + p).then(r => r.json());
  assert.equal((await api('/api/health')).status, 'ok');
  const { balls } = await api('/api/matches/demo/balls?since=0');
  balls.slice(1).forEach((b, i) => assert.equal(b.seq, balls[i].seq + 1));
});
