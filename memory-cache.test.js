'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  MB,
  copySliceIndependent,
  ByteLRU,
  PrewarmScheduler,
  AdaptiveMemoryGuard,
} = require('./memory-cache');

test('copySliceIndependent does not pin the parent multi-MB ArrayBuffer', () => {
  const big = Buffer.alloc(2 * MB, 0xab);
  assert.equal(big.buffer.byteLength, 2 * MB);

  const tagSlice = copySliceIndependent(big, 0, 256 * 1024);
  assert.equal(tagSlice.length, 256 * 1024);
  assert.notEqual(tagSlice.buffer, big.buffer);
  assert.equal(tagSlice.buffer.byteLength, 256 * 1024);
  assert.equal(tagSlice[0], 0xab);
  assert.equal(tagSlice[tagSlice.length - 1], 0xab);
});

test('ByteLRU evicts oldest unprotected entries one-by-one when exceeding byte cap', () => {
  const lru = new ByteLRU({ maxBytes: 5 * MB });
  lru.set('t1', Buffer.alloc(2 * MB));
  lru.set('t2', Buffer.alloc(2 * MB));
  // Touch t1 so t2 becomes oldest
  assert.ok(lru.get('t1'));
  // Adding t3 (2 MB) brings total to 6 MB > 5 MB -> evicts t2 (oldest)
  const res = lru.set('t3', Buffer.alloc(2 * MB));

  assert.equal(res.stored, true);
  assert.equal(res.evictedCount, 1);
  assert.equal(res.evictedBytes, 2 * MB);
  assert.equal(lru.has('t2'), false);
  assert.equal(lru.has('t1'), true);
  assert.equal(lru.has('t3'), true);
  assert.equal(lru.totalBytes, 4 * MB);
});

test('ByteLRU skips protected active streams during eviction', () => {
  const lru = new ByteLRU({ maxBytes: 6 * MB });
  const active = new Set(['t1']);
  lru.set('t1', Buffer.alloc(2 * MB), active);
  lru.set('t2', Buffer.alloc(2 * MB), active);
  lru.set('t3', Buffer.alloc(2 * MB), active);

  // Shrink cap to 2 MB while t1 is playing -> evicts t2 and t3, keeps t1
  const res = lru.setMaxBytes(2 * MB, active);
  assert.equal(res.evictedCount, 2);
  assert.equal(lru.has('t1'), true);
  assert.equal(lru.has('t2'), false);
  assert.equal(lru.has('t3'), false);
  assert.equal(lru.totalBytes, 2 * MB);
});

test('PrewarmScheduler enforces maxConcurrent and latest-wins bounded queue', async () => {
  const scheduler = new PrewarmScheduler({ maxConcurrent: 2, maxQueue: 2 });
  const resolvers = new Map();
  const started = [];

  const makeTask = (id) => () => new Promise((resolve) => {
    started.push(id);
    resolvers.set(id, resolve);
  });

  assert.equal(scheduler.schedule('a', makeTask('a')), 'started');
  assert.equal(scheduler.schedule('b', makeTask('b')), 'started');
  assert.equal(scheduler.schedule('a', makeTask('a')), 'deduped');
  assert.equal(scheduler.schedule('c', makeTask('c')), 'queued');
  assert.equal(scheduler.schedule('d', makeTask('d')), 'queued');
  // Queue full (maxQueue=2) -> oldest queued ('c') dropped, 'e' kept
  assert.equal(scheduler.schedule('e', makeTask('e')), 'queued');

  await new Promise((r) => setImmediate(r));
  assert.deepEqual(started, ['a', 'b']);
  assert.deepEqual(scheduler.stats().queuedIds, ['d', 'e']);

  resolvers.get('a')();
  resolvers.get('b')();
  await new Promise((r) => setImmediate(r));

  assert.deepEqual(started, ['a', 'b', 'd', 'e']);
  resolvers.get('d')();
  resolvers.get('e')();
  await new Promise((r) => setImmediate(r));
  assert.equal(scheduler.stats().activeCount, 0);
  assert.equal(scheduler.stats().queuedCount, 0);
});

test('AdaptiveMemoryGuard handles normal, pressure (350 MB), emergency (405 MB), and hysteresis recovery', () => {
  const fastStartCache = new ByteLRU({ maxBytes: 150 * MB });
  const tagSliceCache = new ByteLRU({ maxBytes: 24 * MB });
  const mediaCache = { maxSize: 2500, map: new Map() };
  for (let i = 0; i < 600; i++) mediaCache.map.set(String(i), { id: i });

  const scheduler = new PrewarmScheduler({ maxConcurrent: 1, maxQueue: 4 });
  scheduler.schedule('active-prewarm', () => new Promise(() => {}));
  scheduler.schedule('queued-1', () => Promise.resolve());

  const activeStreams = new Set(['playing']);
  // Fill 40 tracks x 2 MB = 80 MB (+ playing track)
  fastStartCache.set('playing', Buffer.alloc(2 * MB), activeStreams);
  tagSliceCache.set('playing', Buffer.alloc(256 * 1024), activeStreams);
  for (let i = 1; i <= 40; i++) {
    fastStartCache.set(`track-${i}`, Buffer.alloc(2 * MB), activeStreams);
    tagSliceCache.set(`track-${i}`, Buffer.alloc(256 * 1024), activeStreams);
  }
  assert.equal(fastStartCache.totalBytes, 82 * MB);

  let fakeRss = 200 * MB;
  let fakeNow = 10_000;
  let gcCalls = 0;
  let abortedCalls = 0;
  const logs = [];

  const guard = new AdaptiveMemoryGuard({
    fastStartCache,
    tagSliceCache,
    mediaCache,
    prewarmScheduler: scheduler,
    getProtectedKeys: () => activeStreams,
    abortNonProtectedPrewarms: () => {
      abortedCalls++;
      return 1;
    },
    pressureRssBytes: 350 * MB,
    emergencyRssBytes: 405 * MB,
    hysteresisBytes: 20 * MB,
    normalFastStartBytes: 150 * MB,
    pressureFastStartBytes: 64 * MB,
    normalTagSliceBytes: 24 * MB,
    pressureTagSliceBytes: 8 * MB,
    normalMediaEntries: 2500,
    emergencyMediaEntries: 500,
    gcCooldownMs: 5000,
    getMemoryUsage: () => ({ rss: fakeRss, heapUsed: 120 * MB, heapTotal: 160 * MB, external: 80 * MB }),
    gcFn: () => {
      gcCalls++;
      return true;
    },
    nowFn: () => fakeNow,
    onLog: (tag, msg) => logs.push(`${tag}: ${msg}`),
  });

  // 1. Normal mode (< 350 MB)
  let res = guard.check('test-normal');
  assert.equal(res.state, 'normal');
  assert.equal(guard.canPrewarm(), true);
  assert.equal(fastStartCache.totalBytes, 82 * MB);

  // 2. Pressure mode (360 MB >= 350 MB) -> shrinks cap to 64 MB, pauses prewarms, keeps playing
  fakeRss = 360 * MB;
  res = guard.check('test-pressure');
  assert.equal(res.state, 'pressure');
  assert.equal(guard.canPrewarm(), false);
  assert.equal(fastStartCache.maxBytes, 64 * MB);
  assert.equal(fastStartCache.totalBytes <= 64 * MB, true);
  assert.equal(fastStartCache.has('playing'), true);
  assert.equal(scheduler.stats().queuedCount, 0);
  assert.equal(gcCalls, 0);

  // 3. Emergency mode (410 MB >= 405 MB) -> evicts all non-playing, trims mediaCache, triggers GC
  fakeRss = 410 * MB;
  res = guard.check('test-emergency');
  assert.equal(res.state, 'emergency');
  assert.equal(res.gcTriggered, true);
  assert.equal(gcCalls, 1);
  assert.equal(abortedCalls, 1);
  assert.equal(fastStartCache.size, 1);
  assert.equal(fastStartCache.has('playing'), true);
  assert.equal(tagSliceCache.size, 1);
  assert.equal(tagSliceCache.has('playing'), true);
  assert.equal(mediaCache.map.size, 500);

  // Emergency GC cooldown prevents thrashing within 5s
  fakeNow += 2000;
  res = guard.check('test-emergency-cooldown');
  assert.equal(res.gcTriggered, false);
  assert.equal(gcCalls, 1);

  // 4. Hysteresis: 340 MB stays in pressure until below 330 MB
  fakeRss = 340 * MB;
  res = guard.check('test-hysteresis');
  assert.equal(res.state, 'pressure');

  // 5. Recovery (< 330 MB) restores 150 MB cap and resumes prewarms
  fakeRss = 250 * MB;
  res = guard.check('test-recover');
  assert.equal(res.state, 'normal');
  assert.equal(fastStartCache.maxBytes, 150 * MB);
  assert.equal(guard.canPrewarm(), true);
  assert.ok(logs.length >= 3);
});

test('Real --expose-gc is callable when Node starts with --expose-gc', () => {
  assert.equal(typeof global.gc, 'function');
  global.gc();
});
