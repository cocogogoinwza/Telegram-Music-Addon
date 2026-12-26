'use strict';

const MB = 1024 * 1024;

/**
 * Creates an independent Buffer copy of [start, end) so holding a small slice
 * (e.g., 256 KB tag header) never pins a multi-megabyte parent ArrayBuffer in RAM.
 */
function copySliceIndependent(buf, start = 0, end = buf ? buf.length : 0) {
  if (!buf || !Buffer.isBuffer(buf) || buf.length === 0) return Buffer.alloc(0);
  const safeStart = Math.max(0, Math.min(start, buf.length));
  const safeEnd = Math.max(safeStart, Math.min(end, buf.length));
  if (safeEnd <= safeStart) return Buffer.alloc(0);
  return Buffer.from(buf.subarray(safeStart, safeEnd));
}

function bufferByteSize(val) {
  if (!val) return 0;
  if (Buffer.isBuffer(val)) return val.byteLength;
  if (typeof val.byteLength === 'number') return val.byteLength;
  if (typeof val.length === 'number') return val.length;
  return 0;
}

/**
 * Zero-dependency O(1) Byte-Bounded LRU Cache built on JS Map insertion order.
 * Tracks exact Buffer byte usage and supports protected keys (currently streaming tracks)
 * that are skipped during eviction.
 */
class ByteLRU {
  constructor({ maxBytes = 150 * MB, maxEntries = Infinity } = {}) {
    this.maxBytes = Math.max(0, Number(maxBytes) || 0);
    this.maxEntries = maxEntries;
    this.map = new Map();
    this.totalBytes = 0;
  }

  get(key) {
    const k = String(key);
    if (!this.map.has(k)) return undefined;
    const val = this.map.get(k);
    this.map.delete(k);
    this.map.set(k, val);
    return val;
  }

  peek(key) {
    return this.map.get(String(key));
  }

  has(key) {
    return this.map.has(String(key));
  }

  set(key, val, protectedKeys = null) {
    const k = String(key);
    const newBytes = bufferByteSize(val);

    if (this.map.has(k)) {
      this.totalBytes -= bufferByteSize(this.map.get(k));
      this.map.delete(k);
    }

    const isProtected = Boolean(protectedKeys && protectedKeys.has(k));
    if (!isProtected && (this.maxBytes <= 0 || newBytes > this.maxBytes)) {
      return { stored: false, evictedCount: 0, evictedBytes: 0 };
    }

    this.map.set(k, val);
    this.totalBytes += newBytes;

    // Never evict the key we just inserted during its own set()
    const effectiveProtected = new Set(protectedKeys || []);
    effectiveProtected.add(k);
    const evicted = this.evictToFit(this.maxBytes, effectiveProtected);
    return { stored: true, ...evicted };
  }

  delete(key) {
    const k = String(key);
    if (!this.map.has(k)) return false;
    this.totalBytes -= bufferByteSize(this.map.get(k));
    if (this.totalBytes < 0) this.totalBytes = 0;
    return this.map.delete(k);
  }

  clear() {
    this.map.clear();
    this.totalBytes = 0;
  }

  setMaxBytes(newMaxBytes, protectedKeys = null) {
    this.maxBytes = Math.max(0, Number(newMaxBytes) || 0);
    return this.evictToFit(this.maxBytes, protectedKeys);
  }

  evictToFit(targetBytes, protectedKeys = null) {
    const cap = Math.max(0, Number(targetBytes) || 0);
    let evictedCount = 0;
    let evictedBytes = 0;

    for (const key of Array.from(this.map.keys())) {
      if (this.totalBytes <= cap && this.map.size <= this.maxEntries) break;
      if (protectedKeys && protectedKeys.has(key)) continue;
      const bytes = bufferByteSize(this.map.get(key));
      this.map.delete(key);
      this.totalBytes -= bytes;
      evictedCount++;
      evictedBytes += bytes;
    }

    if (this.totalBytes < 0) this.totalBytes = 0;
    return { evictedCount, evictedBytes };
  }

  evictAllExcept(protectedKeys = null) {
    let evictedCount = 0;
    let evictedBytes = 0;

    for (const key of Array.from(this.map.keys())) {
      if (protectedKeys && protectedKeys.has(key)) continue;
      const bytes = bufferByteSize(this.map.get(key));
      this.map.delete(key);
      this.totalBytes -= bytes;
      evictedCount++;
      evictedBytes += bytes;
    }

    if (this.totalBytes < 0) this.totalBytes = 0;
    return { evictedCount, evictedBytes };
  }

  get size() {
    return this.map.size;
  }

  keys() {
    return Array.from(this.map.keys());
  }
}

/**
 * Concurrency-limited prewarm scheduler with a bounded latest-wins queue.
 * Prevents bursts of search/stream requests from opening many parallel MTProto
 * downloads and spiking RAM simultaneously.
 */
class PrewarmScheduler {
  constructor({ maxConcurrent = 2, maxQueue = 4 } = {}) {
    this.maxConcurrent = Math.max(1, Number(maxConcurrent) || 2);
    this.maxQueue = Math.max(0, Number(maxQueue) || 4);
    this.activeIds = new Set();
    this.pendingQueue = [];
    this.pendingIds = new Set();
  }

  schedule(id, taskFn, canStartFn = null) {
    const key = String(id);
    if (this.activeIds.has(key) || this.pendingIds.has(key)) {
      return 'deduped';
    }
    if (canStartFn && !canStartFn()) {
      return 'blocked';
    }
    if (this.activeIds.size < this.maxConcurrent) {
      this._start(key, taskFn, canStartFn);
      return 'started';
    }
    if (this.maxQueue === 0) {
      return 'dropped';
    }
    while (this.pendingQueue.length >= this.maxQueue) {
      const dropped = this.pendingQueue.shift();
      if (dropped) this.pendingIds.delete(dropped.key);
    }
    this.pendingQueue.push({ key, taskFn, canStartFn });
    this.pendingIds.add(key);
    return 'queued';
  }

  _start(key, taskFn, canStartFn) {
    this.activeIds.add(key);
    Promise.resolve()
      .then(() => taskFn())
      .catch(() => {})
      .finally(() => {
        this.activeIds.delete(key);
        this._drain(canStartFn);
      });
  }

  _drain(fallbackCanStartFn) {
    while (this.activeIds.size < this.maxConcurrent && this.pendingQueue.length > 0) {
      const next = this.pendingQueue.shift();
      if (!next) break;
      this.pendingIds.delete(next.key);
      const gate = next.canStartFn || fallbackCanStartFn;
      if (gate && !gate()) {
        this.clearPending();
        break;
      }
      this._start(next.key, next.taskFn, gate);
    }
  }

  clearPending() {
    const cleared = this.pendingQueue.length;
    this.pendingQueue.length = 0;
    this.pendingIds.clear();
    return cleared;
  }

  stats() {
    return {
      activeCount: this.activeIds.size,
      queuedCount: this.pendingQueue.length,
      maxConcurrent: this.maxConcurrent,
      maxQueue: this.maxQueue,
      activeIds: Array.from(this.activeIds),
      queuedIds: Array.from(this.pendingIds),
    };
  }
}

/**
 * Monitors real process RSS and dynamically adapts RAM cache limits for 512 MB containers:
 * - Normal (< 350 MB): full LRU budget (150 MB fastStart, 24 MB tagSlice)
 * - Pressure (350..405 MB): shrink cache budget (64 MB / 8 MB), evict oldest unprotected entries, pause new prewarms
 * - Emergency (>= 405 MB): abort non-playing prewarms, clear all non-playing RAM cache entries, trim mediaCache, trigger GC
 */
class AdaptiveMemoryGuard {
  constructor({
    fastStartCache,
    tagSliceCache,
    mediaCache = null,
    prewarmScheduler = null,
    getProtectedKeys = () => new Set(),
    abortNonProtectedPrewarms = () => 0,
    pressureRssBytes = 350 * MB,
    emergencyRssBytes = 405 * MB,
    hysteresisBytes = 20 * MB,
    normalFastStartBytes = 150 * MB,
    pressureFastStartBytes = 64 * MB,
    normalTagSliceBytes = 24 * MB,
    pressureTagSliceBytes = 8 * MB,
    normalMediaEntries = 2500,
    emergencyMediaEntries = 500,
    gcCooldownMs = 5000,
    getMemoryUsage = () => process.memoryUsage(),
    gcFn = () => (typeof global.gc === 'function' ? (global.gc(), true) : false),
    nowFn = () => Date.now(),
    onLog = null,
  }) {
    this.fastStartCache = fastStartCache;
    this.tagSliceCache = tagSliceCache;
    this.mediaCache = mediaCache;
    this.prewarmScheduler = prewarmScheduler;
    this.getProtectedKeys = getProtectedKeys;
    this.abortNonProtectedPrewarms = abortNonProtectedPrewarms;

    this.pressureRssBytes = pressureRssBytes;
    this.emergencyRssBytes = emergencyRssBytes;
    this.hysteresisBytes = hysteresisBytes;
    this.normalFastStartBytes = normalFastStartBytes;
    this.pressureFastStartBytes = pressureFastStartBytes;
    this.normalTagSliceBytes = normalTagSliceBytes;
    this.pressureTagSliceBytes = pressureTagSliceBytes;
    this.normalMediaEntries = normalMediaEntries;
    this.emergencyMediaEntries = emergencyMediaEntries;
    this.gcCooldownMs = gcCooldownMs;

    this.getMemoryUsage = getMemoryUsage;
    this.gcFn = gcFn;
    this.nowFn = nowFn;
    this.onLog = onLog;

    this.state = 'normal';
    this.lastGcAt = 0;
    this.lastCheckAt = 0;
    this.emergencyCount = 0;
    this.pressureCount = 0;
  }

  canPrewarm() {
    const res = this.check('prewarm');
    return res.state === 'normal';
  }

  _trimMediaCache(limit) {
    if (!this.mediaCache || !this.mediaCache.map) return 0;
    this.mediaCache.maxSize = limit;
    let evicted = 0;
    while (this.mediaCache.map.size > limit) {
      const oldestKey = this.mediaCache.map.keys().next().value;
      if (oldestKey === undefined) break;
      this.mediaCache.map.delete(oldestKey);
      evicted++;
    }
    return evicted;
  }

  check(reason = 'periodic') {
    const now = this.nowFn();
    this.lastCheckAt = now;
    const memBefore = this.getMemoryUsage();
    const rssBefore = memBefore.rss || 0;
    const prevState = this.state;
    const protectedKeys = this.getProtectedKeys() || new Set();

    let evictedFastStart = { evictedCount: 0, evictedBytes: 0 };
    let evictedTag = { evictedCount: 0, evictedBytes: 0 };
    let abortedPrewarms = 0;
    let clearedPending = 0;
    let gcTriggered = false;

    if (rssBefore >= this.emergencyRssBytes) {
      this.state = 'emergency';
      if (prevState !== 'emergency') this.emergencyCount++;

      if (this.prewarmScheduler) {
        clearedPending = this.prewarmScheduler.clearPending();
      }
      abortedPrewarms = this.abortNonProtectedPrewarms(protectedKeys) || 0;

      this.fastStartCache.maxBytes = this.pressureFastStartBytes;
      this.tagSliceCache.maxBytes = this.pressureTagSliceBytes;
      evictedFastStart = this.fastStartCache.evictAllExcept(protectedKeys);
      evictedTag = this.tagSliceCache.evictAllExcept(protectedKeys);
      this._trimMediaCache(this.emergencyMediaEntries);

      if (now - this.lastGcAt >= this.gcCooldownMs) {
        gcTriggered = Boolean(this.gcFn());
        if (gcTriggered) this.lastGcAt = now;
      }

      const memAfter = this.getMemoryUsage();
      const rssAfter = memAfter.rss || rssBefore;
      const freedMB = ((evictedFastStart.evictedBytes + evictedTag.evictedBytes) / MB).toFixed(1);
      if (this.onLog) {
        this.onLog(
          'MEMORY',
          `Emergency (${reason}): RSS ${(rssBefore / MB).toFixed(0)} MB -> ${(rssAfter / MB).toFixed(0)} MB ` +
            `| freed ${freedMB} MB (${evictedFastStart.evictedCount} audio, ${evictedTag.evictedCount} tags)` +
            (abortedPrewarms || clearedPending ? ` | stopped ${abortedPrewarms} active / ${clearedPending} queued prewarms` : '') +
            ` | protected=${protectedKeys.size}${gcTriggered ? ' | GC ran' : ''}`
        );
      }

      return {
        state: this.state,
        rssBytes: rssAfter,
        rssMB: Number((rssAfter / MB).toFixed(1)),
        heapUsedMB: Number(((memAfter.heapUsed || 0) / MB).toFixed(1)),
        externalMB: Number(((memAfter.external || 0) / MB).toFixed(1)),
        evictedFastStart,
        evictedTag,
        abortedPrewarms,
        clearedPending,
        gcTriggered,
      };
    }

    const recoverThreshold = Math.max(0, this.pressureRssBytes - this.hysteresisBytes);
    const inPressure = rssBefore >= this.pressureRssBytes ||
      (prevState !== 'normal' && rssBefore >= recoverThreshold);

    if (inPressure) {
      this.state = 'pressure';
      if (prevState === 'normal') this.pressureCount++;
      if (this.prewarmScheduler) {
        clearedPending = this.prewarmScheduler.clearPending();
      }
      evictedFastStart = this.fastStartCache.setMaxBytes(this.pressureFastStartBytes, protectedKeys);
      evictedTag = this.tagSliceCache.setMaxBytes(this.pressureTagSliceBytes, protectedKeys);

      if (this.onLog && (prevState !== 'pressure' || evictedFastStart.evictedCount > 0)) {
        const freedMB = ((evictedFastStart.evictedBytes + evictedTag.evictedBytes) / MB).toFixed(1);
        this.onLog(
          'MEMORY',
          `Pressure (${reason}): RSS ${(rssBefore / MB).toFixed(0)} MB | cap -> ${Math.round(this.pressureFastStartBytes / MB)} MB` +
            (evictedFastStart.evictedCount > 0 ? ` | evicted ${evictedFastStart.evictedCount} tracks (${freedMB} MB)` : '') +
            ` | prewarm paused`
        );
      }
    } else {
      this.state = 'normal';
      this.fastStartCache.maxBytes = this.normalFastStartBytes;
      this.tagSliceCache.maxBytes = this.normalTagSliceBytes;
      if (this.mediaCache && this.mediaCache.maxSize < this.normalMediaEntries) {
        this.mediaCache.maxSize = this.normalMediaEntries;
      }
      if (this.onLog && prevState !== 'normal') {
        this.onLog(
          'MEMORY',
          `Recovered (${reason}): RSS ${(rssBefore / MB).toFixed(0)} MB | cap -> ${Math.round(this.normalFastStartBytes / MB)} MB | prewarm resumed`
        );
      }
    }

    return {
      state: this.state,
      rssBytes: rssBefore,
      rssMB: Number((rssBefore / MB).toFixed(1)),
      heapUsedMB: Number(((memBefore.heapUsed || 0) / MB).toFixed(1)),
      externalMB: Number(((memBefore.external || 0) / MB).toFixed(1)),
      evictedFastStart,
      evictedTag,
      abortedPrewarms,
      clearedPending,
      gcTriggered,
    };
  }

  snapshot() {
    const mem = this.getMemoryUsage();
    return {
      state: this.state,
      rssMB: Number(((mem.rss || 0) / MB).toFixed(1)),
      heapUsedMB: Number(((mem.heapUsed || 0) / MB).toFixed(1)),
      heapTotalMB: Number(((mem.heapTotal || 0) / MB).toFixed(1)),
      externalMB: Number(((mem.external || 0) / MB).toFixed(1)),
      pressureThresholdMB: Math.round(this.pressureRssBytes / MB),
      emergencyThresholdMB: Math.round(this.emergencyRssBytes / MB),
      fastStartUsedMB: Number((this.fastStartCache.totalBytes / MB).toFixed(2)),
      fastStartCapMB: Math.round(this.fastStartCache.maxBytes / MB),
      tagSliceUsedMB: Number((this.tagSliceCache.totalBytes / MB).toFixed(2)),
      tagSliceCapMB: Math.round(this.tagSliceCache.maxBytes / MB),
      gcAvailable: typeof global.gc === 'function',
      pressureEvents: this.pressureCount,
      emergencyEvents: this.emergencyCount,
    };
  }
}

module.exports = {
  MB,
  copySliceIndependent,
  ByteLRU,
  PrewarmScheduler,
  AdaptiveMemoryGuard,
};
