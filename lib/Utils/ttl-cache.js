import { runOutsideContext } from './async-context.js';
const SWEEP_INTERVAL_MS = 30000;
/** Entries a sweep looks at before the event loop gets a turn; well under a millisecond of work */
const SWEEP_BATCH_SIZE = 2000;
/**
 * Every cache that holds something that expires, of all sockets. They share one timer, which runs while there are any.
 * The references are weak: nobody closes the cache of a key store, and its keys must not outlive the session.
 */
const expiring = new Set();
const references = new WeakMap();
let sweepTimer;
let sweeping = false;
const forget = (reference) => {
    expiring.delete(reference);
    if (!expiring.size) {
        clearInterval(sweepTimer);
        sweepTimer = undefined;
    }
};
function* expireAll() {
    const now = performance.now();
    const budget = { remaining: SWEEP_BATCH_SIZE };
    for (const reference of expiring) {
        const cache = reference.deref();
        if (!cache) {
            forget(reference);
            continue;
        }
        const steps = cache.expire(now, budget);
        if (steps) {
            while (!steps.next().done) {
                yield;
                budget.remaining = SWEEP_BATCH_SIZE;
            }
        }
        else if (budget.remaining <= 0) {
            yield;
            budget.remaining = SWEEP_BATCH_SIZE;
        }
    }
}
const runSweep = (sweep) => {
    sweeping = !sweep.next().done;
    if (sweeping)
        setImmediate(runSweep, sweep).unref?.();
};
/** Has the shared timer drop what expires in `cache`, until {@link stopExpiring} */
export const startExpiring = (cache) => {
    if (references.has(cache))
        return;
    const reference = new WeakRef(cache);
    references.set(cache, reference);
    expiring.add(reference);
    if (!sweepTimer) {
        runOutsideContext(() => {
            sweepTimer = setInterval(() => {
                if (!sweeping)
                    runSweep(expireAll());
            }, SWEEP_INTERVAL_MS);
            sweepTimer.unref?.();
        });
    }
};
export const stopExpiring = (cache) => {
    const reference = references.get(cache);
    if (!reference)
        return;
    references.delete(cache);
    forget(reference);
};
/**
 * A cache whose entries expire, for one socket. It takes the place of a `NodeCache` with `useClones: false`, but takes
 * next to no memory and no timer of its own while it is empty. Like `NodeCache` it has no limit on the number of entries.
 *
 * It uses the monotonic clock, so changing the system time doesn't expire entries early or keep them for longer.
 */
export class TtlCache {
    /**
     * @param options - `stdTTL` in seconds (0 keeps entries until deleted); `updateAgeOnGet` starts the time of an entry
     *   again on reads; `max` caps the number of entries with O(1) LRU eviction
     */
    constructor(options) {
        /** Whether something here can expire. A sweep starts with `false` and finds out again. */
        this.canExpire = false;
        this.stdTTL = options.stdTTL;
        this.updateAgeOnGet = !!options.updateAgeOnGet;
        this.max = options.max ?? 0;
    }
    get size() {
        return this.entries?.size ?? 0;
    }
    /** Returns all currently live (non-expired) keys in the cache. */
    keys() {
        const entries = this.entries;
        if (!entries?.size)
            return [];
        const now = performance.now();
        const live = [];
        for (const [key, entry] of entries) {
            if (entry.expiresAt > now)
                live.push(key);
            else
                this.removeEntry(key, entry);
        }
        this.releaseIfEmpty();
        return live;
    }
    get(key) {
        const entry = this.entries?.get(key);
        if (!entry)
            return;
        const now = performance.now();
        if (entry.expiresAt > now) {
            if (this.updateAgeOnGet) {
                const ttl = this.customTtls?.get(key) ?? this.stdTTL;
                if (ttl > 0)
                    entry.expiresAt = Math.ceil(now + ttl * 1000);
            }
            if (this.max)
                this.moveToHead(entry);
            return entry.value;
        }
        this.del(key);
    }
    /** @param ttl - how long this entry stays, in seconds, instead of `stdTTL` */
    set(key, value, ttl = this.stdTTL) {
        const entries = (this.entries ?? (this.entries = new Map()));
        const expiresAt = ttl > 0 ? Math.ceil(performance.now() + ttl * 1000) : Infinity;
        const max = this.max;
        const existing = entries.get(key);
        if (existing) {
            existing.value = value;
            existing.expiresAt = expiresAt;
            if (max)
                this.moveToHead(existing);
        }
        else if (max && entries.size >= max && this.tail) {
            // Reuse the evicted tail node in O(1): zero tombstone scan and zero allocation.
            const victim = this.tail;
            const victimKey = victim.key;
            entries.delete(victimKey);
            this.customTtls?.delete(victimKey);
            this.unlink(victim);
            victim.key = key;
            victim.value = value;
            victim.expiresAt = expiresAt;
            this.prepend(victim);
            entries.set(key, victim);
        }
        else {
            const entry = { key, value: value, expiresAt };
            entries.set(key, entry);
            if (max)
                this.prepend(entry);
        }
        if (ttl !== this.stdTTL) {
            ;
            (this.customTtls ?? (this.customTtls = new Map())).set(key, ttl);
        }
        else {
            this.customTtls?.delete(key);
        }
        if (ttl > 0) {
            this.canExpire = true;
            startExpiring(this);
        }
        return true;
    }
    del(key) {
        const entry = this.entries?.get(key);
        if (!entry)
            return 0;
        this.removeEntry(key, entry);
        this.releaseIfEmpty();
        return 1;
    }
    /** Deletes the entries whose key starts with `prefix`. */
    delPrefix(prefix) {
        this.entries?.forEach((entry, key) => {
            if (key.startsWith(prefix))
                this.removeEntry(key, entry);
        });
        this.releaseIfEmpty();
    }
    async mget(keys) {
        // no prototype, so that every key can be a property
        const found = Object.create(null);
        for (const key of keys) {
            const value = this.get(key);
            if (value !== undefined)
                found[key] = value;
        }
        return found;
    }
    mset(entries) {
        for (const { key, value } of entries)
            this.set(key, value);
        return true;
    }
    mdel(keys) {
        let deleted = 0;
        for (const key of keys)
            deleted += this.del(key);
        return deleted;
    }
    flushAll() {
        this.entries?.clear();
        this.customTtls?.clear();
        this.head = undefined;
        this.tail = undefined;
        this.releaseIfEmpty();
    }
    close() {
        this.flushAll();
    }
    expire(now, budget = { remaining: SWEEP_BATCH_SIZE }) {
        const entries = this.entries;
        if (!entries)
            return;
        const count = entries.size;
        this.canExpire = false;
        if (count <= budget.remaining) {
            entries.forEach((entry, key) => {
                if (entry.expiresAt <= now)
                    this.removeEntry(key, entry);
                else if (entry.expiresAt !== Infinity)
                    this.canExpire = true;
            });
            budget.remaining -= count;
            this.stopIfDone();
            return;
        }
        return this.expireChunked(now, budget);
    }
    *expireChunked(now, budget) {
        const entries = this.entries;
        if (entries) {
            for (const [key, entry] of entries) {
                if (entry.expiresAt <= now)
                    this.removeEntry(key, entry);
                else if (entry.expiresAt !== Infinity)
                    this.canExpire = true;
                if (--budget.remaining <= 0)
                    yield;
            }
        }
        this.stopIfDone();
    }
    removeEntry(key, entry) {
        this.entries.delete(key);
        this.customTtls?.delete(key);
        if (this.max)
            this.unlink(entry);
    }
    prepend(entry) {
        entry.prev = undefined;
        entry.next = this.head;
        if (this.head)
            this.head.prev = entry;
        else
            this.tail = entry;
        this.head = entry;
    }
    unlink(entry) {
        const { prev, next } = entry;
        if (prev)
            prev.next = next;
        else
            this.head = next;
        if (next)
            next.prev = prev;
        else
            this.tail = prev;
        entry.prev = undefined;
        entry.next = undefined;
    }
    moveToHead(entry) {
        if (this.head === entry)
            return;
        this.unlink(entry);
        this.prepend(entry);
    }
    stopIfDone() {
        this.releaseIfEmpty();
        if (!this.canExpire)
            stopExpiring(this);
    }
    releaseIfEmpty() {
        if (this.entries?.size)
            return;
        this.entries = undefined;
        this.customTtls = undefined;
        this.head = undefined;
        this.tail = undefined;
        stopExpiring(this);
    }
}
