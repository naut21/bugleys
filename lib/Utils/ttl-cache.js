/// <reference lib="es2021.weakref" />
import { AsyncLocalStorage } from 'async_hooks';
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
/** Runs a function outside of any key store transaction, which a timer would otherwise keep in memory. */
const runDetached = AsyncLocalStorage.snapshot();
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
        runDetached(() => {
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
    /** @param options - `stdTTL` in seconds (0 keeps entries until deleted); `updateAgeOnGet` starts the time of an entry again on reads */
    constructor(options) {
        this.options = options;
        /** Whether something here can expire. A sweep starts with `false` and finds out again. */
        this.canExpire = false;
    }
    get size() {
        return this.entries?.size ?? 0;
    }
    get(key) {
        const entry = this.entries?.get(key);
        if (!entry)
            return;
        const now = performance.now();
        if (entry.expiresAt > now) {
            if (this.options.updateAgeOnGet && entry.ttl > 0) {
                entry.expiresAt = now + entry.ttl * 1000;
            }
            return entry.value;
        }
        this.del(key);
    }
    /** @param ttl - how long this entry stays, in seconds, instead of `stdTTL` */
    set(key, value, ttl = this.options.stdTTL) {
        this.entries ?? (this.entries = new Map());
        this.entries.set(key, {
            value: value,
            expiresAt: ttl > 0 ? performance.now() + ttl * 1000 : Infinity,
            ttl
        });
        if (ttl > 0) {
            this.canExpire = true;
            startExpiring(this);
        }
        return true;
    }
    del(key) {
        const deleted = this.entries?.delete(key) ? 1 : 0;
        this.releaseIfEmpty();
        return deleted;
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
            entries.forEach(({ expiresAt }, key) => {
                if (expiresAt <= now)
                    entries.delete(key);
                else if (expiresAt !== Infinity)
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
            for (const [key, { expiresAt }] of entries) {
                if (expiresAt <= now)
                    entries.delete(key);
                else if (expiresAt !== Infinity)
                    this.canExpire = true;
                if (--budget.remaining <= 0)
                    yield;
            }
        }
        this.stopIfDone();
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
        stopExpiring(this);
    }
}
