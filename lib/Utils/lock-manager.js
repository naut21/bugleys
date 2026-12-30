import { LiveMap } from './live-map.js';
import { makeMultiKeyMutex } from './make-mutex.js';
const refKey = (r) => `${r.namespace}\0${r.id}`;
/**
 * Build a {@link LockManager} on top of the existing {@link makeMultiKeyMutex}
 * primitive, which cleans up after the final waiter leaves. This module is the canonical
 * lock-acquisition surface for the auth/transaction layer — no other module
 * should instantiate per-key mutexes or `PQueue` maps directly.
 */
export const makeLockManager = () => {
    const km = makeMultiKeyMutex();
    // Track in-flight keys for `isLocked` (a thin counter, not load-bearing).
    const heldCounts = new LiveMap();
    const noteHeld = (key) => heldCounts.set(key, (heldCounts.get(key) ?? 0) + 1);
    const noteReleased = (key) => {
        const next = (heldCounts.get(key) ?? 1) - 1;
        if (next <= 0)
            heldCounts.delete(key);
        else
            heldCounts.set(key, next);
    };
    const withSingleLock = (key, work) => {
        return km.mutex(key, async () => {
            noteHeld(key);
            try {
                return await work();
            }
            finally {
                noteReleased(key);
            }
        });
    };
    return {
        withLock: (ref, work) => withSingleLock(refKey(ref), work),
        withLocks(refs, work, { later = false } = {}) {
            if (refs.length === 0)
                return Promise.resolve().then(work);
            if (refs.length === 1)
                return withSingleLock(refKey(refs[0]), work);
            // One lock inside the other takes several promises for each. When nobody holds or waits for any of them,
            // taking all at once has the same result — and needs neither deduplication nor sorting because all keys
            // are claimed atomically in one synchronous tick.
            if (!later && refs.length > 1) {
                const rawKeys = new Array(refs.length);
                let allFree = true;
                let distinct = false;
                for (let i = 0; i < refs.length; i++) {
                    const key = refKey(refs[i]);
                    rawKeys[i] = key;
                    if (key !== rawKeys[0])
                        distinct = true;
                    if (!km.isFree(key)) {
                        allFree = false;
                        break;
                    }
                }
                if (allFree) {
                    if (!distinct)
                        return withSingleLock(rawKeys[0], work);
                    return km.withFreeKeys(rawKeys, async () => {
                        rawKeys.forEach(noteHeld);
                        try {
                            return await work();
                        }
                        finally {
                            rawKeys.forEach(noteReleased);
                        }
                    });
                }
            }
            // De-duplicate and sort to enforce a global acquisition order across
            // all callers — this is what prevents `withLocks([a, b])` from
            // deadlocking against `withLocks([b, a])`.
            const keys = [...new Set(refs.map(refKey))].sort();
            // Acquire by recursive nesting — each level holds its own lock for the
            // duration of the inner acquisitions and the final `work()` call. This
            // is the natural shape over `runExclusive`-style mutexes.
            const acquire = (i) => {
                const key = keys[i];
                return withSingleLock(key, i === keys.length - 1 ? work : () => acquire(i + 1));
            };
            return acquire(0);
        },
        isLocked(ref) {
            return heldCounts.has(refKey(ref));
        },
        isFree: ref => km.isFree(refKey(ref))
    };
};
