import { LiveMap } from './live-map.js';
export const makeMutex = () => {
    /** done when the latest call is; unset while nobody holds or waits for the lock */
    let tail;
    return {
        async mutex(code) {
            const previous = tail;
            let release;
            const own = new Promise(resolve => {
                release = resolve;
            });
            // taken before `code` starts, so a call from inside it waits too
            tail = own;
            try {
                await previous;
                return await code();
            }
            finally {
                if (tail === own)
                    tail = undefined;
                release();
            }
        }
    };
};
let warnedUnkeyed = false;
export const makeMultiKeyMutex = () => {
    const tails = new LiveMap();
    // Tail of the latest unkeyed call; keyed calls that arrive after it wait for it.
    let exclusiveTail;
    const runKeyed = async (key, task) => {
        const previous = tails.get(key);
        const gate = exclusiveTail;
        let release;
        const tail = new Promise(resolve => {
            release = resolve;
        });
        tails.set(key, tail);
        try {
            await previous;
            await gate;
            return await task();
        }
        finally {
            // Keep a later caller's tail so new arrivals queue behind it.
            if (tails.get(key) === tail)
                tails.delete(key);
            release();
        }
    };
    const withFreeKeys = async (keys, task) => {
        let release;
        const tail = new Promise(resolve => {
            release = resolve;
        });
        for (const key of keys)
            tails.set(key, tail);
        try {
            return await task();
        }
        finally {
            for (const key of keys) {
                if (tails.get(key) === tail)
                    tails.delete(key);
            }
            release();
        }
    };
    const runExclusive = async (task) => {
        // Everything that arrived before this call, keyed or not.
        const earlier = [...tails.values(), exclusiveTail];
        let release;
        const tail = new Promise(resolve => {
            release = resolve;
        });
        exclusiveTail = tail;
        try {
            await Promise.all(earlier);
            return await task();
        }
        finally {
            if (exclusiveTail === tail)
                exclusiveTail = undefined;
            release();
        }
    };
    return {
        mutex(keyOrTask, task) {
            if (typeof keyOrTask === 'function') {
                if (!warnedUnkeyed) {
                    warnedUnkeyed = true;
                    process.emitWarning('Calling a keyed mutex (sock.messageMutex, receiptMutex, appStatePatchMutex) without a key is deprecated. It now locks every key at once; pass a key, e.g. mutex(jid, task), or use exclusive(task) to wait for every key.', { type: 'DeprecationWarning', code: 'BAILEYS_UNKEYED_MUTEX' });
                }
                return runExclusive(keyOrTask);
            }
            return runKeyed(keyOrTask, task);
        },
        exclusive: runExclusive,
        isFree: (key) => !exclusiveTail && !tails.has(key),
        withFreeKeys
    };
};
export const makeKeyedMutex = () => makeMultiKeyMutex();
