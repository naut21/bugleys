import { AsyncLocalStorage } from 'async_hooks';
import { setImmediate } from 'node:timers';
import { hasSqliteCode } from './sqlite-errors.js';
/** The marked key stores, with the `set()` they had then. An app can put its own function there later. */
const joinable = new WeakMap();
const canJoin = (store) => {
    const mark = joinable.get(store);
    return !!mark && mark.set === store.set && (!mark.inner || canJoin(mark.inner));
};
/** The changes that wait to be saved, by key store. One for all sockets, as each instance can slow down every promise. */
const current = new AsyncLocalStorage();
/**
 * Marks a key store that saves everything one `set()` gets or nothing, and takes less time for one `set()` with several
 * records than for several with one. Other stores may save one record after another, so joining would slow them down.
 *
 * @param store - the key store
 * @param inner - the key store that `store` passes its changes on to, if any. Then this one decides
 * @returns `store` itself. A copy of it, or a wrapper around it, isn't marked. The mark ends when an app replaces
 * its `set()`
 */
export const canJoinSaves = (store, inner) => {
    if (!inner || canJoin(inner))
        joinable.set(store, { set: store.set, inner });
    return store;
};
/**
 * Runs `work`, and saves the changes that its `transactWith` calls make at the same moment together, such as the
 * sessions of all devices a message is encrypted for. Their record locks keep every other save of those records waiting.
 * `transaction()` and a plain `set()` save at once. See {@link save}.
 */
export const joinSaves = (work) => current.run(new Map(), work);
const SQLITE_LOCKS = { SQLITE_BUSY: 5, SQLITE_LOCKED: 6 };
/**
 * Another process is writing to the file. The save has waited for it already, and any other save would wait as long again.
 * The message doesn't count, as a trigger of the app can say anything about a single record.
 */
const isLocked = (error) => hasSqliteCode(error, SQLITE_LOCKS);
const saveTogether = async (store, group) => {
    if (group.length > 1) {
        const joined = {};
        for (const { change } of group) {
            for (const [type, records] of Object.entries(change))
                joined[type] = Object.assign(joined[type] ?? {}, records);
        }
        try {
            await store.set(joined);
            for (const { resolve } of group)
                resolve();
            return;
        }
        catch (error) {
            if (isLocked(error)) {
                for (const { reject } of group)
                    reject(error);
                return;
            }
            // saved one by one below, so that an error only reaches the change it belongs to
        }
    }
    let locked;
    for (const { change, resolve, reject } of group) {
        try {
            if (locked)
                throw locked.error;
            await store.set(change);
            resolve();
        }
        catch (error) {
            if (isLocked(error))
                locked = { error };
            reject(error);
        }
    }
};
/**
 * Saves the changes of a `transactWith`, inside {@link joinSaves} together with others of the same moment if the key store
 * is marked. The moment ends when no promise is left that can go on at once, so nothing waits for a timer or the network.
 *
 * @param isRetry - after a pause that the others had as well. Each comes back in a timer of its own, so the moment lasts
 * until all timers that are due have run
 * @returns a promise that ends once this change is saved, or can't be
 */
export const save = (store, change, isRetry = false) => {
    const groups = canJoin(store) ? current.getStore() : undefined;
    if (!groups)
        return store.set(change);
    return new Promise((resolve, reject) => {
        const group = groups.get(store);
        if (group) {
            group.push({ change, resolve, reject });
            return;
        }
        const started = [{ change, resolve, reject }];
        groups.set(store, started);
        const start = () => {
            groups.delete(store);
            void saveTogether(store, started);
        };
        if (isRetry)
            setImmediate(start);
        else
            process.nextTick(start);
    });
};
