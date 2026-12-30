// Keep the shortcut private. A wrapped or overridden store must see normal
// get/set calls, even when it copied all the properties of a built-in store.
const inserts = new WeakMap();
export function withMemberInsert(keys, insert) {
    inserts.set(keys, { get: keys.get, set: keys.set, insert });
    return keys;
}
export const memberInsert = (keys) => {
    const saved = inserts.get(keys);
    if (saved?.get === keys.get && saved.set === keys.set)
        return saved.insert;
};
/** The records of transactions that move sessions to a LID. A watch leaves them out, as nothing stays under the number. */
export const sessionMoves = new WeakSet();
const sessionWatches = new WeakMap();
export const withSessionWatch = (keys, watch) => void sessionWatches.set(keys, watch);
/** Only for a store that `addTransactionCapability` made. */
export const watchSessions = (keys, work) => sessionWatches.get(keys)(work);
export const mappingTransactions = new WeakMap();
export const onRollback = (keys, undo) => {
    const tx = mappingTransactions.get(keys)?.();
    if (!tx)
        return;
    if (tx.sealed)
        undo();
    else
        (tx.onEnd ?? (tx.onEnd = [])).push(committed => {
            if (!committed)
                undo();
        });
};
