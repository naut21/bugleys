const allocationHooks = Symbol('preKeyAllocation');
/** Marks the work of a transaction as one that only makes new pre-keys. */
export const preKeyAllocation = (hooks, work) => Object.assign(work, { [allocationHooks]: hooks });
/** The hooks for saving what `work` changed. None if it changed anything else, as that must always be saved. */
export const getAllocationHooks = (work, mutations) => work[allocationHooks] && Object.keys(mutations).every(type => type === 'pre-key') ? work[allocationHooks] : undefined;
/**
 * Pre-key validation + transactional-cache projection.
 *
 * Stage 1 dropped the per-instance `PQueue` map that used to live here. All
 * serialization now happens through the {@link LockManager} held by the
 * caller (`auth-utils.addTransactionCapability`), so the validation read and
 * the durable write share one critical section (closes the H2 race).
 *
 * Methods here are pure data-mutation helpers — they assume the caller is
 * already holding any locks required by the store contract.
 */
export class PreKeyManager {
    constructor(store, logger) {
        this.store = store;
        this.logger = logger;
    }
    /** Whether the store has another key at one of these IDs. The same key can be there after a save that failed late. */
    async isTaken({ 'pre-key': pending = {} }) {
        const stored = await this.store.get('pre-key', Object.keys(pending));
        return Object.entries(pending).some(([id, key]) => {
            const other = stored[id];
            // some stores give the bytes as parsed JSON
            return !!key && !!other && !Buffer.from(other.public).equals(key.public);
        });
    }
    /**
     * In-transaction processing: apply updates to the in-memory cache &
     * mutation set, and route deletions through {@link processDeletions}.
     * Caller holds the outer transaction lock.
     */
    async processOperations(data, keyType, transactionCache, mutations, isInTransaction, transaction) {
        const keyData = data[keyType];
        if (!keyData)
            return;
        // Concrete typed bucket references — internal logic uses the precise
        // `SignalDataTypeMap[T] | null` value type instead of `any`. The
        // SignalDataSet container is a distributed mapped type and assigning
        // a non-distributed bucket back to it requires a narrow cast at the
        // boundary (the only `as` cast remaining; pre-Stage-1 used `as any`).
        const cacheBucket = transactionCache[keyType] ?? {};
        const mutationsBucket = mutations[keyType] ?? {};
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        transactionCache[keyType] = cacheBucket;
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        mutations[keyType] = mutationsBucket;
        const deletions = [];
        const updates = {};
        for (const keyId in keyData) {
            const value = keyData[keyId];
            if (value === null) {
                deletions.push(keyId);
            }
            else if (value !== undefined) {
                updates[keyId] = value;
            }
        }
        if (Object.keys(updates).length > 0) {
            Object.assign(cacheBucket, updates);
            Object.assign(mutationsBucket, updates);
        }
        if (deletions.length > 0) {
            await this.processDeletions(keyType, deletions, transactionCache, mutations, isInTransaction, transaction);
        }
    }
    /**
     * Non-transactional pre-deletion validation: drop deletions from `data`
     * whose targets don't exist in the store. Mutates `data` in place. The
     * caller is expected to hold a lock that spans this validation read *and*
     * the subsequent durable write — otherwise a concurrent writer can flip
     * the existence state between our read and the caller's write (H2).
     */
    async validateDeletions(data, keyType) {
        const keyData = data[keyType];
        if (!keyData)
            return;
        const deletionIds = Object.keys(keyData).filter(id => keyData[id] === null);
        if (deletionIds.length === 0)
            return;
        const existingKeys = await this.store.get(keyType, deletionIds);
        for (const keyId of deletionIds) {
            if (!existingKeys[keyId]) {
                this.logger.warn({ keyType, keyId }, 'skipping deletion of non-existent record');
                delete data[keyType][keyId];
            }
        }
    }
    async processDeletions(keyType, ids, transactionCache, mutations, isInTransaction, transaction) {
        const cacheBucket = transactionCache[keyType];
        const mutationsBucket = mutations[keyType];
        if (isInTransaction) {
            // Check the transaction cache first; fall back to the backing store for
            // keys that were not read earlier in this transaction.
            const uncachedIds = [];
            for (const keyId of ids) {
                if (!cacheBucket || !Object.prototype.hasOwnProperty.call(cacheBucket, keyId)) {
                    uncachedIds.push(keyId);
                }
                else if (cacheBucket[keyId]) {
                    cacheBucket[keyId] = null;
                    if (mutationsBucket)
                        mutationsBucket[keyId] = null;
                }
                else {
                    this.logger.warn({ keyType, keyId }, 'skipping deletion of non-existent record (in transaction)');
                }
            }
            if (!uncachedIds.length)
                return;
            const existingKeys = await this.store.get(keyType, uncachedIds);
            if (transaction?.sealed)
                return;
            for (const keyId of uncachedIds) {
                // A later set in this transaction takes precedence over the snapshot from the store.
                if (mutationsBucket && keyId in mutationsBucket)
                    continue;
                if (existingKeys[keyId]) {
                    if (cacheBucket)
                        cacheBucket[keyId] = null;
                    if (mutationsBucket)
                        mutationsBucket[keyId] = null;
                }
                else {
                    this.logger.warn({ keyType, keyId }, 'skipping deletion of non-existent record (in transaction)');
                }
            }
        }
        else {
            // Outside transaction, validate against store
            const existingKeys = await this.store.get(keyType, ids);
            for (const keyId of ids) {
                if (existingKeys[keyId]) {
                    if (cacheBucket)
                        cacheBucket[keyId] = null;
                    if (mutationsBucket)
                        mutationsBucket[keyId] = null;
                }
                else {
                    this.logger.warn({ keyType, keyId }, 'skipping deletion of non-existent record');
                }
            }
        }
    }
}
