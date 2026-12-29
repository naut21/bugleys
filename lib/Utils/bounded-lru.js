import { LRUCache } from 'lru-cache';
const countEntry = () => 1;
/**
 * An LRU cache of at most `maxEntries` entries that takes memory as it fills. With `max`, lru-cache allocates its
 * arrays for the whole limit in the constructor: about 450 KB for an empty cache of 10,000 entries with a TTL,
 * for every socket. A size limit where each entry counts as 1 evicts the same entries, but lets the arrays grow.
 *
 * Read the limit of such a cache from `maxSize`; its `max` is 0.
 */
export const makeBoundedLRU = (maxEntries, options) => new LRUCache({ ...options, maxSize: maxEntries, sizeCalculation: countEntry });
/**
 * A cache like that for a socket, made with its first entry. Even an empty one takes more than 1 KB, and a socket has
 * about 15 of which most stay empty.
 */
export class OnDemandLRU {
    constructor(maxEntries, options) {
        this.maxEntries = maxEntries;
        this.options = options;
    }
    get size() {
        return this.cache?.size ?? 0;
    }
    get(key) {
        return this.cache?.get(key);
    }
    peek(key) {
        return this.cache?.peek(key);
    }
    has(key) {
        return !!this.cache?.has(key);
    }
    set(key, value) {
        this.cache ?? (this.cache = makeBoundedLRU(this.maxEntries, this.options));
        this.cache.set(key, value);
    }
    delete(key) {
        return !!this.cache?.delete(key);
    }
    clear() {
        this.cache?.clear();
        this.cache = undefined;
    }
    keys() {
        return this.cache?.keys() ?? [];
    }
}
