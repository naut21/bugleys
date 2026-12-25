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
