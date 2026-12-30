import { startExpiring, stopExpiring, TtlCache } from './ttl-cache.js';
const PRE_KEY = 'pre-key.';
const PAGE_SIZE = 64;
const PAIR_BYTES = 64;
/** The ID of a record that can go in a page: a pre-key with a plain number as ID */
const toPreKeyId = (key) => {
    if (!key.startsWith(PRE_KEY))
        return;
    const id = Number(key.slice(PRE_KEY.length));
    return Number.isSafeInteger(id) && id >= 0 && key === PRE_KEY + id ? id : undefined;
};
const isRawPair = (value) => {
    const pair = value;
    return pair?.public?.length === 32 && pair.private?.length === 32;
};
/**
 * The cache in front of a key store. A login has hundreds of pre-keys, which as single entries take about ten times
 * the memory of their bytes, so it keeps those together in pages. Only this cache does that: the store
 * still has one record per key.
 */
export class SignalKeyCache {
    /** @param ttl - how long records stay, in seconds */
    constructor(ttl) {
        this.records = new TtlCache({ stdTTL: ttl });
        this.ttlMs = ttl * 1000;
    }
    get(key) {
        const id = toPreKeyId(key);
        const page = id !== undefined && this.pages?.get(Math.floor(id / PAGE_SIZE));
        if (page && page.expiresAt[id % PAGE_SIZE] > performance.now()) {
            const start = (id % PAGE_SIZE) * PAIR_BYTES;
            const pair = {
                public: Buffer.from(page.pairs.subarray(start, start + 32)),
                private: Buffer.from(page.pairs.subarray(start + 32, start + PAIR_BYTES))
            };
            return pair;
        }
        return this.records.get(key);
    }
    set(key, value) {
        const id = toPreKeyId(key);
        if (id === undefined || !isRawPair(value)) {
            this.del(key);
            this.records.set(key, value);
            return;
        }
        this.records.del(key);
        this.pages ?? (this.pages = new Map());
        const index = Math.floor(id / PAGE_SIZE);
        let page = this.pages.get(index);
        if (!page) {
            page = { pairs: new Uint8Array(PAGE_SIZE * PAIR_BYTES), expiresAt: new Float64Array(PAGE_SIZE), count: 0 };
            this.pages.set(index, page);
        }
        const slot = id % PAGE_SIZE;
        if (!page.expiresAt[slot])
            page.count++;
        page.pairs.set(value.public, slot * PAIR_BYTES);
        page.pairs.set(value.private, slot * PAIR_BYTES + 32);
        page.expiresAt[slot] = performance.now() + this.ttlMs;
        startExpiring(this);
    }
    /**
     * Writes a batch of `pre-key` entries with one timestamp read, one expiry
     * registration, and cached page lookups across consecutive numeric IDs.
     */
    setPreKeys(entries, isOutdated) {
        const expiresAt = performance.now() + this.ttlMs;
        let updated = 0;
        let anyPaged = false;
        let lastIndex = -1;
        let lastPage;
        for (const idStr in entries) {
            if (isOutdated?.(PRE_KEY + idStr))
                continue;
            const value = entries[idStr];
            if (value === null || value === undefined) {
                this.del(PRE_KEY + idStr);
                updated += 1;
                continue;
            }
            const id = Number(idStr);
            if (!Number.isSafeInteger(id) || id < 0 || String(id) !== idStr || !isRawPair(value)) {
                const key = PRE_KEY + idStr;
                this.del(key);
                this.records.set(key, value);
                updated += 1;
                continue;
            }
            if (this.records.size)
                this.records.del(PRE_KEY + idStr);
            this.pages ?? (this.pages = new Map());
            const index = Math.floor(id / PAGE_SIZE);
            let page = index === lastIndex ? lastPage : this.pages.get(index);
            if (!page) {
                page = { pairs: new Uint8Array(PAGE_SIZE * PAIR_BYTES), expiresAt: new Float64Array(PAGE_SIZE), count: 0 };
                this.pages.set(index, page);
            }
            lastIndex = index;
            lastPage = page;
            const slot = id % PAGE_SIZE;
            if (!page.expiresAt[slot])
                page.count++;
            page.pairs.set(value.public, slot * PAIR_BYTES);
            page.pairs.set(value.private, slot * PAIR_BYTES + 32);
            page.expiresAt[slot] = expiresAt;
            anyPaged = true;
            updated += 1;
        }
        if (anyPaged)
            startExpiring(this);
        return updated;
    }
    del(key) {
        this.records.del(key);
        const id = toPreKeyId(key);
        if (id !== undefined)
            this.dropPreKey(Math.floor(id / PAGE_SIZE), id % PAGE_SIZE);
    }
    flushAll() {
        this.records.flushAll();
        this.pages = undefined;
        stopExpiring(this);
    }
    expire(now, budget = { remaining: 2000 }) {
        const pages = this.pages;
        if (!pages)
            return;
        const slots = pages.size * PAGE_SIZE;
        if (slots <= budget.remaining) {
            pages.forEach(({ expiresAt }, index) => {
                for (let slot = 0; slot < PAGE_SIZE; slot++) {
                    const exp = expiresAt[slot];
                    if (exp > 0 && exp <= now)
                        this.dropPreKey(index, slot);
                }
            });
            budget.remaining -= slots;
            return;
        }
        return this.expireChunked(now, budget);
    }
    *expireChunked(now, budget) {
        const pages = this.pages;
        if (!pages)
            return;
        for (const [index, { expiresAt }] of pages) {
            for (let slot = 0; slot < PAGE_SIZE; slot++) {
                const exp = expiresAt[slot];
                if (exp > 0 && exp <= now)
                    this.dropPreKey(index, slot);
            }
            budget.remaining -= PAGE_SIZE;
            if (budget.remaining <= 0) {
                yield;
                // emptied in the meantime: what is here now has just been saved
                if (this.pages !== pages)
                    return;
            }
        }
    }
    dropPreKey(index, slot) {
        const page = this.pages?.get(index);
        if (!page?.expiresAt[slot])
            return;
        page.expiresAt[slot] = 0;
        page.pairs.fill(0, slot * PAIR_BYTES, (slot + 1) * PAIR_BYTES);
        if (--page.count)
            return;
        this.pages.delete(index);
        if (!this.pages.size) {
            this.pages = undefined;
            stopExpiring(this);
        }
    }
}
