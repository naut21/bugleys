import { afterTransaction, sealedTransaction } from '../Utils/async-context.js';
import { LiveMap } from '../Utils/live-map.js';
import { memberInsert, onRollback } from '../Utils/member-pairs.js';
import { TtlCache } from '../Utils/ttl-cache.js';
import { isHostedLidUser, isHostedPnUser, isLidUser, isPnUser, jidDecode, jidNormalizedUser, WAJIDDomains } from '../WABinary/index.js';
const isLid = (jid) => isLidUser(jid) || isHostedLidUser(jid);
const isPn = (jid) => isPnUser(jid) || isHostedPnUser(jid);
/** The pairs that the store doesn't have, with each named device of a contact. */
const newPairs = (pairs, stored) => pairs
    .filter(({ pnUser, lidUser }) => stored[pnUser] !== lidUser)
    .flatMap(({ source, companions = [] }) => [source, ...companions.map(pn => ({ pn, lid: source.lid }))]);
const sharesUser = (a, b) => {
    const [few, many] = a.size < b.size ? [a, b] : [b, a];
    for (const user of few.keys())
        if (many.has(user))
            return true;
    return false;
};
export class LIDMappingStore {
    constructor(keys, logger, pnToLIDFunc, onMappingUpdate) {
        this.mappingCache = new TtlCache({
            stdTTL: 3 * 24 * 60 * 60, // 3 days
            updateAgeOnGet: true
        });
        this.inflightLIDLookups = new LiveMap();
        this.inflightPNLookups = new LiveMap();
        /** the saves that may be changing the store right now */
        this.saving = new Set();
        /** for each read that is still in use: the saves that may have changed the store since it began */
        this.reads = new Set();
        this.keys = keys;
        this.pnToLIDFunc = pnToLIDFunc;
        this.onMappingUpdate = onMappingUpdate;
        this.logger = logger;
    }
    /** Call it before reading, and `reads.delete` when what was read isn't needed any more. */
    startRead() {
        const savesSince = [...this.saving];
        this.reads.add(savesSince);
        return savesSince;
    }
    /** Reads rows, and remembers the pairs in them that no save has changed in the meantime. */
    async readPairs(ids, toPair) {
        const savesSince = this.startRead();
        try {
            const stored = await this.keys.get('lid-mapping', ids);
            for (const id of ids) {
                const value = stored[id];
                if (!value || typeof value !== 'string')
                    continue;
                const { pnUser, lidUser } = toPair(id, value);
                if (savesSince.some(({ byPn, byLid }) => byPn.has(pnUser) || byLid.has(lidUser)))
                    continue;
                this.mappingCache.set(`pn:${pnUser}`, lidUser);
                this.mappingCache.set(`lid:${lidUser}`, pnUser);
            }
            return stored;
        }
        finally {
            this.reads.delete(savesSince);
        }
    }
    startSave(pairs, ownRead) {
        this.saving.add(pairs);
        for (const savesSince of this.reads)
            if (savesSince !== ownRead)
                savesSince.push(pairs);
    }
    async storeLIDPNMappings(pairs, options) {
        if (pairs.length === 0)
            return;
        // Resolve conflicts before skipping cache hits. The last pair wins per PN and per LID.
        const byPn = new Map();
        const byLid = new Map();
        for (const source of pairs) {
            const { lid, pn } = source;
            const reversed = isPn(lid) && isLid(pn);
            if (!reversed && !(isLid(lid) && isPn(pn))) {
                this.logger.warn(`Invalid LID-PN mapping: ${lid}, ${pn}`);
                continue;
            }
            const lidDecoded = jidDecode(reversed ? pn : lid);
            const pnDecoded = jidDecode(reversed ? lid : pn);
            if (!lidDecoded || !pnDecoded)
                continue;
            const pnUser = pnDecoded.user;
            const lidUser = lidDecoded.user;
            const otherPn = byLid.get(lidUser);
            if (otherPn && otherPn !== pnUser)
                byPn.delete(otherPn);
            const previous = byPn.get(pnUser);
            if (previous && previous.lidUser !== lidUser)
                byLid.delete(previous.lidUser);
            // A device-specific occurrence can be the only way a get/set store
            // knows about that companion, even if the user appears again.
            let companions = previous?.companions;
            if (previous && jidDecode(previous.source.pn)?.device)
                (companions ?? (companions = [])).push(previous.source.pn);
            byPn.set(pnUser, {
                companions,
                source: reversed ? { pn: lid, lid: pn } : source,
                pnUser,
                lidUser,
                pnServer: pnDecoded.server === 'hosted' ? 'hosted' : 's.whatsapp.net',
                lidServer: lidDecoded.server === 'hosted.lid' ? 'hosted.lid' : 'lid'
            });
            byLid.set(lidUser, pnUser);
        }
        // New pairs need both directions to find stale entries. Each user occurs at most once.
        const pending = [];
        let insert = options?.fresh ? memberInsert(this.keys) : undefined;
        for (const pair of byPn.values()) {
            const { pnUser, lidUser } = pair;
            if (this.mappingCache.size) {
                const lid = this.mappingCache.get(`pn:${pnUser}`);
                const pn = this.mappingCache.get(`lid:${lidUser}`);
                const failed = this.mappingCache.get(`failed:${pnUser}`);
                if (lid === lidUser && pn === pnUser && failed !== lidUser)
                    continue;
                if (lid || pn || failed)
                    insert = undefined;
            }
            if (insert && (!/^\d+$/.test(pnUser) || !/^\d+$/.test(lidUser)))
                insert = undefined;
            pending.push(pair);
        }
        if (!pending.length)
            return;
        const saved = { byPn, byLid };
        const savesSince = this.startRead();
        const isOutdated = () => savesSince.some(other => sharesUser(other.byPn, byPn) || sharesUser(other.byLid, byLid));
        let writes = [];
        let known;
        try {
            if (insert && pending.length >= 16) {
                this.startSave(saved, savesSince);
                known = await insert(pending);
                // nothing was saved, so nobody has to read again because of it
                if (!known)
                    this.saving.delete(saved);
            }
            const cacheEvictions = new Set();
            if (known) {
                writes = pending;
            }
            else {
                const readKeys = [];
                for (const { pnUser, lidUser } of pending)
                    readKeys.push(pnUser, `${lidUser}_reverse`);
                let stored = await this.keys.get('lid-mapping', readKeys);
                // A save started before rollback must not open a new transaction with the old snapshot.
                if (sealedTransaction(this.keys))
                    return;
                // A session move immediately saves its pair. Re-read in that rare case
                // so remaps and failed saves are resolved against the committed state.
                const toMove = options?.moveSessions ? newPairs(pending, stored) : [];
                if (toMove.length && (await options.moveSessions(toMove))) {
                    return await this.storeLIDPNMappings(pairs, { ...options, moveSessions: undefined });
                }
                if (toMove.length && sealedTransaction(this.keys))
                    return;
                // Stale key to the value it must still hold for deletion to be safe.
                const deletions = new Map();
                const compare = () => {
                    writes = [];
                    deletions.clear();
                    for (const pair of pending) {
                        const { pnUser, lidUser } = pair;
                        const savedLid = stored[pnUser];
                        const savedPn = stored[`${lidUser}_reverse`];
                        const cachedLid = this.mappingCache.get(`pn:${pnUser}`);
                        const cachedPn = this.mappingCache.get(`lid:${lidUser}`);
                        // A failed write may have left the cache and store pointing to different users.
                        let stale = false;
                        for (const old of [cachedLid, savedLid]) {
                            if (old && old !== lidUser) {
                                deletions.set(`${old}_reverse`, pnUser);
                                cacheEvictions.add(`lid:${old}`);
                                stale = true;
                            }
                        }
                        for (const old of [cachedPn, savedPn]) {
                            if (old && old !== pnUser) {
                                deletions.set(old, lidUser);
                                cacheEvictions.add(`pn:${old}`);
                                stale = true;
                            }
                        }
                        // A crash can leave only one direction in stores that save record by record, so both must be there.
                        const isSaved = savedLid === lidUser && savedPn === pnUser;
                        if (!stale && isSaved && this.mappingCache.get(`failed:${pnUser}`) !== lidUser) {
                            this.mappingCache.set(`pn:${pnUser}`, lidUser);
                            this.mappingCache.set(`lid:${lidUser}`, pnUser);
                            continue;
                        }
                        writes.push(pair);
                    }
                };
                // Pairs that are saved already need no lock, so messages don't wait for each other here.
                if (!isOutdated()) {
                    compare();
                    if (!writes.length)
                        return;
                }
                try {
                    await this.keys.transaction(async () => {
                        // Only one save has this lock. If another one changed these contacts since the read, read them again.
                        if (isOutdated()) {
                            stored = await this.keys.get('lid-mapping', readKeys);
                            compare();
                            if (!writes.length)
                                return;
                        }
                        const batchData = {};
                        // Only remove a stale entry that still points back.
                        if (deletions.size > 0) {
                            const verify = await this.keys.get('lid-mapping', [...deletions.keys()]);
                            for (const [key, expected] of deletions) {
                                if (verify[key] === expected)
                                    batchData[key] = null;
                            }
                        }
                        // An assignment in this batch takes precedence over a deletion.
                        for (const { pnUser, lidUser } of writes) {
                            batchData[pnUser] = lidUser;
                            batchData[`${lidUser}_reverse`] = pnUser;
                        }
                        this.logger.trace({ count: writes.length }, 'storing pn mappings');
                        this.startSave(saved, savesSince);
                        await this.keys.set({ 'lid-mapping': batchData });
                    }, 'lid-mapping');
                }
                catch (err) {
                    for (const { pnUser, lidUser } of writes)
                        this.mappingCache.set(`failed:${pnUser}`, lidUser);
                    throw err;
                }
            }
            // Update cache after successful DB write
            for (const key of cacheEvictions) {
                this.mappingCache.del(key);
            }
            for (const { pnUser, lidUser } of writes) {
                this.mappingCache.set(`pn:${pnUser}`, lidUser);
                this.mappingCache.set(`lid:${lidUser}`, pnUser);
                this.mappingCache.del(`failed:${pnUser}`);
            }
            onRollback(this.keys, () => {
                // The store decides which pair survived. What another save put here in the meantime is newer and stays.
                for (const { pnUser, lidUser } of writes) {
                    if (this.mappingCache.get(`pn:${pnUser}`) === lidUser)
                        this.mappingCache.del(`pn:${pnUser}`);
                    if (this.mappingCache.get(`lid:${lidUser}`) === pnUser)
                        this.mappingCache.del(`lid:${lidUser}`);
                    this.mappingCache.del(`failed:${pnUser}`);
                }
            });
        }
        finally {
            this.saving.delete(saved);
            this.reads.delete(savesSince);
        }
        if (options?.emit !== false && this.onMappingUpdate) {
            for (const { pnUser, lidUser, pnServer, lidServer } of writes) {
                if (known?.has(pnUser))
                    continue;
                try {
                    this.onMappingUpdate({ lid: `${lidUser}@${lidServer}`, pn: `${pnUser}@${pnServer}` });
                }
                catch (err) {
                    // the pair is saved, so a failing listener must not fail the caller
                    this.logger.error({ err }, 'LID mapping listener failed');
                }
            }
        }
    }
    async getLIDForPN(pn, options) {
        return (await this.getLIDsForPNs([pn], options))?.[0]?.lid || null;
    }
    async getLIDsForPNs(pns, options) {
        if (pns.length === 0)
            return null;
        const sortedPns = [...new Set(pns)].sort();
        const cacheKey = `${options?.useUSync === false ? 'local:' : 'lookup:'}${sortedPns.join(',')}`;
        const inflight = this.inflightLIDLookups.get(cacheKey);
        if (inflight) {
            this.logger.trace(`Coalescing getLIDsForPNs request for ${sortedPns.length} PNs`);
            return inflight;
        }
        const promise = this._getLIDsForPNsImpl(pns, options?.useUSync !== false);
        this.inflightLIDLookups.set(cacheKey, promise);
        try {
            return await promise;
        }
        finally {
            this.inflightLIDLookups.delete(cacheKey);
        }
    }
    async _getLIDsForPNsImpl(pns, useUSync) {
        const usyncFetch = {};
        const successfulPairs = {};
        const pending = [];
        const addResolvedPair = (pn, decoded, lidUser) => {
            const normalizedLidUser = lidUser.toString();
            if (!normalizedLidUser) {
                this.logger.warn(`Invalid or empty LID user for PN ${pn}: lidUser = "${lidUser}"`);
                return false;
            }
            // Push the PN device ID to the LID to maintain device separation
            const pnDevice = decoded.device !== undefined ? decoded.device : 0;
            const deviceSpecificLid = `${normalizedLidUser}${!!pnDevice ? `:${pnDevice}` : ``}@${decoded.server === 'hosted' ? 'hosted.lid' : 'lid'}`;
            this.logger.trace(`getLIDForPN: ${pn} → ${deviceSpecificLid} (user mapping with device ${pnDevice})`);
            successfulPairs[pn] = { lid: deviceSpecificLid, pn };
            return true;
        };
        for (const pn of pns) {
            if (!isPn(pn))
                continue;
            const decoded = jidDecode(pn);
            if (!decoded)
                continue;
            const pnUser = decoded.user;
            const cached = this.mappingCache.get(`pn:${pnUser}`);
            if (cached && typeof cached === 'string') {
                if (!addResolvedPair(pn, decoded, cached)) {
                    this.logger.warn(`Invalid entry for ${pn} (pair not resolved)`);
                    continue;
                }
                continue;
            }
            pending.push({ pn, pnUser, decoded });
        }
        if (pending.length) {
            const pnUsers = [...new Set(pending.map(item => item.pnUser))];
            const stored = await this.readPairs(pnUsers, (pnUser, lidUser) => ({ pnUser, lidUser }));
            for (const { pn, pnUser, decoded } of pending) {
                const cached = this.mappingCache.get(`pn:${pnUser}`) || stored[pnUser];
                if (cached && typeof cached === 'string') {
                    if (!addResolvedPair(pn, decoded, cached)) {
                        this.logger.warn(`Invalid entry for ${pn} (pair not resolved)`);
                        continue;
                    }
                }
                else if (useUSync) {
                    this.logger.trace(`No LID mapping found for PN user ${pnUser}; batch getting from USync`);
                    const device = decoded.device || 0;
                    let normalizedPn = jidNormalizedUser(pn);
                    if (isHostedPnUser(normalizedPn)) {
                        normalizedPn = `${pnUser}@s.whatsapp.net`;
                    }
                    if (!usyncFetch[normalizedPn]) {
                        usyncFetch[normalizedPn] = [device];
                    }
                    else {
                        usyncFetch[normalizedPn]?.push(device);
                    }
                }
            }
        }
        if (useUSync && Object.keys(usyncFetch).length > 0) {
            const result = await this.pnToLIDFunc?.(Object.keys(usyncFetch));
            if (result && result.length > 0) {
                // The server response can arrive after the transaction that started the lookup.
                await afterTransaction(this.keys, () => this.storeLIDPNMappings(result))();
                for (const pair of result) {
                    const pnDecoded = jidDecode(pair.pn);
                    const pnUser = pnDecoded?.user;
                    if (!pnUser)
                        continue;
                    const lidUser = jidDecode(pair.lid)?.user;
                    if (!lidUser)
                        continue;
                    for (const device of usyncFetch[pair.pn]) {
                        const deviceSpecificLid = `${lidUser}${!!device ? `:${device}` : ``}@${device === 99 ? 'hosted.lid' : 'lid'}`;
                        this.logger.trace(`getLIDForPN: USYNC success for ${pair.pn} → ${deviceSpecificLid} (user mapping with device ${device})`);
                        const deviceSpecificPn = `${pnUser}${!!device ? `:${device}` : ``}@${device === 99 ? 'hosted' : 's.whatsapp.net'}`;
                        successfulPairs[deviceSpecificPn] = { lid: deviceSpecificLid, pn: deviceSpecificPn };
                    }
                }
            }
            else {
                this.logger.warn('USync fetch yielded no results for pending PNs');
            }
        }
        return Object.values(successfulPairs).length > 0 ? Object.values(successfulPairs) : null;
    }
    async getPNForLID(lid) {
        return (await this.getPNsForLIDs([lid]))?.[0]?.pn || null;
    }
    async getPNsForLIDs(lids) {
        if (lids.length === 0)
            return null;
        const sortedLids = [...new Set(lids)].sort();
        const cacheKey = sortedLids.join(',');
        const inflight = this.inflightPNLookups.get(cacheKey);
        if (inflight) {
            this.logger.trace(`Coalescing getPNsForLIDs request for ${sortedLids.length} LIDs`);
            return inflight;
        }
        const promise = this._getPNsForLIDsImpl(lids);
        this.inflightPNLookups.set(cacheKey, promise);
        try {
            return await promise;
        }
        finally {
            this.inflightPNLookups.delete(cacheKey);
        }
    }
    async _getPNsForLIDsImpl(lids) {
        const successfulPairs = {};
        const pending = [];
        const addResolvedPair = (lid, decoded, pnUser) => {
            if (!pnUser || typeof pnUser !== 'string') {
                return false;
            }
            const lidDevice = decoded.device !== undefined ? decoded.device : 0;
            const pnJid = `${pnUser}:${lidDevice}@${decoded.domainType === WAJIDDomains.HOSTED_LID ? 'hosted' : 's.whatsapp.net'}`;
            this.logger.trace(`Found reverse mapping: ${lid} → ${pnJid}`);
            successfulPairs[lid] = { lid, pn: pnJid };
            return true;
        };
        for (const lid of lids) {
            if (!isLid(lid))
                continue;
            const decoded = jidDecode(lid);
            if (!decoded)
                continue;
            const lidUser = decoded.user;
            const cached = this.mappingCache.get(`lid:${lidUser}`);
            if (cached && typeof cached === 'string') {
                addResolvedPair(lid, decoded, cached);
                continue;
            }
            pending.push({ lid, lidUser, decoded });
        }
        if (pending.length) {
            const reverseKeys = [...new Set(pending.map(item => `${item.lidUser}_reverse`))];
            const stored = await this.readPairs(reverseKeys, (key, pnUser) => ({
                pnUser,
                lidUser: key.slice(0, -'_reverse'.length)
            }));
            for (const { lid, lidUser, decoded } of pending) {
                const pnUser = this.mappingCache.get(`lid:${lidUser}`) || stored[`${lidUser}_reverse`];
                if (pnUser && typeof pnUser === 'string') {
                    addResolvedPair(lid, decoded, pnUser);
                }
                else {
                    this.logger.trace(`No reverse mapping found for LID user: ${lidUser}`);
                }
            }
        }
        return Object.values(successfulPairs).length ? Object.values(successfulPairs) : null;
    }
    /**
     * Close the cache and release resources
     */
    close() {
        this.mappingCache.close();
    }
}
// Capture the implementations at load time. Applications can replace either method.
const storeMappings = LIDMappingStore.prototype.storeLIDPNMappings;
const readMappings = LIDMappingStore.prototype.getLIDsForPNs;
export const storesMemberPairs = (store) => store.storeLIDPNMappings === storeMappings && store.getLIDsForPNs === readMappings;
