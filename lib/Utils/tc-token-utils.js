import { getBinaryNodeChild, getBinaryNodeChildren, isHostedLidUser, isHostedPnUser, isJidMetaAI, isLidUser, isPnUser, jidDecode, jidNormalizedUser } from '../WABinary/index.js';
import { afterTransaction, sealedTransaction } from './async-context.js';
import { describeError } from './describe-error.js';
import { unixTimestampSeconds } from './generics.js';
// Same phone-number pattern as WABinary's isJidBot, applied against the user
// part so the check is invariant to @c.us ↔ @s.whatsapp.net normalization.
const BOT_PHONE_REGEX = /^1313555\d{4}$|^131655500\d{2}$/;
const AI_HUB_LID_USER = '165332417282214';
/**
 * Mirrors WA Web's `Wid.isRegularUser()` (user ∧ ¬PSA ∧ ¬Bot ∧ ¬AiHub).
 * Works for both pre- and post-normalized JIDs (`@c.us` vs `@s.whatsapp.net`).
 */
export function isRegularUser(jid) {
    const decoded = jidDecode(jid);
    const user = decoded?.user;
    if (!jid || !user)
        return false;
    if (user === '0')
        return false; // PSA
    if (BOT_PHONE_REGEX.test(user))
        return false; // Bot by phone pattern
    if (isJidMetaAI(jid))
        return false; // MetaAI (@bot server)
    if (user === AI_HUB_LID_USER && decoded.server === 'lid')
        return false; // AiHub (WAWebWid.isAiHub)
    return !!(isPnUser(jid) || isLidUser(jid) || isHostedPnUser(jid) || isHostedLidUser(jid) || jid.endsWith('@c.us'));
}
/** WA Web's defaults (AB props 865 and 909, 996 and 997): 4 weeks. The server can send others. */
export const DEFAULT_TC_TOKEN_LIFETIME = { duration: 604800, buckets: 4 };
/** What the server sent in December 2026: 26 weeks */
const UNKNOWN_TC_TOKEN_LIFETIME = { duration: 604800, buckets: 26 };
/** WAWebTrustedContactsUtils caps the length at 180 days */
const TC_TOKEN_MAX_BUCKET_DURATION = 15552000;
/** Sentinel key under `tctoken` store holding a JSON array of tracked storage JIDs for cross-session pruning. */
export const TC_TOKEN_INDEX_KEY = '__index';
/** Read the persisted tctoken JID index and return its entries (never contains the sentinel key itself). */
export async function readTcTokenIndex(keys) {
    const data = await keys.get('tctoken', [TC_TOKEN_INDEX_KEY]);
    const entry = data[TC_TOKEN_INDEX_KEY];
    if (!entry?.token?.length)
        return [];
    try {
        const parsed = JSON.parse(Buffer.from(entry.token).toString());
        if (!Array.isArray(parsed))
            return [];
        return parsed.filter((j) => typeof j === 'string' && j.length > 0 && j !== TC_TOKEN_INDEX_KEY);
    }
    catch {
        return [];
    }
}
/** Build a SignalDataSet fragment that writes the merged index (persisted ∪ added) under the sentinel key.
 *
 * @deprecated Prefer {@link commitTcTokenWithIndex}, which performs the read
 * → merge → write atomically under a `transactWith` lock on the index
 * record. This helper still works but the caller must arrange its own
 * locking to avoid two concurrent invocations each reading the same
 * pre-merge state and clobbering each other's additions on commit.
 */
export async function buildMergedTcTokenIndexWrite(keys, addedJids) {
    const persisted = await readTcTokenIndex(keys);
    const merged = new Set(persisted);
    for (const jid of addedJids) {
        if (jid && jid !== TC_TOKEN_INDEX_KEY)
            merged.add(jid);
    }
    return {
        [TC_TOKEN_INDEX_KEY]: { token: Buffer.from(JSON.stringify([...merged])) }
    };
}
/**
 * Atomically commit a tctoken index update (and any accompanying per-jid
 * token writes) under a `transactWith` lock on the index record.
 *
 * Two concurrent callers using {@link buildMergedTcTokenIndexWrite} + a manual
 * `keys.set` would each read the same pre-merge state and then commit
 * their own merge, losing the other's additions. Wrapping the read +
 * write in one transactWith on `{ type: 'tctoken', id: '__index' }`
 * serializes them through the LockManager. Per-jid token writes can
 * piggyback on the same transactWith by passing them in `extraWrites`
 * — they're committed in the same atomic `state.set` as the index
 * update, so a partial-commit window cannot exist.
 *
 * Records held: the index sentinel + every per-jid key in `extraWrites`.
 * Concurrent callers touching disjoint jids and not the index proceed
 * in parallel.
 */
export async function commitTcTokenWithIndex(keys, addedJids, extraWrites, signal) {
    const recordIds = [TC_TOKEN_INDEX_KEY, ...Object.keys(extraWrites ?? {})];
    await keys.transactWith({ records: recordIds.map(id => ({ type: 'tctoken', id })) }, async () => {
        if (signal?.aborted)
            return;
        const persisted = await readTcTokenIndex(keys);
        // The socket may have logged out while the store was reading the old index.
        if (signal?.aborted)
            return;
        const merged = new Set(persisted);
        for (const jid of addedJids) {
            if (jid && jid !== TC_TOKEN_INDEX_KEY)
                merged.add(jid);
        }
        await keys.set({
            tctoken: {
                ...(extraWrites ?? {}),
                [TC_TOKEN_INDEX_KEY]: { token: Buffer.from(JSON.stringify([...merged])) }
            }
        });
    });
}
/** Whether a token (or the record of one we sent) is too old to use. Without `lifetime`, WA Web's defaults count. */
export function isTcTokenExpired(timestamp, { duration, buckets } = DEFAULT_TC_TOKEN_LIFETIME) {
    if (timestamp === null || timestamp === undefined)
        return true;
    const ts = typeof timestamp === 'string' ? parseInt(timestamp) : timestamp;
    if (isNaN(ts))
        return true;
    const length = Math.min(duration, TC_TOKEN_MAX_BUCKET_DURATION);
    const currentBucket = Math.floor(Date.now() / 1000 / length);
    return ts < (currentBucket - (buckets - 1)) * length;
}
/** Whether a token may be deleted. Until the server told the `lifetime`, only what is too old in any case. */
export const canDeleteTcToken = (timestamp, lifetime) => isTcTokenExpired(timestamp, lifetime ?? UNKNOWN_TC_TOKEN_LIFETIME);
export function shouldSendNewTcToken(senderTimestamp, { duration } = DEFAULT_TC_TOKEN_LIFETIME) {
    if (senderTimestamp === undefined)
        return true;
    const now = Math.floor(Date.now() / 1000);
    return Math.floor(now / duration) > Math.floor(senderTimestamp / duration);
}
/** Resolve JID to LID for tctoken storage (WA Web stores under LID) */
export async function resolveTcTokenJid(jid, getLIDForPN) {
    if (isLidUser(jid))
        return jid;
    const lid = await getLIDForPN(jid);
    return lid ?? jid;
}
/** Resolve target JID for issuing privacy token based on AB prop 14303 */
export async function resolveIssuanceJid(jid, issueToLid, getLIDForPN, getPNForLID) {
    if (issueToLid) {
        if (isLidUser(jid))
            return jid;
        const lid = await getLIDForPN(jid);
        return lid ?? jid;
    }
    if (!isLidUser(jid))
        return jid;
    if (getPNForLID) {
        const pn = await getPNForLID(jid);
        return pn ?? jid;
    }
    return jid;
}
export async function buildTcTokenFromJid({ authState, jid, baseContent = [], getLIDForPN, lifetime }) {
    try {
        const storageJid = await resolveTcTokenJid(jid, getLIDForPN);
        const tcTokenData = await authState.keys.get('tctoken', [storageJid]);
        const entry = tcTokenData?.[storageJid];
        const tcTokenBuffer = entry?.token;
        const timestamp = entry?.timestamp;
        if (!tcTokenBuffer?.length || timestamp === undefined || isTcTokenExpired(timestamp, lifetime)) {
            if (tcTokenBuffer && canDeleteTcToken(timestamp, lifetime)) {
                // Preserve senderTimestamp so shouldSendNewTcToken() keeps its dedupe state
                // after we drop the unusable peer token. Only wipe the record entirely when
                // there's nothing worth keeping.
                const cleared = entry?.senderTimestamp !== undefined
                    ? { token: Buffer.alloc(0), senderTimestamp: entry.senderTimestamp }
                    : null;
                await authState.keys.set({ tctoken: { [storageJid]: cleared } });
            }
            return baseContent.length > 0 ? baseContent : undefined;
        }
        baseContent.push({
            tag: 'tctoken',
            attrs: { t: String(timestamp) },
            content: tcTokenBuffer
        });
        return baseContent;
    }
    catch (error) {
        return baseContent.length > 0 ? baseContent : undefined;
    }
}
export async function storeTcTokensFromIqResult({ result, fallbackJid, keys, getLIDForPN, signal, onNewJidStored }) {
    const tokensNode = getBinaryNodeChild(result, 'tokens');
    if (!tokensNode)
        return;
    const tokenNodes = getBinaryNodeChildren(tokensNode, 'token');
    for (const tokenNode of tokenNodes) {
        if (tokenNode.attrs.type !== 'trusted_contact' || !(tokenNode.content instanceof Uint8Array)) {
            continue;
        }
        // In notifications tokenNode.attrs.jid is your own device JID, not the sender's
        const rawJid = jidNormalizedUser(fallbackJid || tokenNode.attrs.jid);
        if (!isRegularUser(rawJid))
            continue;
        const storageJid = await resolveTcTokenJid(rawJid, getLIDForPN);
        const existingTcData = await keys.get('tctoken', [storageJid]);
        if (signal?.aborted)
            return;
        const existingEntry = existingTcData[storageJid];
        const existingTs = existingEntry?.timestamp ? Number(existingEntry.timestamp) : 0;
        const incomingTs = tokenNode.attrs.t ? Number(tokenNode.attrs.t) : 0;
        // timestamp-less tokens would be immediately expired
        if (!incomingTs)
            continue;
        if (existingTs > 0 && existingTs > incomingTs)
            continue;
        await keys.set({
            tctoken: {
                [storageJid]: {
                    ...existingEntry,
                    token: Buffer.from(tokenNode.content),
                    timestamp: tokenNode.attrs.t
                }
            }
        });
        onNewJidStored?.(storageJid);
    }
}
const inFlightIssuances = new WeakMap();
/**
 * Reads the token that shows a contact you have talked before. WhatsApp wants it for some messages and calls.
 *
 * @param sock - the socket
 * @param jid - the contact
 * @param logger - gets errors
 * @param options - `useUSync: false` to use only LIDs already known, instead of asking WhatsApp
 * @returns the token, or `undefined` if there is none or it expired
 */
export async function readTcToken(sock, jid, logger, 
/** `useUSync: false` only uses the LIDs already known, instead of asking WhatsApp for a missing one */
options) {
    try {
        const { lidMapping } = sock.signalRepository;
        const storageJid = await resolveTcTokenJid(jidNormalizedUser(jid), pn => lidMapping.getLIDForPN(pn, options));
        const { [storageJid]: entry } = await sock.authState.keys.get('tctoken', [storageJid]);
        if (entry?.token?.length && !isTcTokenExpired(entry.timestamp, sock.serverProps?.tcTokenLifetime)) {
            return entry.token;
        }
    }
    catch (err) {
        // A token-store failure must not prevent placing a call.
        logger?.debug({ err: describeError(err), jid }, 'failed to read tctoken');
    }
}
/** Reads the tokens of several people at once, by the JID asked for. Uses only LIDs already known. */
export async function readTcTokens(sock, jids, logger) {
    const tokens = new Map();
    try {
        const { lidMapping } = sock.signalRepository;
        const storageJids = await Promise.all(jids.map(jid => resolveTcTokenJid(jidNormalizedUser(jid), pn => lidMapping.getLIDForPN(pn, { useUSync: false }))));
        const entries = await sock.authState.keys.get('tctoken', [...new Set(storageJids)]);
        for (const [index, jid] of jids.entries()) {
            const entry = entries[storageJids[index]];
            if (entry?.token?.length && !isTcTokenExpired(entry.timestamp, sock.serverProps?.tcTokenLifetime)) {
                tokens.set(jid, entry.token);
            }
        }
    }
    catch (err) {
        // what they are for also works without them
        logger?.debug({ err: describeError(err) }, 'failed to read tctokens');
    }
    return tokens;
}
/** The people to put in a group, with their tokens if WhatsApp wants them (WASmaxOutGroupsCreateRequest) */
export async function participantNodesWithTcTokens(sock, jids, enabled, logger) {
    // a copy, as the app may change its list meanwhile
    const people = [...jids];
    const tokens = enabled ? await readTcTokens(sock, people, logger) : undefined;
    return people.map(jid => {
        const token = tokens?.get(jid);
        return {
            tag: 'participant',
            attrs: { jid },
            ...(token ? { content: [{ tag: 'privacy', attrs: {}, content: token }] } : {})
        };
    });
}
/**
 * Gives a contact a token that shows you have talked before, unless they got one a short while ago.
 *
 * @param sock - the socket
 * @param jid - the contact
 * @param logger - gets errors
 */
export async function issueTcTokenIfNeeded(sock, jid, logger) {
    return afterTransaction(sock.authState.keys, issueToken)(sock, jid, logger);
}
async function issueToken(sock, jid, logger) {
    try {
        const userJid = jidNormalizedUser(jid);
        if (!isRegularUser(userJid))
            return;
        const { keys } = sock.authState;
        const { lidMapping } = sock.signalRepository;
        const getLIDForPN = lidMapping.getLIDForPN.bind(lidMapping);
        const storageJid = await resolveTcTokenJid(userJid, getLIDForPN);
        let inFlight = inFlightIssuances.get(keys);
        if (!inFlight) {
            inFlight = new Set();
            inFlightIssuances.set(keys, inFlight);
        }
        if (inFlight.has(storageJid))
            return;
        inFlight.add(storageJid);
        try {
            const { [storageJid]: entry } = await keys.get('tctoken', [storageJid]);
            if (!shouldSendNewTcToken(entry?.senderTimestamp, sock.serverProps.tcTokenSentLifetime))
                return;
            const issueTimestamp = unixTimestampSeconds();
            const issueJid = await resolveIssuanceJid(userJid, sock.serverProps.lidTrustedTokenIssueToLid, getLIDForPN, lidMapping.getPNForLID.bind(lidMapping));
            const result = await sock.issuePrivacyTokens([issueJid], issueTimestamp);
            await storeTcTokensFromIqResult({ result, fallbackJid: storageJid, keys, getLIDForPN });
            if (sealedTransaction(keys))
                return;
            await keys.transactWith({
                records: [
                    { type: 'tctoken', id: storageJid },
                    { type: 'tctoken', id: TC_TOKEN_INDEX_KEY }
                ]
            }, async () => {
                const { [storageJid]: currentEntry } = await keys.get('tctoken', [storageJid]);
                await commitTcTokenWithIndex(keys, [storageJid], {
                    [storageJid]: {
                        token: Buffer.alloc(0),
                        ...currentEntry,
                        senderTimestamp: issueTimestamp
                    }
                });
            });
        }
        finally {
            inFlight.delete(storageJid);
        }
    }
    catch (err) {
        logger?.debug({ err: describeError(err) }, 'tctoken issuance failed');
    }
}
