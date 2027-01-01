import { isJidGroup, jidDecode } from '../WABinary/index.js';
import { makeBoundedLRU, OnDemandLRU } from './bounded-lru.js';
/**
 * Default number of sent messages kept in memory for retry receipts. Matches
 * whatsmeow's `recentMessagesSize` ring.
 */
export const DEFAULT_RECENT_MESSAGE_CACHE_SIZE = 256;
const MESSAGE_KEY_SEPARATOR = '\u0000';
/** Timeout for session recreation - 1 hour */
const RECREATE_SESSION_TIMEOUT = 60 * 60 * 1000; // 1 hour in milliseconds
const PHONE_REQUEST_DELAY = 3000;
// Retry reason codes matching WhatsApp Web's Signal error codes.
/** Why a device asks for a message again. The codes are WhatsApp Web's. */
export var RetryReason;
(function (RetryReason) {
    /** Anything else. */
    RetryReason[RetryReason["UnknownError"] = 0] = "UnknownError";
    /** There is no session with the sender. */
    RetryReason[RetryReason["SignalErrorNoSession"] = 1] = "SignalErrorNoSession";
    /** A key is invalid. */
    RetryReason[RetryReason["SignalErrorInvalidKey"] = 2] = "SignalErrorInvalidKey";
    /** A pre-key wasn't found. */
    RetryReason[RetryReason["SignalErrorInvalidKeyId"] = 3] = "SignalErrorInvalidKeyId";
    /** MAC verification failed - most common cause of decryption failures. */
    RetryReason[RetryReason["SignalErrorInvalidMessage"] = 4] = "SignalErrorInvalidMessage";
    /** A signature is wrong. */
    RetryReason[RetryReason["SignalErrorInvalidSignature"] = 5] = "SignalErrorInvalidSignature";
    /** The message is too far ahead of the session. */
    RetryReason[RetryReason["SignalErrorFutureMessage"] = 6] = "SignalErrorFutureMessage";
    /** Explicit MAC failure - session is definitely out of sync. */
    RetryReason[RetryReason["SignalErrorBadMac"] = 7] = "SignalErrorBadMac";
    /** The session is invalid. */
    RetryReason[RetryReason["SignalErrorInvalidSession"] = 8] = "SignalErrorInvalidSession";
    /** The message's key is invalid. */
    RetryReason[RetryReason["SignalErrorInvalidMsgKey"] = 9] = "SignalErrorInvalidMsgKey";
    /** The disappearing timer of a broadcast is wrong. */
    RetryReason[RetryReason["BadBroadcastEphemeralSetting"] = 10] = "BadBroadcastEphemeralSetting";
    /** The message is from an unknown linked device and has no pre-key. */
    RetryReason[RetryReason["UnknownCompanionNoPrekey"] = 11] = "UnknownCompanionNoPrekey";
    /** The linked device's identity couldn't be checked. */
    RetryReason[RetryReason["AdvFailure"] = 12] = "AdvFailure";
    /** WhatsApp Web's code for a delayed status deletion. */
    RetryReason[RetryReason["StatusRevokeDelay"] = 13] = "StatusRevokeDelay";
})(RetryReason || (RetryReason = {}));
/** Error codes that indicate a MAC failure and require immediate session recreation */
const MAC_ERROR_CODES = new Set([RetryReason.SignalErrorInvalidMessage, RetryReason.SignalErrorBadMac]);
const groupScopeCaches = new WeakMap();
const createRecentMessagesCache = (max, ttl, keyIndex) => makeBoundedLRU(max, {
    ...(ttl ? { ttl, ttlAutopurge: true } : {}),
    dispose: (_value, key) => {
        const separatorIndex = key.lastIndexOf(MESSAGE_KEY_SEPARATOR);
        if (separatorIndex > -1) {
            const messageId = key.slice(separatorIndex + MESSAGE_KEY_SEPARATOR.length);
            if (keyIndex?.get(messageId) === key) {
                keyIndex.delete(messageId);
            }
        }
    }
});
const getGroupScopeCache = (scope, max, ttl) => {
    const existing = groupScopeCaches.get(scope);
    if (existing) {
        if (existing.messages.maxSize !== max || existing.messages.ttl !== (ttl ?? 0)) {
            const resized = createRecentMessagesCache(max, ttl);
            const now = Date.now();
            // carried entries keep their age, but follow the new time limit instead of the one they were stored with
            resized.load(existing.messages
                .dump()
                .filter(([, { value }]) => !ttl || now - value.timestamp < ttl)
                // load() schedules the purge for the full ttl from now, so pass the time that is left
                .map(([key, { value }]) => [key, ttl ? { value, ttl: ttl - (now - value.timestamp), start: now } : { value }]));
            existing.messages.clear();
            existing.messages = resized;
        }
        return existing;
    }
    const created = {
        messages: createRecentMessagesCache(max, ttl),
        status: makeBoundedLRU(1024, {
            ttl: 15 * 60 * 1000,
            ttlAutopurge: true
        }),
        // no time limit: a send from the previous socket can stay pending longer than any fixed one
        revoked: makeBoundedLRU(10000)
    };
    groupScopeCaches.set(scope, created);
    return created;
};
/**
 * Keeps the messages you sent for a while, so they can be sent again when a device asks. The socket makes one when
 * `enableRecentMessageCache` is on.
 */
export class MessageRetryManager {
    constructor(logger, maxMsgRetryCount, recentMessageCache = {}) {
        this.logger = logger;
        this.cleared = false;
        this.messageKeyIndex = new Map();
        this.sessionRecreateHistory = new OnDemandLRU(10000, {
            // Bound the cache. Without a limit, a server that targets us with a
            // stream of unique-jid identity changes could grow this map without
            // bound. A full cache takes a few MB, an empty one next to nothing.
            ttl: RECREATE_SESSION_TIMEOUT * 2,
            ttlAutopurge: true
        });
        this.retryCounters = new OnDemandLRU(10000, {
            // Bound the cache (see sessionRecreateHistory above).
            ttl: 15 * 60 * 1000,
            ttlAutopurge: true,
            updateAgeOnGet: true
        }); // 15 minutes TTL
        this.baseKeys = new OnDemandLRU(1024, {
            ttl: 15 * 60 * 1000,
            ttlAutopurge: true
        });
        /**
         * Chat and message IDs of messages sent as group status addons. Kept separately so retries can still
         * carry `is_group_status` after the cached payload is evicted.
         */
        this.groupStatusIds = new OnDemandLRU(1024, {
            ttl: 15 * 60 * 1000,
            ttlAutopurge: true
        });
        this.pendingPhoneRequests = {};
        this.maxMsgRetryCount = 5;
        this.statistics = {
            totalRetries: 0,
            successfulRetries: 0,
            failedRetries: 0,
            mediaRetries: 0,
            sessionRecreations: 0,
            phoneRequests: 0
        };
        this.maxMsgRetryCount = maxMsgRetryCount;
        let max = DEFAULT_RECENT_MESSAGE_CACHE_SIZE;
        const { maxMessages, ttlMs } = recentMessageCache;
        if (maxMessages !== undefined) {
            if (Number.isFinite(maxMessages) && maxMessages >= 1) {
                max = Math.floor(maxMessages);
            }
            else {
                logger.warn({ maxMessages }, 'invalid recentMessageCache.maxMessages, using the default');
            }
        }
        const ttl = ttlMs !== undefined && Number.isFinite(ttlMs) && ttlMs > 0 ? Math.ceil(ttlMs) : undefined;
        this.recentMessagesMap = createRecentMessagesCache(max, ttl, this.messageKeyIndex);
        const rawScope = recentMessageCache.groupReconnectScope;
        if (rawScope !== undefined) {
            if (typeof rawScope === 'object' && rawScope !== null) {
                this.groupCache = getGroupScopeCache(rawScope, max, ttl);
            }
            else {
                logger.warn('invalid recentMessageCache.groupReconnectScope, ignoring');
            }
        }
    }
    /**
     * Add a recent message to the cache for retry handling
     */
    addRecentMessage(to, id, message, options) {
        const keyStr = this.keyToString({ to, id });
        const entry = {
            message,
            timestamp: Date.now(),
            ...(options?.groupStatus ? { groupStatus: true } : {}),
            ...(options?.sendOverrides && { sendOverrides: options.sendOverrides })
        };
        if (this.groupCache && isJidGroup(to)) {
            // A revoke on a replacement socket can finish before a delayed send from the previous socket commits.
            if (this.groupCache.revoked.has(keyStr)) {
                return;
            }
            this.groupCache.messages.set(keyStr, entry);
            if (options?.groupStatus) {
                this.groupCache.status.set(keyStr, true);
            }
            this.logger.debug({ msgId: id, group: true }, 'added message to retry cache');
            return;
        }
        this.recentMessagesMap.set(keyStr, entry);
        this.messageKeyIndex.set(id, keyStr);
        if (options?.groupStatus) {
            this.groupStatusIds.set(keyStr, true);
        }
        this.logger.debug({ msgId: id }, 'added message to retry cache');
    }
    /**
     * Drop a message from the cache, e.g. once it is revoked, so a later retry
     * receipt cannot resend its content
     */
    deleteRecentMessage(to, id) {
        const keyStr = this.keyToString({ to, id });
        if (this.groupCache && isJidGroup(to)) {
            this.groupCache.revoked.set(keyStr, true);
            this.groupCache.messages.delete(keyStr);
            this.groupCache.status.delete(keyStr);
            return;
        }
        this.recentMessagesMap.delete(keyStr);
        if (this.messageKeyIndex.get(id) === keyStr)
            this.messageKeyIndex.delete(id);
    }
    /**
     * Get a recent message from the cache
     */
    getRecentMessage(to, id) {
        const keyStr = this.keyToString({ to, id });
        if (this.groupCache && isJidGroup(to)) {
            return this.cleared ? undefined : this.groupCache.messages.get(keyStr);
        }
        return this.recentMessagesMap.get(keyStr);
    }
    /** True when the message was sent as a group status, even after its cache entry was removed. */
    isGroupStatusMessage(to, id) {
        const keyStr = this.keyToString({ to, id });
        if (this.groupCache && isJidGroup(to)) {
            return this.cleared ? false : this.groupCache.status.has(keyStr);
        }
        return this.groupStatusIds.has(keyStr);
    }
    /**
     * Check if a session should be recreated based on retry count, history, and error code.
     * MAC errors (codes 4 and 7) trigger immediate session recreation regardless of timeout.
     */
    shouldRecreateSession(jid, hasSession, errorCode) {
        // If we don't have a session, always recreate
        if (!hasSession) {
            this.sessionRecreateHistory.set(jid, Date.now());
            this.statistics.sessionRecreations++;
            return {
                reason: "we don't have a Signal session with them",
                recreate: true
            };
        }
        // IMMEDIATE recreation for MAC errors - session is definitely out of sync
        if (errorCode !== undefined && MAC_ERROR_CODES.has(errorCode)) {
            this.sessionRecreateHistory.set(jid, Date.now());
            this.statistics.sessionRecreations++;
            const decoded = jidDecode(jid);
            this.logger.warn({ server: decoded?.server, device: decoded?.device ?? 0, errorCode: RetryReason[errorCode] }, 'MAC error detected, forcing immediate session recreation');
            return {
                reason: `MAC error (code ${errorCode}: ${RetryReason[errorCode]}), immediate session recreation`,
                recreate: true
            };
        }
        const now = Date.now();
        const prevTime = this.sessionRecreateHistory.get(jid);
        // If no previous recreation or it's been more than an hour
        if (!prevTime || now - prevTime > RECREATE_SESSION_TIMEOUT) {
            this.sessionRecreateHistory.set(jid, now);
            this.statistics.sessionRecreations++;
            return {
                reason: 'retry count > 1 and over an hour since last recreation',
                recreate: true
            };
        }
        return { reason: '', recreate: false };
    }
    /**
     * Parse error code from retry receipt's retry node.
     * Returns undefined if no error code is present.
     */
    parseRetryErrorCode(errorAttr) {
        if (errorAttr === undefined || errorAttr === '') {
            return undefined;
        }
        const code = parseInt(errorAttr, 10);
        if (Number.isNaN(code)) {
            return undefined;
        }
        // Validate it's a known RetryReason
        if (code >= RetryReason.UnknownError && code <= RetryReason.StatusRevokeDelay) {
            return code;
        }
        return RetryReason.UnknownError;
    }
    /**
     * Check if an error code indicates a MAC failure
     */
    isMacError(errorCode) {
        return errorCode !== undefined && MAC_ERROR_CODES.has(errorCode);
    }
    /**
     * Increment retry counter for a message
     */
    incrementRetryCount(messageId) {
        this.retryCounters.set(messageId, (this.retryCounters.get(messageId) || 0) + 1);
        this.statistics.totalRetries++;
        return this.retryCounters.get(messageId);
    }
    /**
     * Get retry count for a message
     */
    getRetryCount(messageId) {
        return this.retryCounters.get(messageId) || 0;
    }
    /** Restore a persisted retry count, without lowering the in-memory one. */
    restoreRetryCount(messageId, retryCount) {
        if (retryCount > this.getRetryCount(messageId)) {
            this.retryCounters.set(messageId, retryCount);
        }
    }
    /**
     * Check if message has exceeded maximum retry attempts
     */
    hasExceededMaxRetries(messageId) {
        return this.getRetryCount(messageId) >= this.maxMsgRetryCount;
    }
    /**
     * Atomic check-and-increment: returns `{ proceed: true, count }` if the
     * retry attempt is allowed (and the counter was incremented), or
     * `{ proceed: false, count }` if the message is already at or past the
     * retry limit. JavaScript's single-threaded execution model means the
     * read+increment happens within one sync block — no external await can
     * interleave. Prefer this over calling `hasExceededMaxRetries` followed
     * by `incrementRetryCount` separately.
     */
    tryIncrement(messageId) {
        const current = this.getRetryCount(messageId);
        if (current >= this.maxMsgRetryCount) {
            return { proceed: false, count: current };
        }
        const next = current + 1;
        this.retryCounters.set(messageId, next);
        this.statistics.totalRetries++;
        return { proceed: true, count: next };
    }
    /**
     * Mark retry as successful. `keep` leaves the message in the cache for the other devices of a direct chat.
     */
    markRetrySuccess(messageId, destination, keep = false) {
        this.statistics.successfulRetries++;
        // Clean up retry counter for successful message
        this.retryCounters.delete(messageId);
        this.cancelPendingPhoneRequest(messageId);
        // Other devices in a group can request the same message independently.
        if (destination === undefined)
            this.removeRecentMessage(messageId);
        else if (!keep && !isJidGroup(destination))
            this.deleteRecentMessage(destination, messageId);
    }
    /**
     * Mark retry as failed. The counter stays until it expires, so that another delivery
     * of the same message does not start over. A pending phone request stays too: the phone
     * can still have a message its sender no longer resends.
     */
    markRetryFailed(messageId) {
        this.statistics.failedRetries++;
        this.removeRecentMessage(messageId);
    }
    /**
     * Schedule a phone request with delay
     */
    schedulePhoneRequest(messageId, callback, delay = PHONE_REQUEST_DELAY) {
        // Cancel any existing request for this message
        this.cancelPendingPhoneRequest(messageId);
        this.pendingPhoneRequests[messageId] = setTimeout(() => {
            delete this.pendingPhoneRequests[messageId];
            this.statistics.phoneRequests++;
            callback();
        }, delay);
        this.logger.debug({ msgId: messageId, delayMs: delay }, 'scheduled phone request for message');
    }
    /**
     * Cancel pending phone request
     */
    cancelPendingPhoneRequest(messageId) {
        const timeout = this.pendingPhoneRequests[messageId];
        if (timeout) {
            clearTimeout(timeout);
            delete this.pendingPhoneRequests[messageId];
            this.logger.debug({ msgId: messageId }, 'cancelled pending phone request for message');
        }
    }
    /**
     * Forgets this socket's messages and counters, and cancels waiting requests to the phone. Group messages shared
     * through `groupReconnectScope` stay for the next socket.
     */
    clear() {
        this.cleared = true;
        this.recentMessagesMap.clear();
        this.messageKeyIndex.clear();
        this.sessionRecreateHistory.clear();
        this.retryCounters.clear();
        this.baseKeys.clear();
        this.groupStatusIds.clear();
        for (const messageId of Object.keys(this.pendingPhoneRequests)) {
            this.cancelPendingPhoneRequest(messageId);
        }
        this.statistics = {
            totalRetries: 0,
            successfulRetries: 0,
            failedRetries: 0,
            mediaRetries: 0,
            sessionRecreations: 0,
            phoneRequests: 0
        };
    }
    /**
     * Remembers the key of a device's session when it asks for a message again.
     *
     * @param addr - the device's Signal address
     * @param msgId - the message's ID
     * @param baseKey - the session's base key
     */
    saveBaseKey(addr, msgId, baseKey) {
        this.baseKeys.set(`${addr}:${msgId}`, baseKey);
    }
    /**
     * Tells whether a device still has the session it had when it last asked for the message.
     *
     * @param addr - the device's Signal address
     * @param msgId - the message's ID
     * @param baseKey - the session's base key
     * @returns whether it is the same
     */
    hasSameBaseKey(addr, msgId, baseKey) {
        const stored = this.baseKeys.get(`${addr}:${msgId}`);
        if (stored?.length !== baseKey.length) {
            return false;
        }
        for (let i = 0; i < stored.length; i++) {
            if (stored[i] !== baseKey[i])
                return false;
        }
        return true;
    }
    /**
     * Forgets the key saved with `saveBaseKey()`.
     *
     * @param addr - the device's Signal address
     * @param msgId - the message's ID
     */
    deleteBaseKey(addr, msgId) {
        this.baseKeys.delete(`${addr}:${msgId}`);
    }
    keyToString(key) {
        return `${key.to}${MESSAGE_KEY_SEPARATOR}${key.id}`;
    }
    /** Shared group messages are left alone: a bare ID does not say which chat or direction it belongs to */
    removeRecentMessage(messageId) {
        const keyStr = this.messageKeyIndex.get(messageId);
        if (keyStr) {
            this.recentMessagesMap.delete(keyStr);
            this.messageKeyIndex.delete(messageId);
        }
    }
}
