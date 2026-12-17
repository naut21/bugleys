import NodeCache from '@cacheable/node-cache';
import { Boom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { LRUCache } from 'lru-cache';
import { proto } from 'protococktail';
import { DEFAULT_CACHE_TTLS, INITIAL_PREKEY_COUNT, KEY_BUNDLE_TYPE, PLACEHOLDER_MAX_AGE_SECONDS, STATUS_EXPIRY_SECONDS } from '../Defaults/index.js';
import { ReachoutTimelockEnforcementType, WAMessageStatus, WAMessageStubType } from '../Types/index.js';
import { ACCOUNT_RESTRICTED_TEXT, aesDecryptCTR, aesEncryptGCM, cleanMessage, Curve, decodeMediaRetryNode, decodeMessageNode, decryptMessageAddon, decryptMessageNode, delay, derivePairingCodeKey, encodeBigEndian, encodeSignedDeviceIdentity, extractAddressingContext, extractE2ESessionFromRetryReceipt, getCallStatusFromNode, getChatId, getGroupMetadataUsernames, getHistoryMsg, getMessageKeyUsernames, getNextPreKeys, getStatusFromReceiptType, getStatusSessionScope, handleIdentityChange, hkdf, isGroupStatusStanza, makeAddonParentLookup, MISSING_KEYS_ERROR_TEXT, NACK_REASONS, NO_MESSAGE_FOUND_ERROR_TEXT, normalizeMessageContent, runDetached, SERVER_ERROR_CODES, toNumber, unixTimestampSeconds, UNSUPPORTED_STATUS_SESSION_ERROR_TEXT, xmppPreKey, xmppSignedPreKey } from '../Utils/index.js';
import { downloadGroupHistoryBundle, GROUP_HISTORY_BUNDLE_TIME_LIMIT_SECONDS, isGroupHistoryReceiver, processGroupHistoryBundle } from '../Utils/group-history.js';
import { getBizNodeForMessage } from '../Utils/interactive-messages.js';
import { makeLockManager } from '../Utils/lock-manager.js';
import { makeKeyedMutex } from '../Utils/make-mutex.js';
import { makeOfflineNodeProcessor } from '../Utils/offline-node-processor.js';
import { cancelledScheduledMessageCacheKey, decodeScheduledMessageRevealKey, decryptConditionalRevealMessage, orphanRevealKeyCacheKey, parseScheduledMessageMeta, pendingScheduledMessageCacheKey, sentScheduledMessageCacheKey } from '../Utils/scheduled-messages.js';
import { buildAckStanza } from '../Utils/stanza-ack.js';
import { commitTcTokenWithIndex, isTcTokenExpired, readTcTokenIndex, resolveIssuanceJid, resolveTcTokenJid, storeTcTokensFromIqResult, TC_TOKEN_INDEX_KEY } from '../Utils/tc-token-utils.js';
import { areJidsSameUser, binaryNodeToString, getAllBinaryNodeChildren, getBinaryNodeChild, getBinaryNodeChildBuffer, getBinaryNodeChildren, getBinaryNodeChildString, getBinaryNodeChildUInt, isHostedLidUser, isHostedPnUser, isJidGroup, isJidMetaAI, isJidNewsletter, isJidStatusBroadcast, isLidUser, isPnUser, jidDecode, jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { extractGroupMetadata } from './groups.js';
import { makeMessagesSocket, messageAckKey } from './messages-send.js';
const ENFORCEMENT_TYPE_VALUES = new Set(Object.values(ReachoutTimelockEnforcementType));
function isValidEnforcementType(value) {
    return typeof value === 'string' && ENFORCEMENT_TYPE_VALUES.has(value);
}
/**
 * Placeholder resend locks are shared by every socket that uses the same cache, so a socket that
 * closes can't clear an entry that a replacement socket writes to a cache the caller passed to both.
 */
const placeholderResendLocksByCache = new WeakMap();
const getPlaceholderResendLocks = (cache) => {
    if (!cache)
        return makeLockManager();
    let locks = placeholderResendLocksByCache.get(cache);
    if (!locks) {
        locks = makeLockManager();
        placeholderResendLocksByCache.set(cache, locks);
    }
    return locks;
};
export const makeMessagesRecvSocket = (config) => {
    const { logger, retryRequestDelayMs, maxMsgRetryCount, getMessage, shouldIgnoreJid, enableAutoSessionRecreation } = config;
    const pendingMessageAcks = new Map();
    const newsletterServerIds = new LRUCache({ max: 1024 });
    const sock = makeMessagesSocket(config, pendingMessageAcks, newsletterServerIds);
    const { userDevicesCache, devicesMutex, ev, authState, ws, messageMutex, notificationMutex, receiptMutex, signalRepository, query, upsertMessage, learnUsernames, getUsername, applySyncedOwnUsername, resyncAppState, onUnexpectedError, assertSessions, sendNode, relayMessage, resetGroupSenderKeyMemory, sendReceipt, uploadPreKeys, sendPeerDataOperationMessage, messageRetryManager, registerSocketEndHandler, registerConnectionEndHandler, issuePrivacyTokens, fetchAccountReachoutTimelock, placeholderResendCache, scheduledMessageCache, messageSecretStore, getMediaHost } = sock;
    /** bundles being imported or imported by this socket, so a redelivered bundle is not imported twice automatically */
    const importedGroupHistoryBundles = new LRUCache({ max: 256 });
    const importGroupHistoryBundle = async (message) => {
        const bundle = normalizeMessageContent(message.message)?.messageHistoryBundle;
        if (!bundle) {
            throw new Boom('message is not a group history bundle', { statusCode: 400 });
        }
        const groupJid = message.key.remoteJid;
        if (!groupJid || !isJidGroup(groupJid) || message.key.fromMe) {
            throw new Boom('only bundles received from others in a group can be imported', { statusCode: 400 });
        }
        const { id: meId, lid: meLid } = authState.creds.me;
        if (!isGroupHistoryReceiver(bundle.messageHistoryMetadata, [meId, meLid])) {
            throw new Boom('this bundle is not addressed to me', { statusCode: 403 });
        }
        const sentAt = toNumber(message.messageTimestamp);
        if (!(sentAt > 0) || sentAt + GROUP_HISTORY_BUNDLE_TIME_LIMIT_SECONDS < unixTimestampSeconds()) {
            throw new Boom('group history bundle expired', { statusCode: 410 });
        }
        const history = await downloadGroupHistoryBundle(bundle, {
            host: getMediaHost(),
            options: config.options,
            ...(config.fetchAgent ? { agent: config.fetchAgent } : {})
        });
        const messages = processGroupHistoryBundle(message, history, { meId, meLid });
        messageSecretStore.rememberMessages(messages);
        logger.info({ bundle: message.key.id, group: groupJid, count: messages.length }, 'imported group history bundle');
        if (messages.length) {
            ev.emit('messaging-history.set', { chats: [], contacts: [], messages });
        }
        return messages;
    };
    const maybeAutoImportGroupHistory = (msg) => {
        const bundle = normalizeMessageContent(msg.message)?.messageHistoryBundle;
        const bundleId = msg.key.id;
        if (!config.autoImportGroupHistory || !bundle || msg.key.fromMe || !bundleId) {
            return;
        }
        const { id: meId, lid: meLid } = authState.creds.me;
        if (!isGroupHistoryReceiver(bundle.messageHistoryMetadata, [meId, meLid])) {
            return;
        }
        const dedupeKey = `${msg.key.remoteJid}:${bundleId}`;
        if (importedGroupHistoryBundles.has(dedupeKey)) {
            return;
        }
        const attempt = Symbol(dedupeKey);
        importedGroupHistoryBundles.set(dedupeKey, attempt);
        runDetached(async () => {
            try {
                await importGroupHistoryBundle(msg);
            }
            catch (err) {
                if (importedGroupHistoryBundles.peek(dedupeKey) === attempt) {
                    importedGroupHistoryBundles.delete(dedupeKey);
                }
                throw err;
            }
        }, logger, { op: 'autoImportGroupHistory', msgId: bundleId });
    };
    const getLIDForPN = signalRepository.lidMapping.getLIDForPN.bind(signalRepository.lidMapping);
    const lidMigrationLocks = makeLockManager();
    const callLocks = makeLockManager();
    let callStanzaHandler;
    const setCallStanzaHandler = (handler) => {
        callStanzaHandler = handler;
    };
    const callHandlerAcks = new WeakMap();
    const runCallStanzaHandler = (node) => {
        const handler = callStanzaHandler;
        if (!handler) {
            return undefined;
        }
        const handled = (decision) => !!decision && typeof decision === 'object' && decision.ack === 'handled';
        const failed = (err) => {
            logger.error({ err, node: binaryNodeToString(node) }, 'call stanza handler failed');
            return false;
        };
        try {
            return Promise.resolve(handler(node)).then(handled, failed);
        }
        catch (err) {
            return Promise.resolve(failed(err));
        }
    };
    const retryLocks = makeLockManager();
    const retryLockRef = (msgId, participant) => ({
        namespace: 'msg-retry',
        id: `${msgId}:${participant}`
    });
    /**
     * Single-flight guard for `requestPlaceholderResend` (Stage 9). The cache-
     * based dedupe (\`get → set\`) had a race window: two concurrent calls for
     * the same message id could both observe the cache as empty and both
     * issue the placeholder resend. The lock collapses the get + set into
     * one critical section per id.
     */
    const placeholderResendLocks = getPlaceholderResendLocks(placeholderResendCache);
    /**
     * ids whose resend request is still in its delay, each with the token of the request that owns it.
     * A decrypted message removes its id to cancel the request; a newer request replaces the token.
     */
    const pendingPlaceholderResends = new Map();
    const EXCLUDED_PLACEHOLDER_UNAVAILABLE_TYPES = new Set([
        'sender_drop',
        'bot_unavailable_fanout',
        'hosted_unavailable_fanout',
        'view_once_unavailable_fanout',
        'view_once'
    ]);
    const isExcludedPlaceholderNode = (node) => {
        const unavailableNode = getBinaryNodeChild(node, 'unavailable');
        if (!unavailableNode)
            return false;
        const unavailableType = unavailableNode.attrs?.type;
        return ((!!unavailableType && EXCLUDED_PLACEHOLDER_UNAVAILABLE_TYPES.has(unavailableType)) ||
            unavailableNode.attrs?.hosted === 'true');
    };
    const isPlaceholderTooOld = (timestamp) => {
        const ts = toNumber(timestamp);
        return ts > 0 && unixTimestampSeconds() - ts > PLACEHOLDER_MAX_AGE_SECONDS;
    };
    const incrementRetryAndGet = async (msgId, participant) => {
        return retryLocks.withLock(retryLockRef(msgId, participant), async () => {
            const key = `${msgId}:${participant}`;
            const next = ((await msgRetryCache.get(key)) ?? 0) + 1;
            await msgRetryCache.set(key, next);
            return next;
        });
    };
    const groupRetries = new Map();
    const retryKey = ({ attrs }) => JSON.stringify([attrs.participant, attrs.id]);
    const clearGroupRetryDelays = () => {
        for (const queue of groupRetries.values()) {
            clearTimeout(queue.timer);
            queue.pending.clear();
        }
        groupRetries.clear();
    };
    const tryRetry = async (node, statusSessionMode, statusKind, retryReason, delayAfter = 0) => {
        try {
            if (!ws.isOpen) {
                logger.debug({ node }, 'Connection closed, skipping retry');
                return false;
            }
            const encNode = getBinaryNodeChild(node, 'enc');
            const sent = await sendRetryReceipt(node, !encNode, statusSessionMode, statusKind, retryReason);
            if (delayAfter)
                await delay(delayAfter);
            return sent;
        }
        catch (err) {
            logger.error({ err }, 'Failed to send retry');
            return false;
        }
    };
    const scheduleGroupRetry = (group, queue, timeout) => {
        queue.timer = setTimeout(() => {
            if (!queue.pending.size) {
                groupRetries.delete(group);
                return;
            }
            runDetached(() => messageMutex.mutex(group, async () => {
                if (groupRetries.get(group) !== queue)
                    return;
                const next = queue.pending.entries().next().value;
                if (!next || !ws.isOpen) {
                    groupRetries.delete(group);
                    return;
                }
                const [key, job] = next;
                queue.pending.delete(key);
                const sent = await tryRetry(...job);
                if (groupRetries.get(group) !== queue)
                    return;
                scheduleGroupRetry(group, queue, sent ? retryRequestDelayMs : 0);
                if (!sent && ws.isOpen)
                    await sendMessageAck(job[0], NACK_REASONS.UnhandledError);
            }), logger, { group, operation: 'group-retry' });
        }, timeout);
    };
    const attemptRetryRequest = async (node, statusSessionMode, statusKind, retryReason) => {
        const group = node.attrs.from;
        if (!retryRequestDelayMs || !isJidGroup(group))
            return tryRetry(node, statusSessionMode, statusKind, retryReason, retryRequestDelayMs);
        const existing = groupRetries.get(group);
        if (existing) {
            const content = [];
            for (const tag of ['enc', 'meta']) {
                const child = getBinaryNodeChild(node, tag);
                if (child)
                    content.push({ tag, attrs: { ...child.attrs } });
            }
            const envelope = { tag: node.tag, attrs: { ...node.attrs }, content };
            existing.pending.set(retryKey(node), [envelope, statusSessionMode, statusKind, retryReason]);
            return;
        }
        const queue = { pending: new Map() };
        groupRetries.set(group, queue);
        const sent = await tryRetry(node, statusSessionMode, statusKind, retryReason);
        if (groupRetries.get(group) !== queue)
            return;
        if (sent)
            scheduleGroupRetry(group, queue, retryRequestDelayMs);
        else
            groupRetries.delete(group);
        return sent;
    };
    const msgRetryCache = config.msgRetryCounterCache ||
        new NodeCache({
            stdTTL: DEFAULT_CACHE_TTLS.MSG_RETRY,
            useClones: false
        });
    const callOfferCache = config.callOfferCache ||
        new NodeCache({
            stdTTL: DEFAULT_CACHE_TTLS.CALL_OFFER,
            useClones: false
        });
    /** serializes the check-and-store of a scheduled message and its reveal key, keyed by reveal key id */
    const scheduledMessageLocks = makeKeyedMutex();
    // Debounce identity-change session refreshes per JID to avoid bursts
    const identityAssertDebounce = new NodeCache({ stdTTL: 5, useClones: false });
    const inFlightIdentityRefreshes = new Set();
    let sendActiveReceipts = false;
    const fetchMessageHistory = async (count, oldestMsgKey, oldestMsgTimestamp) => {
        if (!authState.creds.me?.id) {
            throw new Boom('Not authenticated');
        }
        const pdoMessage = {
            historySyncOnDemandRequest: {
                chatJid: oldestMsgKey.remoteJid,
                oldestMsgFromMe: oldestMsgKey.fromMe,
                oldestMsgId: oldestMsgKey.id,
                oldestMsgTimestampMs: oldestMsgTimestamp,
                onDemandMsgCount: count
            },
            peerDataOperationRequestType: proto.Message.PeerDataOperationRequestType.HISTORY_SYNC_ON_DEMAND
        };
        return sendPeerDataOperationMessage(pdoMessage);
    };
    /**
     * Cancels a pending placeholder resend at once: the request checks its marker before it asks the phone.
     * The cache entry is cleared in the background, after any cache write in progress, and is left alone
     * if a newer request took it.
     */
    const cancelPlaceholderResend = (msgId) => {
        pendingPlaceholderResends.delete(msgId);
        placeholderResendLocks
            .withLock({ namespace: 'placeholder-resend', id: msgId }, async () => {
            if (pendingPlaceholderResends.has(msgId))
                return;
            await placeholderResendCache.del(msgId);
        })
            .catch(error => logger.warn({ error, msgId }, 'failed to clear placeholder resend cache'));
    };
    const requestPlaceholderResend = async (messageKey, msgData) => {
        if (!authState.creds.me?.id) {
            throw new Boom('Not authenticated');
        }
        if (!messageKey.id) {
            logger.warn({ messageKey }, 'requestPlaceholderResend called with undefined message id');
            return;
        }
        const resendId = messageKey.id;
        const attemptToken = Symbol(resendId);
        // only release our own marker: a cancelled request must not clear or act on a newer one
        const releaseAttempt = () => {
            if (pendingPlaceholderResends.get(resendId) === attemptToken) {
                pendingPlaceholderResends.delete(resendId);
            }
        };
        // mark before the first cache read, so a message that arrives while it is pending still cancels
        // this request. Don't replace the marker of a request that is already in flight.
        const markedEarly = !pendingPlaceholderResends.has(resendId);
        if (markedEarly) {
            pendingPlaceholderResends.set(resendId, attemptToken);
        }
        // Stage 9: collapse the previous `get → set` cache-dedupe into one
        // per-id critical section so two concurrent callers can't both
        // observe an empty cache and both fire the resend.
        const alreadyHandled = await placeholderResendLocks
            .withLock({ namespace: 'placeholder-resend', id: resendId }, async () => {
            if (await placeholderResendCache.get(resendId)) {
                logger.debug({ messageKey }, 'already requested resend');
                return true;
            }
            if (markedEarly && pendingPlaceholderResends.get(resendId) !== attemptToken) {
                logger.debug({ messageKey }, 'message received while resend requested');
                return true;
            }
            // Store original message data so PDO response handler can preserve
            // metadata (LID details, timestamps, etc.) that the phone may omit
            const cachedMetadata = msgData?.key ? { ...msgData, key: { ...msgData.key } } : msgData;
            if (cachedMetadata?.key) {
                cleanMessage({ key: cachedMetadata.key }, authState.creds.me.id, authState.creds.me.lid || '');
            }
            // mark first, so a message that arrives while the cache write is pending still cancels this request
            // (cancellation clears the marker at once, and clears the cache entry under this lock afterwards)
            pendingPlaceholderResends.set(resendId, attemptToken);
            await placeholderResendCache.set(resendId, cachedMetadata || true);
            return false;
        })
            .catch(error => {
            releaseAttempt();
            throw error;
        });
        if (alreadyHandled) {
            releaseAttempt();
            return;
        }
        const ownsAttempt = () => pendingPlaceholderResends.get(resendId) === attemptToken;
        let shouldSend = false;
        try {
            await delay(2000);
            // keep the marker through the cache read, so a message arriving during it still cancels this request
            shouldSend = ownsAttempt() && !!(await placeholderResendCache.get(resendId)) && ownsAttempt();
        }
        finally {
            releaseAttempt();
        }
        if (!shouldSend) {
            logger.debug({ messageKey }, 'message received while resend requested');
            return 'RESOLVED';
        }
        const { remoteJid, fromMe, participant } = messageKey;
        const phoneKey = { remoteJid, fromMe, id: resendId, participant };
        cleanMessage({ key: phoneKey }, authState.creds.me.id, authState.creds.me.lid || '');
        if (fromMe || !participant)
            delete phoneKey.participant;
        const pdoMessage = {
            placeholderMessageResendRequest: [
                {
                    messageKey: phoneKey
                }
            ],
            peerDataOperationRequestType: proto.Message.PeerDataOperationRequestType.PLACEHOLDER_MESSAGE_RESEND
        };
        setTimeout(async () => {
            try {
                if (await placeholderResendCache.get(resendId)) {
                    logger.debug({ messageKey }, 'PDO message without response after 8 seconds. Phone possibly offline');
                    await placeholderResendCache.del(resendId);
                }
            }
            catch (error) {
                logger.warn({ error, msgId: resendId }, 'failed to clear placeholder resend cache');
            }
        }, 8000);
        return sendPeerDataOperationMessage(pdoMessage);
    };
    const handleMexNotification = async (node) => {
        const updateNode = getBinaryNodeChild(node, 'update');
        if (updateNode) {
            const opName = updateNode.attrs?.op_name;
            if (!opName) {
                logger.warn({ node: binaryNodeToString(node) }, 'mex notification missing op_name, fallback to legacy');
                await handleLegacyMexNewsletterNotification(node);
                return;
            }
            let mexResponse;
            try {
                mexResponse = JSON.parse(updateNode.content.toString());
            }
            catch (error) {
                logger.error({ err: error, opName }, 'failed to parse mex notification JSON');
                return;
            }
            if (mexResponse.errors?.length) {
                logger.warn({ errors: mexResponse.errors, opName }, 'mex notification has GQL errors');
                return;
            }
            const data = mexResponse.data;
            if (!data) {
                logger.warn({ opName }, 'mex notification has null data');
                return;
            }
            logger.debug({ opName }, 'processing mex notification');
            switch (opName) {
                case 'NotificationUserReachoutTimelockUpdate':
                    handleReachoutTimelockNotification(data);
                    break;
                case 'MessageCappingInfoNotification':
                    handleMessageCappingNotification(data);
                    break;
                case 'NotificationGroupMemberShareGroupHistoryModePropertyUpdate':
                    handleGroupShareHistoryModeNotification(data);
                    break;
                // WAWebUsernameMexNotificationHandlers
                case 'UsernameSetNotification':
                case 'UsernameDeleteNotification':
                case 'AccountSyncUsernameNotification':
                case 'UsernameUpdateNotification':
                    await handleUsernameNotification(opName, data);
                    break;
                case 'NotificationScheduledMessageReveal':
                    await handleScheduledMessageReveal(data);
                    break;
                case 'NotificationScheduledMessagePost':
                    await handleScheduledMessagePost(data);
                    break;
                // newsletter ops still use the legacy <mex> child structure
                case 'NotificationNewsletterUpdate':
                case 'NotificationLinkedProfilesUpdates':
                case 'NotificationNewsletterAdminPromote':
                case 'NotificationNewsletterAdminDemote':
                case 'NotificationNewsletterUserSettingChange':
                case 'NotificationNewsletterJoin':
                case 'NotificationNewsletterLeave':
                case 'NotificationNewsletterStateChange':
                case 'NotificationNewsletterAdminMetadataUpdate':
                case 'NotificationNewsletterOwnerUpdate':
                case 'NotificationNewsletterAdminInviteRevoke':
                case 'NotificationNewsletterWamoSubStatusChange':
                case 'NotificationNewsletterBlockUser':
                case 'NotificationNewsletterPaidPartnership':
                case 'NotificationNewsletterMilestone':
                case 'NewsletterResponseStateUpdate':
                    await handleLegacyMexNewsletterNotification(node);
                    break;
                default:
                    logger.debug({ opName }, 'unhandled mex notification');
                    break;
            }
            return;
        }
        await handleLegacyMexNewsletterNotification(node);
    };
    const handleUsernameNotification = async (opName, data) => {
        switch (opName) {
            case 'UsernameSetNotification': {
                const payload = data.xwa2_notify_username_on_change;
                learnUsernames([{ id: payload?.lid, username: payload?.username }]);
                break;
            }
            case 'UsernameDeleteNotification': {
                const payload = data.xwa2_notify_username_delete;
                learnUsernames([{ id: payload?.lid, username: null }]);
                break;
            }
            case 'AccountSyncUsernameNotification': {
                // your own username changed on another device (WAWebMexUsernameAccountSyncNotificationHandler)
                const payload = data.xwa2_notify_wa_user;
                const me = authState.creds.me;
                if (!payload?.lid_jid || !me?.lid || !areJidsSameUser(payload.lid_jid, me.lid)) {
                    logger.warn('username account sync notification not for this account');
                    break;
                }
                if (!payload.username_info) {
                    await getUsername();
                    break;
                }
                const username = payload.username_info.username || null;
                learnUsernames([{ id: payload.lid_jid, username }]);
                await applySyncedOwnUsername(username);
                break;
            }
            default:
                // carries only a contact hash, which Baileys cannot match to a user
                logger.debug({ opName }, 'ignoring username notification');
        }
    };
    /**
     * A scheduled message arrives early as a `conditionalRevealMessage`, and its key comes later in a
     * reveal notification (WAWebConditionalRevealPreProcessor). If the key already came, the message is
     * decrypted now. Otherwise it is delivered as it is and kept until the key arrives.
     */
    const preProcessScheduledMessage = async (node, msg) => {
        const scheduled = msg.message?.conditionalRevealMessage;
        const revealKeyId = scheduled?.revealKeyId;
        if (!scheduled || !revealKeyId || !scheduled.encIv?.length || !scheduled.encPayload?.length)
            return;
        try {
            await scheduledMessageLocks.mutex(revealKeyId, () => storeOrRevealScheduledMessage(node, msg, scheduled, revealKeyId));
        }
        catch (error) {
            logger.warn({ error, key: msg.key }, 'failed to process scheduled message');
        }
    };
    const storeOrRevealScheduledMessage = async (node, msg, scheduled, revealKeyId) => {
        const outerMessageSecret = msg.message?.messageContextInfo?.messageSecret;
        const meta = parseScheduledMessageMeta(node);
        const stanzaMeta = meta?.revealKeyId === revealKeyId ? meta : undefined;
        // a key in the stanza means you scheduled it from your phone: it is shown once it is posted
        if (!stanzaMeta?.revealKey) {
            const orphanKey = await scheduledMessageCache.get(orphanRevealKeyCacheKey(revealKeyId));
            if (orphanKey) {
                try {
                    msg.message = decryptConditionalRevealMessage(scheduled, Buffer.from(orphanKey, 'base64'), outerMessageSecret);
                    await scheduledMessageCache.del(orphanRevealKeyCacheKey(revealKeyId));
                    logger.debug({ key: msg.key }, 'revealed scheduled message with a key that arrived first');
                    return;
                }
                catch (error) {
                    logger.warn({ error, key: msg.key }, 'failed to decrypt scheduled message with an early reveal key');
                }
            }
        }
        const pending = {
            key: { ...msg.key },
            pushName: msg.pushName,
            verifiedBizName: msg.verifiedBizName,
            encIv: Buffer.from(scheduled.encIv).toString('base64'),
            encPayload: Buffer.from(scheduled.encPayload).toString('base64'),
            ...(outerMessageSecret?.length ? { outerMessageSecret: Buffer.from(outerMessageSecret).toString('base64') } : {}),
            ...(stanzaMeta?.revealKey ? { revealKey: Buffer.from(stanzaMeta.revealKey).toString('base64') } : {}),
            scheduledTimestamp: stanzaMeta?.scheduledTimestamp || 0
        };
        await scheduledMessageCache.set(pendingScheduledMessageCacheKey(revealKeyId), pending);
    };
    /** Decrypts a held scheduled message and emits it with its original key */
    const revealScheduledMessage = async (revealKeyId, pending, revealKey, timestamp) => {
        let message;
        try {
            message = decryptConditionalRevealMessage({ encIv: Buffer.from(pending.encIv, 'base64'), encPayload: Buffer.from(pending.encPayload, 'base64') }, revealKey, pending.outerMessageSecret ? Buffer.from(pending.outerMessageSecret, 'base64') : undefined);
        }
        catch (error) {
            // WA Web drops a record it can't decrypt
            logger.warn({ error, key: pending.key }, 'failed to decrypt scheduled message');
            await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
            return;
        }
        const revealed = {
            key: pending.key,
            message,
            messageTimestamp: timestamp || unixTimestampSeconds(),
            ...(pending.pushName ? { pushName: pending.pushName } : {}),
            ...(pending.verifiedBizName ? { verifiedBizName: pending.verifiedBizName } : {})
        };
        // the placeholder already went through processMessage (unread count, chat, contact), so the
        // revealed copy replaces its content and moves the chat to the scheduled time
        await messageMutex.mutex(pending.key.remoteJid ?? '__no-chat__', async () => {
            // an unschedule handled after this reveal claimed the message (in the same chat mutex)
            const cancelledKey = cancelledScheduledMessageCacheKey(revealKeyId);
            if (await scheduledMessageCache.get(cancelledKey)) {
                await scheduledMessageCache.del(cancelledKey);
                logger.debug({ key: pending.key }, 'scheduled message was unscheduled before its reveal');
                return;
            }
            cleanMessage(revealed, authState.creds.me.id, authState.creds.me.lid || '');
            messageSecretStore.rememberMessages([revealed]);
            ev.emit('messages.upsert', { messages: [revealed], type: 'notify' });
            ev.emit('chats.update', [
                {
                    id: jidNormalizedUser(getChatId(revealed.key)),
                    conversationTimestamp: toNumber(revealed.messageTimestamp),
                    messages: [{ message: revealed }]
                }
            ]);
        });
        await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
    };
    /** WAWebScheduledMsgRevealNotificationHandler: the key arrives for someone else's scheduled message */
    const handleScheduledMessageReveal = async (data) => {
        const payload = data.xwa2_notify_scheduled_message_reveal;
        const revealKeyId = typeof payload?.rkid === 'string' ? payload.rkid : undefined;
        const revealKey = typeof payload?.rk === 'string' ? decodeScheduledMessageRevealKey(payload.rk) : undefined;
        if (!revealKeyId || !revealKey) {
            logger.warn('scheduled message reveal notification missing rkid or a valid rk');
            return;
        }
        const notificationChat = typeof payload?.chat_jid === 'string' ? payload.chat_jid : undefined;
        // claim the pending message under the lock, so a message being stored right now either sees the
        // orphan key or is found here. The chat mutex is taken after the lock is released.
        const pending = await scheduledMessageLocks.mutex(revealKeyId, async () => {
            const pending = await scheduledMessageCache.get(pendingScheduledMessageCacheKey(revealKeyId));
            if (!pending) {
                // the key can come before the message
                await scheduledMessageCache.set(orphanRevealKeyCacheKey(revealKeyId), Buffer.from(revealKey).toString('base64'));
                return;
            }
            // your own scheduled messages are shown by the post notification
            if (pending.revealKey)
                return;
            if (pending.key.fromMe || isIgnoredScheduledMessage(pending)) {
                await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
                return;
            }
            if (!(await isSameScheduledMessageChat(notificationChat, pending.key.remoteJid ?? undefined))) {
                logger.warn({ key: pending.key }, 'scheduled message reveal is for another chat, ignoring');
                return;
            }
            await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
            return pending;
        });
        if (!pending)
            return;
        await revealScheduledMessage(revealKeyId, pending, revealKey, toNumber(Number(payload?.st) || 0) || pending.scheduledTimestamp);
    };
    /** WAWebScheduledMsgPostNotificationHandler: a message you scheduled from your phone was posted, or failed */
    const handleScheduledMessagePost = async (data) => {
        const payload = data.xwa2_notify_scheduled_message_post;
        const revealKeyId = typeof payload?.rkid === 'string' ? payload.rkid : undefined;
        const status = typeof payload?.status === 'string' ? payload.status : undefined;
        if (!revealKeyId || !status) {
            logger.warn('scheduled message post notification missing rkid or status');
            return;
        }
        // under the lock, so a message being stored right now is found, and a posted message is claimed
        // before an unschedule can look for it
        const pending = await scheduledMessageLocks.mutex(revealKeyId, async () => {
            const pending = await scheduledMessageCache.get(pendingScheduledMessageCacheKey(revealKeyId));
            if (pending && status === 'SUCCESS' && pending.revealKey && !isIgnoredScheduledMessage(pending)) {
                await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
                if (pending.key.remoteJid && pending.key.id) {
                    await scheduledMessageCache.del(sentScheduledMessageCacheKey(pending.key.remoteJid, pending.key.id));
                }
            }
            return pending;
        });
        if (!pending) {
            logger.debug({ revealKeyId }, 'no scheduled message for post notification');
            return;
        }
        if (isIgnoredScheduledMessage(pending)) {
            await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
            return;
        }
        if (status !== 'SUCCESS') {
            logger.warn({ key: pending.key, status }, 'scheduled message failed to post');
            ev.emit('messages.update', [{ key: pending.key, update: { status: WAMessageStatus.ERROR } }]);
            return;
        }
        // WA Web keeps a record without a key
        if (!pending.revealKey)
            return;
        await revealScheduledMessage(revealKeyId, pending, Buffer.from(pending.revealKey, 'base64'), pending.scheduledTimestamp);
    };
    /** the reveal and post notifications come from the server, so the chat is checked here */
    const isIgnoredScheduledMessage = (pending) => !!pending.key.remoteJid && shouldIgnoreJid(pending.key.remoteJid) === true;
    /** WA Web compares users by LID, since one side can be a phone number */
    const isSameScheduledMessageChat = async (notificationChat, pendingChat) => {
        if (!pendingChat)
            return true;
        if (!notificationChat)
            return false;
        const a = jidNormalizedUser(notificationChat);
        const b = jidNormalizedUser(pendingChat);
        if (a === b)
            return true;
        const isUser = (jid) => isPnUser(jid) || isLidUser(jid);
        if (!isUser(a) || !isUser(b))
            return false;
        const toLid = async (jid) => (isLidUser(jid) ? jid : await signalRepository.lidMapping.getLIDForPN(jid));
        const [lidA, lidB] = await Promise.all([toLid(a), toLid(b)]);
        return !!lidA && !!lidB && jidNormalizedUser(lidA) === jidNormalizedUser(lidB);
    };
    const handleReachoutTimelockNotification = (data) => {
        const payload = data.xwa2_notify_account_reachout_timelock;
        if (!payload) {
            logger.warn('reachout timelock notification missing payload');
            return;
        }
        if (!payload.is_active) {
            logger.info('reachout timelock restriction lifted');
            ev.emit('connection.update', {
                reachoutTimeLock: {
                    isActive: false,
                    enforcementType: ReachoutTimelockEnforcementType.DEFAULT
                }
            });
            return;
        }
        const timeEnforcementEnds = payload.time_enforcement_ends
            ? new Date(parseInt(payload.time_enforcement_ends, 10) * 1000)
            : new Date(Date.now() + 60000);
        const enforcementType = isValidEnforcementType(payload.enforcement_type)
            ? payload.enforcement_type
            : ReachoutTimelockEnforcementType.DEFAULT;
        logger.info({ enforcementType, timeEnforcementEnds }, 'reachout timelock restriction set');
        ev.emit('connection.update', {
            reachoutTimeLock: {
                isActive: true,
                timeEnforcementEnds,
                enforcementType
            }
        });
    };
    const handleGroupShareHistoryModeNotification = (data) => {
        const payload = data.xwa2_notify_group_on_prop_change;
        const mode = payload?.properties?.member_share_group_history_mode;
        const groupId = typeof payload?.id === 'string' ? jidNormalizedUser(payload.id) : '';
        if (!isJidGroup(groupId) || typeof mode !== 'string' || !mode) {
            logger.warn({ id: payload?.id }, 'group share history mode notification missing or invalid payload');
            return;
        }
        if (shouldIgnoreJid(groupId)) {
            return;
        }
        const updatedBy = payload.updated_by;
        const author = typeof updatedBy?.id === 'string' && updatedBy.id ? updatedBy.id : undefined;
        const authorPn = typeof updatedBy?.pn === 'string' && updatedBy.pn ? updatedBy.pn : undefined;
        ev.emit('groups.update', [
            {
                id: groupId,
                memberShareGroupHistoryMode: mode === 'ALL_MEMBER_SHARE' ? 'all_member_share' : 'admin_share',
                ...(author ? { author } : {}),
                ...(authorPn ? { authorPn } : {})
            }
        ]);
    };
    const handleMessageCappingNotification = (data) => {
        const payload = data.xwa2_notify_new_chat_messages_capping_info_update;
        if (!payload) {
            logger.warn('message capping notification missing payload');
            return;
        }
        logger.info({ payload }, 'received message capping update');
        ev.emit('message-capping.update', payload);
    };
    const handleLegacyMexNewsletterNotification = async (node) => {
        const mexNode = getBinaryNodeChild(node, 'mex');
        const updateNode = mexNode?.content ? null : getBinaryNodeChild(node, 'update') || getAllBinaryNodeChildren(node)[0];
        const payloadNode = mexNode?.content ? mexNode : updateNode;
        if (!payloadNode?.content) {
            logger.warn({ node: binaryNodeToString(node) }, 'invalid mex newsletter notification');
            return;
        }
        let data;
        try {
            const payloadContent = payloadNode.content;
            if (Array.isArray(payloadContent)) {
                logger.warn({ payloadNode }, 'invalid mex newsletter notification payload format');
                return;
            }
            const contentBuf = typeof payloadContent === 'string' ? Buffer.from(payloadContent, 'binary') : Buffer.from(payloadContent);
            data = JSON.parse(contentBuf.toString());
        }
        catch (error) {
            logger.error({ err: error, node: binaryNodeToString(node) }, 'failed to parse mex newsletter notification');
            return;
        }
        const operation = data?.operation ?? payloadNode?.attrs?.op_name;
        let updates = data?.updates;
        if (!updates) {
            const linkedProfiles = data?.data?.xwa2_notify_linked_profiles;
            if (linkedProfiles) {
                updates = [linkedProfiles];
            }
        }
        if (!updates || !operation) {
            logger.warn({ data }, 'invalid mex newsletter notification content');
            return;
        }
        logger.info({ operation, updates }, 'got mex newsletter notification');
        switch (operation) {
            case 'NotificationNewsletterUpdate':
                for (const update of updates) {
                    if (update.jid && update.settings && Object.keys(update.settings).length > 0) {
                        ev.emit('newsletter-settings.update', {
                            id: update.jid,
                            update: update.settings
                        });
                    }
                }
                break;
            case 'NotificationNewsletterAdminPromote':
                for (const update of updates) {
                    if (update.jid && update.user) {
                        ev.emit('newsletter-participants.update', {
                            id: update.jid,
                            author: node.attrs.from,
                            user: update.user,
                            new_role: 'ADMIN',
                            action: 'promote'
                        });
                    }
                }
                break;
            case 'NotificationLinkedProfilesUpdates':
                for (const update of updates) {
                    const lid = update?.jid;
                    const addedProfiles = Array.isArray(update?.added_profiles) ? update.added_profiles : [];
                    const mappings = [];
                    for (const profile of addedProfiles) {
                        const pn = typeof profile === 'string' ? profile : (profile?.pn ?? profile?.jid ?? null);
                        if (lid && pn) {
                            const mapping = { lid, pn };
                            ev.emit('lid-mapping.update', mapping);
                            mappings.push(mapping);
                        }
                    }
                    await signalRepository.lidMapping.storeLIDPNMappings(mappings);
                }
                break;
            default:
                logger.info({ operation, data }, 'unhandled mex newsletter notification');
                break;
        }
    };
    const handleNewsletterNotification = async (node) => {
        const from = node.attrs.from;
        const children = getAllBinaryNodeChildren(node);
        const author = node.attrs.participant;
        for (const child of children) {
            logger.debug({ from, child }, 'got newsletter notification');
            switch (child.tag) {
                case 'reaction': {
                    const reactionUpdate = {
                        id: from,
                        server_id: child.attrs.message_id,
                        reaction: {
                            code: getBinaryNodeChildString(child, 'reaction'),
                            count: 1
                        }
                    };
                    ev.emit('newsletter.reaction', reactionUpdate);
                    break;
                }
                case 'view': {
                    const viewUpdate = {
                        id: from,
                        server_id: child.attrs.message_id,
                        count: parseInt(child.content?.toString() || '0', 10)
                    };
                    ev.emit('newsletter.view', viewUpdate);
                    break;
                }
                case 'participant': {
                    const participantUpdate = {
                        id: from,
                        author,
                        user: child.attrs.jid,
                        action: child.attrs.action,
                        new_role: child.attrs.role
                    };
                    ev.emit('newsletter-participants.update', participantUpdate);
                    break;
                }
                case 'update': {
                    const settingsNode = getBinaryNodeChild(child, 'settings');
                    if (settingsNode) {
                        const update = {};
                        const nameNode = getBinaryNodeChild(settingsNode, 'name');
                        if (nameNode?.content)
                            update.name = nameNode.content.toString();
                        const descriptionNode = getBinaryNodeChild(settingsNode, 'description');
                        if (descriptionNode?.content)
                            update.description = descriptionNode.content.toString();
                        ev.emit('newsletter-settings.update', {
                            id: from,
                            update
                        });
                    }
                    break;
                }
                case 'message': {
                    const plaintextNode = getBinaryNodeChild(child, 'plaintext');
                    if (plaintextNode?.content) {
                        try {
                            const contentBuf = typeof plaintextNode.content === 'string'
                                ? Buffer.from(plaintextNode.content, 'binary')
                                : Buffer.from(plaintextNode.content);
                            const messageProto = proto.Message.decode(contentBuf).toJSON();
                            const fullMessage = proto.WebMessageInfo.fromObject({
                                key: {
                                    remoteJid: from,
                                    id: child.attrs.message_id || child.attrs.server_id,
                                    fromMe: false
                                },
                                message: messageProto,
                                messageTimestamp: +child.attrs.t
                            }).toJSON();
                            await upsertMessage(fullMessage, 'append');
                            logger.debug('Processed plaintext newsletter message');
                        }
                        catch (error) {
                            logger.error({ error }, 'Failed to decode plaintext newsletter message');
                        }
                    }
                    break;
                }
                default:
                    logger.warn({ node, child }, 'Unknown newsletter notification child');
                    break;
            }
        }
    };
    const sendMessageAck = async (node, errorCode) => {
        const stanza = buildAckStanza(node, errorCode, authState.creds.me?.id);
        logger.debug({ recv: { tag: node.tag, attrs: node.attrs }, sent: stanza.attrs }, 'sent ack');
        await sendNode(stanza);
    };
    const rejectCall = async (callId, callFrom) => {
        const stanza = {
            tag: 'call',
            attrs: {
                from: authState.creds.me.id,
                to: callFrom
            },
            content: [
                {
                    tag: 'reject',
                    attrs: {
                        'call-id': callId,
                        'call-creator': callFrom,
                        count: '0'
                    },
                    content: undefined
                }
            ]
        };
        await query(stanza);
    };
    const sendRetryReceipt = async (node, forceIncludeKeys, statusSessionMode, decodedStatusKind, retryReason) => {
        const { fullMessage, author: sessionJid } = decodeMessageNode(node, authState.creds.me.id, authState.creds.me.lid || '');
        fullMessage.statusKind = decodedStatusKind ?? fullMessage.statusKind;
        const { key: msgKey } = fullMessage;
        const msgId = msgKey.id;
        const retryParticipant = msgKey?.participant ?? msgKey?.remoteJid ?? node.attrs.from;
        const key = `${msgId}:${retryParticipant}`;
        // An exhausted counter is kept until it expires. Clearing it would let the next
        // delivery of the same message start a new round of retries.
        let retryCount;
        if (messageRetryManager) {
            const attempt = await retryLocks.withLock(retryLockRef(msgId, retryParticipant), async () => {
                messageRetryManager.restoreRetryCount(msgId, (await msgRetryCache.get(key)) ?? 0);
                const result = messageRetryManager.tryIncrement(msgId);
                if (result.proceed) {
                    await msgRetryCache.set(key, result.count);
                }
                return result;
            });
            if (!attempt.proceed) {
                logger.debug({ msgId, count: attempt.count }, 'reached retry limit with new retry manager');
                messageRetryManager.markRetryFailed(msgId);
                return false;
            }
            retryCount = attempt.count;
        }
        else {
            const next = await incrementRetryAndGet(msgId, retryParticipant);
            if (next > maxMsgRetryCount) {
                logger.debug({ retryCount: next, msgId }, 'reached retry limit');
                return false;
            }
            retryCount = next;
        }
        const { account, signedPreKey, signedIdentityKey: identityKey } = authState.creds;
        const fromJid = node.attrs.from;
        const sessionScope = getStatusSessionScope(node, statusSessionMode);
        let shouldRecreateSession = false;
        let recreateReason = '';
        if (enableAutoSessionRecreation && messageRetryManager && retryCount > 1) {
            try {
                const hasSession = await signalRepository.validateSession(sessionJid, sessionScope);
                const canonicalSessionJid = isPnUser(sessionJid) || isHostedPnUser(sessionJid)
                    ? (await signalRepository.lidMapping.getLIDForPN(sessionJid, { useUSync: false })) || sessionJid
                    : sessionJid;
                const retrySessionKey = `${signalRepository.jidToSignalProtocolAddress(canonicalSessionJid)}${sessionScope === 'status' ? '_status' : ''}`;
                const result = messageRetryManager.shouldRecreateSession(retrySessionKey, hasSession.exists);
                shouldRecreateSession = result.recreate;
                recreateReason = result.reason;
                if (shouldRecreateSession) {
                    logger.debug({ fromJid, retryCount, reason: recreateReason }, 'recreating session for retry');
                    await signalRepository.deleteSession([sessionJid], sessionScope ?? 'default');
                    forceIncludeKeys = true;
                }
            }
            catch (error) {
                logger.warn({ error, fromJid }, 'failed to check session recreation');
            }
        }
        if (retryCount === 1 && !isExcludedPlaceholderNode(node) && !isPlaceholderTooOld(fullMessage.messageTimestamp)) {
            // Use new retry manager for phone requests if available
            if (messageRetryManager) {
                messageRetryManager.schedulePhoneRequest(msgId, async () => {
                    try {
                        const requestId = await requestPlaceholderResend(msgKey, fullMessage);
                        logger.debug(`sendRetryRequest: requested placeholder resend (${requestId}) for message ${msgId} (scheduled)`);
                    }
                    catch (error) {
                        logger.warn({ error, msgId }, 'failed to send scheduled phone request');
                    }
                });
            }
            else {
                const msgId = await requestPlaceholderResend(msgKey, fullMessage);
                logger.debug(`sendRetryRequest: requested placeholder resend for message ${msgId}`);
            }
        }
        const deviceIdentity = encodeSignedDeviceIdentity(account, true);
        let sent = false;
        const sendWithKeys = authState.keys.transaction(async () => {
            const receipt = {
                tag: 'receipt',
                attrs: {
                    id: msgId,
                    type: 'retry',
                    to: node.attrs.from,
                    ...(fullMessage.statusKind ? { class: 'status' } : {})
                },
                content: [
                    {
                        tag: 'retry',
                        attrs: {
                            count: retryCount.toString(),
                            id: node.attrs.id,
                            t: node.attrs.t,
                            v: '1',
                            ...(retryReason !== undefined ? { error: retryReason.toString() } : {})
                        }
                    },
                    {
                        tag: 'registration',
                        attrs: {},
                        content: encodeBigEndian(authState.creds.registrationId)
                    }
                ]
            };
            if (node.attrs.recipient) {
                receipt.attrs.recipient = node.attrs.recipient;
            }
            if (node.attrs.participant) {
                receipt.attrs.participant = node.attrs.participant;
            }
            if (retryCount > 1 || forceIncludeKeys || shouldRecreateSession) {
                const { update, preKeys } = await getNextPreKeys(authState, 1);
                const [keyId] = Object.keys(preKeys);
                const key = preKeys[+keyId];
                const content = receipt.content;
                content.push({
                    tag: 'keys',
                    attrs: {},
                    content: [
                        { tag: 'type', attrs: {}, content: Buffer.from(KEY_BUNDLE_TYPE) },
                        { tag: 'identity', attrs: {}, content: identityKey.public },
                        xmppPreKey(key, +keyId),
                        xmppSignedPreKey(signedPreKey),
                        { tag: 'device-identity', attrs: {}, content: deviceIdentity }
                    ]
                });
                ev.emit('creds.update', update);
            }
            await sendNode(receipt);
            sent = true;
            logger.info({ msgAttrs: node.attrs, retryCount }, 'sent retry receipt');
        }, authState?.creds?.me?.id || 'sendRetryRequest');
        try {
            await sendWithKeys;
        }
        catch (err) {
            if (!sent)
                throw err;
            logger.error({ err, msgId }, 'sent retry receipt, but failed to save its keys');
        }
        return true;
    };
    const sendRetryRequest = async (node, forceIncludeKeys = false, statusSessionMode = config.getStatusSessionMode?.(), decodedStatusKind) => {
        await sendRetryReceipt(node, forceIncludeKeys, statusSessionMode, decodedStatusKind);
    };
    const inFlightPreKeyLow = new Set();
    const reissueTcTokenAfterIdentityChange = (from) => {
        void (async () => {
            const normalizedJid = jidNormalizedUser(from);
            const tcJid = await resolveTcTokenJid(normalizedJid, getLIDForPN);
            const tcTokenData = await authState.keys.get('tctoken', [tcJid]);
            const senderTs = tcTokenData?.[tcJid]?.senderTimestamp;
            if (senderTs === null || senderTs === undefined || isTcTokenExpired(senderTs)) {
                return;
            }
            logger.debug({ jid: normalizedJid, senderTimestamp: senderTs }, 'identity changed, re-issuing tctoken');
            const getPNForLID = signalRepository.lidMapping.getPNForLID.bind(signalRepository.lidMapping);
            const issueJid = await resolveIssuanceJid(normalizedJid, sock.serverProps.lidTrustedTokenIssueToLid, getLIDForPN, getPNForLID);
            const result = await issuePrivacyTokens([issueJid], senderTs);
            await storeTcTokensFromIqResult({
                result,
                fallbackJid: tcJid,
                keys: authState.keys,
                getLIDForPN,
                onNewJidStored: trackTcTokenJid
            });
        })().catch(err => {
            logger.debug({ jid: from, err: err?.message }, 'failed to re-issue tctoken after identity change');
        });
    };
    const handleEncryptNotification = async (node) => {
        const from = node.attrs.from;
        if (from === S_WHATSAPP_NET) {
            const stanzaId = node.attrs.id;
            if (stanzaId && inFlightPreKeyLow.has(stanzaId)) {
                return;
            }
            const countChild = getBinaryNodeChild(node, 'count');
            if (!countChild) {
                logger.debug({ node }, 'encrypt notification without <count>, nothing to upload');
                return;
            }
            const count = +countChild.attrs.value;
            logger.debug({ count }, 'recv pre-key count, uploading pre-keys');
            if (stanzaId)
                inFlightPreKeyLow.add(stanzaId);
            runDetached(async () => {
                try {
                    await uploadPreKeys(INITIAL_PREKEY_COUNT);
                }
                finally {
                    if (stanzaId)
                        inFlightPreKeyLow.delete(stanzaId);
                }
            }, logger, { op: 'preKeyLow.uploadPreKeys', stanzaId });
        }
        else {
            const result = await handleIdentityChange(node, {
                meId: authState.creds.me?.id,
                meLid: authState.creds.me?.lid,
                validateSession: signalRepository.validateSession,
                assertSessions,
                debounceCache: identityAssertDebounce,
                inFlightRefreshes: inFlightIdentityRefreshes,
                logger,
                onBeforeSessionRefresh: reissueTcTokenAfterIdentityChange
            });
            if (result.action === 'no_identity_node') {
                logger.info({ node }, 'unknown encrypt notification');
            }
        }
    };
    const handleGroupNotification = (fullNode, child, msg) => {
        const actingParticipantLid = fullNode.attrs.participant;
        const actingParticipantPn = fullNode.attrs.participant_pn;
        const actingParticipantUsername = fullNode.attrs.participant_username;
        const affectedParticipantLid = getBinaryNodeChild(child, 'participant')?.attrs?.jid || actingParticipantLid;
        const affectedParticipantPn = getBinaryNodeChild(child, 'participant')?.attrs?.phone_number || actingParticipantPn;
        switch (child?.tag) {
            case 'create':
                const metadata = extractGroupMetadata(child);
                learnUsernames(getGroupMetadataUsernames(metadata));
                msg.messageStubType = WAMessageStubType.GROUP_CREATE;
                msg.messageStubParameters = [metadata.subject];
                msg.key = { participant: metadata.owner, participantAlt: metadata.ownerPn };
                ev.emit('chats.upsert', [
                    {
                        id: metadata.id,
                        name: metadata.subject,
                        conversationTimestamp: metadata.creation
                    }
                ]);
                ev.emit('groups.upsert', [
                    {
                        ...metadata,
                        author: actingParticipantLid,
                        authorPn: actingParticipantPn,
                        authorUsername: actingParticipantUsername
                    }
                ]);
                break;
            case 'ephemeral':
            case 'not_ephemeral':
                msg.message = {
                    protocolMessage: {
                        type: proto.Message.ProtocolMessage.Type.EPHEMERAL_SETTING,
                        ephemeralExpiration: +(child.attrs.expiration || 0)
                    }
                };
                break;
            case 'modify':
                msg.messageStubParameters = getBinaryNodeChildren(child, 'participant').map(({ attrs }) => JSON.stringify({
                    id: attrs.jid,
                    phoneNumber: isLidUser(attrs.jid) && isPnUser(attrs.phone_number) ? attrs.phone_number : undefined,
                    lid: isPnUser(attrs.jid) && isLidUser(attrs.lid) ? attrs.lid : undefined,
                    username: attrs.participant_username || attrs.username || undefined
                }));
                msg.messageStubType = WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER;
                break;
            case 'promote':
            case 'demote':
            case 'remove':
            case 'add':
            case 'leave':
                const stubType = `GROUP_PARTICIPANT_${child.tag.toUpperCase()}`;
                msg.messageStubType = WAMessageStubType[stubType];
                const participants = getBinaryNodeChildren(child, 'participant').map(({ attrs }) => {
                    return {
                        id: attrs.jid,
                        phoneNumber: isLidUser(attrs.jid) && isPnUser(attrs.phone_number) ? attrs.phone_number : undefined,
                        lid: isPnUser(attrs.jid) && isLidUser(attrs.lid) ? attrs.lid : undefined,
                        username: attrs.participant_username || attrs.username || undefined,
                        admin: (attrs.type || null)
                    };
                });
                // keyed by the LID when the stanza gives one, like message keys
                learnUsernames(participants.map(({ id, lid, username }) => ({ id: lid || id, username })));
                if (participants.length === 1 &&
                    (areJidsSameUser(participants[0].id, actingParticipantLid) ||
                        areJidsSameUser(participants[0].id, actingParticipantPn)) &&
                    child.tag === 'remove') {
                    msg.messageStubType = WAMessageStubType.GROUP_PARTICIPANT_LEAVE;
                }
                msg.messageStubParameters = participants.map(a => JSON.stringify(a));
                break;
            case 'subject':
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_SUBJECT;
                msg.messageStubParameters = [child.attrs.subject];
                break;
            case 'description':
                const description = getBinaryNodeChild(child, 'body')?.content?.toString();
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_DESCRIPTION;
                msg.messageStubParameters = description ? [description] : undefined;
                break;
            case 'announcement':
            case 'not_announcement':
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_ANNOUNCE;
                msg.messageStubParameters = [child.tag === 'announcement' ? 'on' : 'off'];
                break;
            case 'locked':
            case 'unlocked':
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_RESTRICT;
                msg.messageStubParameters = [child.tag === 'locked' ? 'on' : 'off'];
                break;
            case 'invite':
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_INVITE_LINK;
                msg.messageStubParameters = [child.attrs.code];
                break;
            case 'member_add_mode':
                const addMode = child.content;
                if (addMode) {
                    msg.messageStubType = WAMessageStubType.GROUP_MEMBER_ADD_MODE;
                    msg.messageStubParameters = [addMode.toString()];
                }
                break;
            case 'membership_approval_mode':
                const approvalMode = getBinaryNodeChild(child, 'group_join');
                if (approvalMode) {
                    msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_MODE;
                    msg.messageStubParameters = [approvalMode.attrs.state];
                }
                break;
            case 'created_membership_requests':
                msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD;
                msg.messageStubParameters = [
                    JSON.stringify({ lid: affectedParticipantLid, pn: affectedParticipantPn }),
                    'created',
                    child.attrs.request_method
                ];
                break;
            case 'revoked_membership_requests':
                const isDenied = areJidsSameUser(affectedParticipantLid, actingParticipantLid);
                msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD;
                msg.messageStubParameters = [
                    JSON.stringify({ lid: affectedParticipantLid, pn: affectedParticipantPn }),
                    isDenied ? 'revoked' : 'rejected'
                ];
                break;
        }
        const notify = fullNode.attrs.notify;
        if (notify && (msg.messageStubType || msg.message)) {
            msg.pushName = notify;
        }
    };
    const handleDevicesNotification = async (node) => {
        const [child] = getAllBinaryNodeChildren(node);
        const from = jidNormalizedUser(node.attrs.from);
        if (!child) {
            logger.debug({ from }, 'devices notification missing child, skipping');
            return;
        }
        const tag = child.tag;
        const deviceHash = child.attrs.device_hash;
        const devices = getBinaryNodeChildren(child, 'device');
        if (areJidsSameUser(from, authState.creds.me.id) || areJidsSameUser(from, authState.creds.me.lid)) {
            const deviceJids = devices.map(d => d.attrs.jid);
            logger.info({ deviceJids }, 'got my own devices');
        }
        if (!devices.length) {
            logger.debug({ from, tag }, 'no devices in notification, skipping');
            return;
        }
        const decoded = [];
        for (const d of devices) {
            const jid = d.attrs.jid;
            if (!jid)
                continue;
            const parts = jidDecode(jid);
            if (!parts) {
                logger.debug({ jid }, 'failed to decode device jid, skipping');
                continue;
            }
            decoded.push({ jid, user: parts.user, server: parts.server, device: parts.device });
        }
        if (!decoded.length)
            return;
        await devicesMutex.mutex(async () => {
            const byUser = new Map();
            for (const d of decoded) {
                const list = byUser.get(d.user) || [];
                list.push(d);
                byUser.set(d.user, list);
            }
            for (const [user, entries] of byUser) {
                if (tag === 'update') {
                    logger.debug({ user }, `${user}'s device list updated, dropping cached devices`);
                    await userDevicesCache?.del(user);
                    continue;
                }
                if (tag === 'remove') {
                    await signalRepository.deleteSession(entries.map(e => e.jid));
                }
                const existingCache = (await userDevicesCache?.get(user)) || [];
                if (!existingCache.length) {
                    logger.debug({ user, tag }, 'device list not cached, deferring to USync refresh');
                    continue;
                }
                const affected = new Set(entries.map(e => e.device));
                let updatedDevices;
                switch (tag) {
                    case 'add':
                        logger.info({ deviceHash, count: entries.length }, 'devices added');
                        updatedDevices = [
                            ...existingCache.filter(d => !affected.has(d.device)),
                            ...entries.map(e => ({ user: e.user, server: e.server, device: e.device }))
                        ];
                        break;
                    case 'remove':
                        logger.info({ deviceHash, count: entries.length }, 'devices removed');
                        updatedDevices = existingCache.filter(d => !affected.has(d.device));
                        break;
                    default:
                        logger.debug({ tag }, 'Unknown device list change tag');
                        continue;
                }
                if (updatedDevices.length === 0) {
                    await userDevicesCache?.del(user);
                }
                else {
                    await userDevicesCache?.set(user, updatedDevices);
                }
            }
        });
    };
    const processNotification = async (node) => {
        const result = {};
        const [child] = getAllBinaryNodeChildren(node);
        const nodeType = node.attrs.type;
        const from = jidNormalizedUser(node.attrs.from);
        switch (nodeType) {
            case 'newsletter':
                await handleNewsletterNotification(node);
                break;
            case 'mex':
                await handleMexNotification(node);
                break;
            case 'w:gp2':
                handleGroupNotification(node, child, result);
                break;
            case 'mediaretry':
                const event = decodeMediaRetryNode(node);
                ev.emit('messages.media-update', [event]);
                break;
            case 'encrypt':
                await handleEncryptNotification(node);
                break;
            case 'devices':
                try {
                    await handleDevicesNotification(node);
                }
                catch (error) {
                    logger.error({ error, node }, 'failed to handle devices notification');
                }
                break;
            case 'server_sync':
                const collections = getBinaryNodeChildren(node, 'collection')
                    .map(({ attrs }) => attrs.name)
                    .filter(Boolean);
                for (const collection of new Set(collections)) {
                    runDetached(() => resyncAppState([collection], false), logger, {
                        op: 'server_sync.resyncAppState',
                        collection
                    });
                }
                break;
            case 'picture':
                const setPicture = getBinaryNodeChild(node, 'set');
                const delPicture = getBinaryNodeChild(node, 'delete');
                const pictureChange = setPicture || delPicture;
                if (!pictureChange) {
                    break;
                }
                const pictureTarget = jidNormalizedUser(pictureChange.attrs.jid) ||
                    jidNormalizedUser(node?.attrs?.from) ||
                    pictureChange.attrs.hash ||
                    '';
                if (!shouldIgnoreJid(pictureTarget)) {
                    ev.emit('contacts.update', [{ id: pictureTarget, imgUrl: setPicture ? 'changed' : 'removed' }]);
                }
                if (isJidGroup(from)) {
                    const node = setPicture || delPicture;
                    result.messageStubType = WAMessageStubType.GROUP_CHANGE_ICON;
                    if (setPicture) {
                        result.messageStubParameters = [setPicture.attrs.id];
                    }
                    result.participant = node?.attrs.author;
                    result.key = {
                        ...(result.key || {}),
                        participant: setPicture?.attrs.author
                    };
                }
                break;
            case 'account_sync':
                if (child.tag === 'disappearing_mode') {
                    const newDuration = +child.attrs.duration;
                    const timestamp = +child.attrs.t;
                    logger.info({ newDuration }, 'updated account disappearing mode');
                    ev.emit('creds.update', {
                        accountSettings: {
                            ...authState.creds.accountSettings,
                            defaultDisappearingMode: {
                                ephemeralExpiration: newDuration,
                                ephemeralSettingTimestamp: timestamp
                            }
                        }
                    });
                }
                else if (child.tag === 'blocklist') {
                    const blocklists = getBinaryNodeChildren(child, 'item');
                    for (const { attrs } of blocklists) {
                        const blocklist = [attrs.jid];
                        const type = attrs.action === 'block' ? 'add' : 'remove';
                        ev.emit('blocklist.update', { blocklist, type });
                    }
                }
                break;
            case 'link_code_companion_reg':
                const linkCodeCompanionReg = getBinaryNodeChild(node, 'link_code_companion_reg');
                if (linkCodeCompanionReg?.attrs.stage !== 'primary_hello')
                    break;
                const ref = toRequiredBuffer(getBinaryNodeChildBuffer(linkCodeCompanionReg, 'link_code_pairing_ref'));
                const primaryIdentityPublicKey = toRequiredBuffer(getBinaryNodeChildBuffer(linkCodeCompanionReg, 'primary_identity_pub'));
                const primaryEphemeralPublicKeyWrapped = toRequiredBuffer(getBinaryNodeChildBuffer(linkCodeCompanionReg, 'link_code_pairing_wrapped_primary_ephemeral_pub'));
                const codePairingPublicKey = await decipherLinkPublicKey(primaryEphemeralPublicKeyWrapped);
                const companionSharedKey = Curve.sharedKey(authState.creds.pairingEphemeralKeyPair.private, codePairingPublicKey);
                const random = randomBytes(32);
                const linkCodeSalt = randomBytes(32);
                const linkCodePairingExpanded = hkdf(companionSharedKey, 32, {
                    salt: linkCodeSalt,
                    info: 'link_code_pairing_key_bundle_encryption_key'
                });
                const encryptPayload = Buffer.concat([
                    Buffer.from(authState.creds.signedIdentityKey.public),
                    primaryIdentityPublicKey,
                    random
                ]);
                const encryptIv = randomBytes(12);
                const encrypted = aesEncryptGCM(encryptPayload, linkCodePairingExpanded, encryptIv, Buffer.alloc(0));
                const encryptedPayload = Buffer.concat([linkCodeSalt, encryptIv, encrypted]);
                const identitySharedKey = Curve.sharedKey(authState.creds.signedIdentityKey.private, primaryIdentityPublicKey);
                const identityPayload = Buffer.concat([companionSharedKey, identitySharedKey, random]);
                authState.creds.advSecretKey = Buffer.from(hkdf(identityPayload, 32, { info: 'adv_secret' })).toString('base64');
                await query({
                    tag: 'iq',
                    attrs: {
                        to: S_WHATSAPP_NET,
                        type: 'set',
                        id: sock.generateMessageTag(),
                        xmlns: 'md'
                    },
                    content: [
                        {
                            tag: 'link_code_companion_reg',
                            attrs: {
                                jid: authState.creds.me.id,
                                stage: 'companion_finish'
                            },
                            content: [
                                {
                                    tag: 'link_code_pairing_wrapped_key_bundle',
                                    attrs: {},
                                    content: encryptedPayload
                                },
                                {
                                    tag: 'companion_identity_public',
                                    attrs: {},
                                    content: authState.creds.signedIdentityKey.public
                                },
                                {
                                    tag: 'link_code_pairing_ref',
                                    attrs: {},
                                    content: ref
                                }
                            ]
                        }
                    ]
                });
                authState.creds.registered = true;
                ev.emit('creds.update', authState.creds);
                break;
            case 'privacy_token':
                await handlePrivacyTokenNotification(node);
                break;
        }
        if (Object.keys(result).length) {
            return result;
        }
    };
    const tcTokenKnownJids = new Set();
    const tcTokenIndexLoaded = (async () => {
        try {
            const jids = await readTcTokenIndex(authState.keys);
            for (const jid of jids)
                tcTokenKnownJids.add(jid);
            logger.debug({ count: tcTokenKnownJids.size }, 'loaded tctoken index');
        }
        catch (err) {
            logger.warn({ err: err?.message }, 'failed to load tctoken index');
        }
    })();
    let tcTokenIndexTimer;
    async function flushTcTokenIndex() {
        if (tcTokenIndexTimer) {
            clearTimeout(tcTokenIndexTimer);
            tcTokenIndexTimer = undefined;
        }
        await commitTcTokenWithIndex(authState.keys, tcTokenKnownJids);
    }
    function scheduleTcTokenIndexSave() {
        if (tcTokenIndexTimer) {
            clearTimeout(tcTokenIndexTimer);
        }
        tcTokenIndexTimer = setTimeout(() => {
            tcTokenIndexTimer = undefined;
            flushTcTokenIndex().catch(err => {
                logger.warn({ err: err?.message }, 'failed to save tctoken index');
            });
        }, 5000);
    }
    function trackTcTokenJid(jid) {
        if (jid && jid !== TC_TOKEN_INDEX_KEY && !tcTokenKnownJids.has(jid)) {
            tcTokenKnownJids.add(jid);
            scheduleTcTokenIndexSave();
        }
    }
    const handlePrivacyTokenNotification = async (node) => {
        const tokensNode = getBinaryNodeChild(node, 'tokens');
        if (!tokensNode)
            return;
        const from = jidNormalizedUser(node.attrs.from);
        const senderLid = node.attrs.sender_lid && isLidUser(jidNormalizedUser(node.attrs.sender_lid))
            ? jidNormalizedUser(node.attrs.sender_lid)
            : undefined;
        const fallbackJid = senderLid ?? (await resolveTcTokenJid(from, getLIDForPN));
        logger.debug({ from, storageJid: fallbackJid }, 'processing privacy token notification');
        await storeTcTokensFromIqResult({
            result: node,
            fallbackJid,
            keys: authState.keys,
            getLIDForPN,
            onNewJidStored: trackTcTokenJid
        });
    };
    async function decipherLinkPublicKey(data) {
        const buffer = toRequiredBuffer(data);
        const salt = buffer.slice(0, 32);
        const secretKey = await derivePairingCodeKey(authState.creds.pairingCode, salt);
        const iv = buffer.slice(32, 48);
        const payload = buffer.slice(48, 80);
        return aesDecryptCTR(payload, secretKey, iv);
    }
    function toRequiredBuffer(data) {
        if (data === undefined) {
            throw new Boom('Invalid buffer', { statusCode: 400 });
        }
        return data instanceof Buffer ? data : Buffer.from(data);
    }
    const willSendMessageAgain = async (id, participant) => {
        const key = `${id}:${participant}`;
        const retryCount = (await msgRetryCache.get(key)) ?? 0;
        return retryCount < maxMsgRetryCount;
    };
    const updateSendMessageAgainCount = async (id, participant) => {
        await incrementRetryAndGet(id, participant);
    };
    const acceptRetryIds = async (ids, participant) => {
        const accepted = [];
        for (const id of ids) {
            if (id && (await willSendMessageAgain(id, participant))) {
                await updateSendMessageAgainCount(id, participant);
                accepted.push(id);
            }
        }
        return accepted;
    };
    const isAllowedGroupHistoryRetry = async (bundle, requester) => {
        const { id: meId, lid: meLid } = authState.creds.me;
        if (areJidsSameUser(requester, meId) || (!!meLid && areJidsSameUser(requester, meLid))) {
            return true;
        }
        const user = jidNormalizedUser(requester);
        if (isGroupHistoryReceiver(bundle.messageHistoryMetadata, [user])) {
            return true;
        }
        try {
            const alternate = isLidUser(user)
                ? await signalRepository.lidMapping.getPNForLID(user)
                : await signalRepository.lidMapping.getLIDForPN(user);
            return isGroupHistoryReceiver(bundle.messageHistoryMetadata, [alternate]);
        }
        catch (err) {
            logger.warn({ err, requester }, 'failed to map history bundle retry requester');
            return false;
        }
    };
    const sendMessagesAgain = async (key, ids, retryNode, receiptNode) => {
        const remoteJid = key.remoteJid;
        const participant = key.participant || remoteJid;
        const retryCount = +retryNode.attrs.count || 1;
        const msgId = ids[0];
        const msgs = [];
        const groupStatusIds = new Set();
        let deniedBundle = false;
        for (const id of ids) {
            let msg;
            if (messageRetryManager) {
                const cachedMsg = messageRetryManager.getRecentMessage(remoteJid, id);
                if (cachedMsg) {
                    msg = cachedMsg.message;
                    if (cachedMsg.groupStatus) {
                        groupStatusIds.add(id);
                    }
                    logger.debug({ jid: remoteJid, id }, 'found message in retry cache');
                    // Mark retry as successful since we found the message
                    messageRetryManager.markRetrySuccess(id, remoteJid);
                }
            }
            if (!msg) {
                msg = await getMessage({ ...key, id });
                if (msg) {
                    logger.debug({ jid: remoteJid, id }, 'found message via getMessage');
                    if (messageRetryManager) {
                        messageRetryManager.markRetrySuccess(id, remoteJid);
                    }
                }
            }
            if (msg && messageRetryManager?.isGroupStatusMessage(remoteJid, id)) {
                groupStatusIds.add(id);
            }
            const historyBundle = msg ? normalizeMessageContent(msg)?.messageHistoryBundle : undefined;
            if (historyBundle && !(await isAllowedGroupHistoryRetry(historyBundle, participant))) {
                logger.warn({ jid: remoteJid, id, participant }, 'ignoring history bundle retry from a non-receiver');
                msg = undefined;
                deniedBundle = true;
            }
            msgs.push(msg);
        }
        if (deniedBundle && !msgs.some(Boolean)) {
            return;
        }
        const sendToAll = !jidDecode(participant)?.device;
        const sessionId = signalRepository.jidToSignalProtocolAddress(participant);
        let injectedFromBundle = false;
        const bundle = extractE2ESessionFromRetryReceipt(receiptNode);
        if (bundle) {
            try {
                await signalRepository.injectE2ESession({ jid: participant, session: bundle });
                injectedFromBundle = true;
                logger.debug({ participant, retryCount }, 'injected session from retry receipt key bundle');
            }
            catch (error) {
                logger.warn({ error, participant }, 'failed to inject session from retry receipt');
            }
        }
        if (!injectedFromBundle) {
            const receivedRegId = getBinaryNodeChildUInt(receiptNode, 'registration', 4);
            if (typeof receivedRegId === 'number' && Number.isInteger(receivedRegId)) {
                const info = await signalRepository.getSessionInfo(participant);
                if (info && info.registrationId !== 0 && info.registrationId !== receivedRegId) {
                    logger.info({ participant, stored: info.registrationId, received: receivedRegId }, 'reg id mismatch on retry without bundle, deleting session');
                    await signalRepository.deleteSession([participant]);
                }
            }
        }
        const BASE_KEY_CHECK_RETRY = 2;
        if (msgId && messageRetryManager) {
            const info = await signalRepository.getSessionInfo(participant);
            if (info) {
                if (retryCount === BASE_KEY_CHECK_RETRY) {
                    messageRetryManager.saveBaseKey(sessionId, msgId, info.baseKey);
                }
                else if (retryCount > BASE_KEY_CHECK_RETRY) {
                    if (messageRetryManager.hasSameBaseKey(sessionId, msgId, info.baseKey)) {
                        logger.warn({ participant, retryCount }, 'base key collision on retry, forcing fresh session');
                        await signalRepository.deleteSession([participant], 'default');
                    }
                    messageRetryManager.deleteBaseKey(sessionId, msgId);
                }
            }
        }
        let shouldRecreateSession = false;
        let recreateReason = '';
        if (enableAutoSessionRecreation && messageRetryManager && retryCount > 1 && !injectedFromBundle) {
            try {
                const hasSession = await signalRepository.validateSession(participant);
                const canonicalParticipant = isPnUser(participant) || isHostedPnUser(participant)
                    ? (await signalRepository.lidMapping.getLIDForPN(participant, { useUSync: false })) || participant
                    : participant;
                const retrySessionKey = signalRepository.jidToSignalProtocolAddress(canonicalParticipant);
                const result = messageRetryManager.shouldRecreateSession(retrySessionKey, hasSession.exists);
                shouldRecreateSession = result.recreate;
                recreateReason = result.reason;
                if (shouldRecreateSession) {
                    logger.debug({ participant, retryCount, reason: recreateReason }, 'recreating session for outgoing retry');
                    await signalRepository.deleteSession([participant], 'default');
                }
            }
            catch (error) {
                logger.warn({ error, participant }, 'failed to check session recreation for outgoing retry');
            }
        }
        if (!injectedFromBundle) {
            await assertSessions([participant], true);
        }
        if (isJidGroup(remoteJid)) {
            await resetGroupSenderKeyMemory(remoteJid);
        }
        logger.debug({ participant, sendToAll, shouldRecreateSession, recreateReason, injectedFromBundle }, 'prepared session for retry resend');
        for (const [i, msg] of msgs.entries()) {
            if (!ids[i])
                continue;
            if (msg) {
                const msgRelayOpts = { messageId: ids[i] };
                if (groupStatusIds.has(ids[i])) {
                    msgRelayOpts.groupStatus = true;
                }
                if (normalizeMessageContent(msg)?.messageHistoryBundle) {
                    msgRelayOpts.participant = { jid: participant, count: +retryNode.attrs.count };
                }
                else if (sendToAll) {
                    msgRelayOpts.useUserDevicesCache = false;
                }
                else {
                    msgRelayOpts.participant = {
                        jid: participant,
                        count: +retryNode.attrs.count
                    };
                }
                const bizNode = getBizNodeForMessage(msg);
                if (bizNode)
                    msgRelayOpts.additionalNodes = [bizNode];
                await relayMessage(key.remoteJid, msg, msgRelayOpts);
            }
            else {
                logger.debug({ jid: key.remoteJid, id: ids[i] }, 'recv retry request, but message not available');
            }
        }
    };
    const handleReceipt = async (node) => {
        const { attrs, content } = node;
        const isLid = attrs.from.includes('lid');
        const isNodeFromMe = areJidsSameUser(attrs.participant || attrs.from, isLid ? authState.creds.me?.lid : authState.creds.me?.id);
        const remoteJid = !isNodeFromMe || isJidGroup(attrs.from) ? attrs.from : attrs.recipient;
        const fromMe = !attrs.recipient || ((attrs.type === 'retry' || attrs.type === 'sender') && isNodeFromMe);
        const key = {
            remoteJid,
            id: '',
            fromMe,
            participant: attrs.participant
        };
        // group receipts carry the reader's username (WAWebHandleMsgReceiptParser)
        learnUsernames([{ id: attrs.participant, username: attrs.participant_username }]);
        const ids = [attrs.id];
        if (Array.isArray(content)) {
            const items = getBinaryNodeChildren(content[0], 'item');
            ids.push(...items.map(i => i.attrs.id));
        }
        try {
            await Promise.all([
                receiptMutex.mutex(remoteJid ?? '__no-chat__', async () => {
                    const status = getStatusFromReceiptType(attrs.type);
                    if (typeof status !== 'undefined' &&
                        (status >= proto.WebMessageInfo.Status.SERVER_ACK || !isNodeFromMe)) {
                        if (isJidGroup(remoteJid) || isJidStatusBroadcast(remoteJid)) {
                            if (attrs.participant) {
                                const updateKey = status === proto.WebMessageInfo.Status.DELIVERY_ACK ? 'receiptTimestamp' : 'readTimestamp';
                                ev.emit('message-receipt.update', ids.map(id => ({
                                    key: { ...key, id },
                                    receipt: {
                                        userJid: jidNormalizedUser(attrs.participant),
                                        [updateKey]: +attrs.t
                                    }
                                })));
                            }
                        }
                        else {
                            ev.emit('messages.update', ids.map(id => ({
                                key: { ...key, id },
                                update: { status }
                            })));
                            const receiptTimestamp = Number(attrs.t);
                            const updateKey = status === proto.WebMessageInfo.Status.DELIVERY_ACK
                                ? 'receiptTimestamp'
                                : status === proto.WebMessageInfo.Status.READ
                                    ? 'readTimestamp'
                                    : status === proto.WebMessageInfo.Status.PLAYED
                                        ? 'playedTimestamp'
                                        : undefined;
                            if (updateKey && Number.isSafeInteger(receiptTimestamp) && receiptTimestamp > 0) {
                                ev.emit('message-receipt.update', ids.map(id => ({
                                    key: { ...key, id },
                                    receipt: { userJid: jidNormalizedUser(attrs.from), [updateKey]: receiptTimestamp }
                                })));
                            }
                        }
                    }
                    if (attrs.type === 'retry') {
                        key.participant = key.participant || attrs.from;
                        const retryNode = getBinaryNodeChild(node, 'retry');
                        if (!key.fromMe) {
                            logger.info({ attrs, key }, 'recv retry for not fromMe message');
                        }
                        else if (key.participant) {
                            try {
                                const acceptedIds = await acceptRetryIds(ids, key.participant);
                                if (acceptedIds.length) {
                                    logger.debug({ attrs, key, ids: acceptedIds }, 'recv retry request');
                                    await sendMessagesAgain(key, acceptedIds, retryNode, node);
                                }
                                else {
                                    logger.info({ attrs, key }, 'will not send message again, as sent too many times');
                                }
                            }
                            catch (error) {
                                logger.error({ key, ids, trace: error instanceof Error ? error.stack : 'Unknown error' }, 'error in sending message again');
                            }
                        }
                    }
                })
            ]);
        }
        finally {
            await sendMessageAck(node).catch(ackErr => logger.error({ ackErr }, 'failed to ack receipt'));
        }
    };
    const handleNotification = async (node) => {
        const remoteJid = node.attrs.from;
        try {
            await Promise.all([
                notificationMutex.mutex(async () => {
                    const msg = await processNotification(node);
                    if (msg) {
                        const fromMe = areJidsSameUser(node.attrs.participant || remoteJid, authState.creds.me.id);
                        const { senderAlt: participantAlt, addressingMode } = extractAddressingContext(node);
                        msg.key = {
                            remoteJid,
                            fromMe,
                            participant: node.attrs.participant,
                            participantAlt,
                            participantUsername: node.attrs.participant_username,
                            addressingMode,
                            id: node.attrs.id,
                            ...(msg.key || {})
                        };
                        msg.participant ?? (msg.participant = node.attrs.participant);
                        msg.messageTimestamp = +node.attrs.t;
                        learnUsernames(getMessageKeyUsernames(msg.key));
                        const fullMsg = proto.WebMessageInfo.fromObject(msg);
                        await upsertMessage(fullMsg, 'append');
                    }
                })
            ]);
        }
        finally {
            await sendMessageAck(node).catch(ackErr => logger.error({ ackErr }, 'failed to ack notification'));
        }
    };
    /**
     * Sends the delivery receipt for a decrypted message. A failure never stops the message from being emitted:
     * the server redelivers it after a reconnect, but the same ciphertext can't be decrypted twice.
     * WA Web doesn't wait for this receipt either (WAWebSendDeliveryReceiptJob).
     */
    const answerDecrypted = async (node, sendDeliveryReceipt) => {
        try {
            await sendDeliveryReceipt();
        }
        catch (error) {
            logger.error({ error, msgId: node.attrs.id }, 'failed to send delivery receipt');
            if (ws.isOpen) {
                await sendMessageAck(node).catch(ackErr => logger.error({ ackErr }, 'failed to ack message without receipt'));
            }
        }
    };
    /**
     * Meta AI replies (`<enc type="msmsg">`) are not Signal-encrypted: they are
     * sealed with a key derived from the `messageSecret` of the message we sent
     * the bot (WAWebBotMessageSecret). Without that parent we NACK 495 like WA
     * Web does when it has no secret; there is no retry receipt for msmsg.
     */
    const handleBotMessage = async (node, encNode) => {
        const metaNode = getBinaryNodeChild(node, 'meta');
        const botNode = getBinaryNodeChild(node, 'bot');
        let acked = false;
        const nack = async (reason, extra) => {
            logger.debug({ msgId: node.attrs.id, from: node.attrs.from, reason, ...extra }, 'could not decrypt msmsg');
            acked = true;
            await sendMessageAck(node, NACK_REASONS.MissingMessageSecret);
        };
        const decryptAndUpsert = async () => {
            if (!(encNode.content instanceof Uint8Array) || !metaNode?.attrs.target_id) {
                return nack('invalid-envelope');
            }
            let decoded;
            try {
                decoded = decodeMessageNode(node, authState.creds.me.id, authState.creds.me.lid || '');
            }
            catch (err) {
                return nack('undecodable-stanza', { err });
            }
            const { fullMessage: msg, author } = decoded;
            await messageMutex.mutex(msg.key.remoteJid ?? '__no-chat__', async () => {
                const result = await decryptMessageAddon({
                    key: msg.key,
                    bot: {
                        ciphertext: encNode.content,
                        author,
                        targetId: metaNode.attrs.target_id,
                        targetSenderJid: metaNode.attrs.target_sender_jid,
                        targetChatJid: metaNode.attrs.target_chat_jid,
                        editTargetId: botNode?.attrs.edit_target_id,
                        editType: botNode?.attrs.edit
                    }
                }, {
                    me: { id: authState.creds.me.id, lid: authState.creds.me.lid },
                    getParent: makeAddonParentLookup(getMessage),
                    getStoredParent: key => messageSecretStore.get(key),
                    lidMapping: signalRepository.lidMapping,
                    logger
                });
                if (!result.ok) {
                    return nack(result.reason, { targetKey: result.targetKey, err: result.error });
                }
                if (result.kind !== 'botMessage') {
                    return nack('not-bot-message');
                }
                msg.message = result.message;
                acked = true;
                await answerDecrypted(node, () => sendReceipt(msg.key.remoteJid, msg.key.participant, [msg.key.id], sendActiveReceipts ? undefined : 'inactive'));
                cleanMessage(msg, authState.creds.me.id, authState.creds.me.lid);
                await upsertMessage(msg, node.attrs.offline ? 'append' : 'notify');
            });
        };
        try {
            await decryptAndUpsert();
        }
        catch (error) {
            logger.error({ error, msgId: node.attrs.id }, 'error in handling msmsg');
            if (!acked && ws.isOpen) {
                await nack('unhandled-error').catch(ackErr => logger.error({ ackErr }, 'failed to ack msmsg after error'));
            }
        }
    };
    const handleMessage = async (node) => {
        const encNode = getBinaryNodeChild(node, 'enc');
        if (encNode?.attrs.type === 'msmsg') {
            return handleBotMessage(node, encNode);
        }
        let acked = false;
        try {
            const statusSessionMode = config.getStatusSessionMode?.() ?? 1;
            const { fullMessage: msg, category, author, decrypt, getRetryReason } = decryptMessageNode(node, authState.creds.me.id, authState.creds.me.lid || '', signalRepository, logger, statusSessionMode);
            learnUsernames(getMessageKeyUsernames(msg.key));
            const alt = msg.key.participantAlt || msg.key.remoteJidAlt;
            if (!!alt) {
                await lidMigrationLocks.withLock({ namespace: 'lid-migration', id: alt }, async () => {
                    const altServer = jidDecode(alt)?.server;
                    const primaryJid = msg.key.participant || msg.key.remoteJid;
                    if (altServer === 'lid') {
                        const existingPn = await signalRepository.lidMapping.getPNForLID(alt);
                        if (existingPn !== primaryJid) {
                            await signalRepository.lidMapping.storeLIDPNMappings([{ lid: alt, pn: primaryJid }]);
                            await signalRepository.migrateSession(primaryJid, alt);
                        }
                    }
                    else {
                        const existingLid = await signalRepository.lidMapping.getLIDForPN(alt);
                        if (existingLid !== primaryJid) {
                            await signalRepository.lidMapping.storeLIDPNMappings([{ lid: primaryJid, pn: alt }]);
                            await signalRepository.migrateSession(alt, primaryJid);
                        }
                    }
                });
            }
            const messageChatKey = msg.key?.remoteJid ?? '__no-chat__';
            await messageMutex.mutex(messageChatKey, async () => {
                await decrypt();
                if (msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT &&
                    msg.messageStubParameters?.[0] === UNSUPPORTED_STATUS_SESSION_ERROR_TEXT) {
                    logger.warn({ msgId: msg.key.id }, 'status session unsupported by configured repository');
                    acked = true;
                    return sendMessageAck(node, NACK_REASONS.UnrecognizedStanza);
                }
                if (msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT && msg.category !== 'peer') {
                    if (msg?.messageStubParameters?.[0] === MISSING_KEYS_ERROR_TEXT) {
                        acked = true;
                        return sendMessageAck(node, NACK_REASONS.ParsingError);
                    }
                    const unavailable = getBinaryNodeChild(node, 'unavailable')?.attrs;
                    const unavailableType = unavailable?.hosted === 'true' ? 'hosted' : unavailable?.type;
                    if (msg.messageStubParameters?.[0] === NO_MESSAGE_FOUND_ERROR_TEXT &&
                        (unavailableType === 'sender_drop' || unavailableType === 'hosted')) {
                        // "Restricted chat" keeps the message off linked devices, and the phone never answers a resend for it.
                        // WA Web shows a placeholder without asking, for these and for hosted accounts
                        // (ACP_UNAVAILABLE_FANOUT, HOSTED_UNAVAILABLE_FANOUT), so emit the stub with the reason.
                        msg.messageStubParameters = [NO_MESSAGE_FOUND_ERROR_TEXT, unavailableType];
                        acked = true;
                        await sendMessageAck(node);
                    }
                    else if (msg.messageStubParameters?.[0] === NO_MESSAGE_FOUND_ERROR_TEXT) {
                        // Message arrived without encryption (e.g. CTWA ads messages).
                        // Check if this is eligible for placeholder resend (matching WA Web filters).
                        if (isExcludedPlaceholderNode(node)) {
                            logger.debug({ msgId: msg.key.id, unavailableType }, 'skipping placeholder resend for excluded unavailable type');
                            acked = true;
                            return sendMessageAck(node);
                        }
                        if (isPlaceholderTooOld(msg.messageTimestamp)) {
                            const messageAge = unixTimestampSeconds() - toNumber(msg.messageTimestamp);
                            logger.debug({ msgId: msg.key.id, messageAge }, 'skipping placeholder resend for old message');
                            acked = true;
                            return sendMessageAck(node);
                        }
                        const cleanKey = {
                            remoteJid: msg.key.remoteJid,
                            fromMe: msg.key.fromMe,
                            id: msg.key.id,
                            participant: msg.key.participant
                        };
                        const msgData = {
                            key: msg.key,
                            messageTimestamp: msg.messageTimestamp,
                            pushName: msg.pushName,
                            participant: msg.participant,
                            verifiedBizName: msg.verifiedBizName,
                            statusKind: msg.statusKind
                        };
                        requestPlaceholderResend(cleanKey, msgData)
                            .then(requestId => {
                            if (requestId && requestId !== 'RESOLVED') {
                                logger.debug({ msgId: msg.key.id, requestId }, 'requested placeholder resend for unavailable message');
                                ev.emit('messages.update', [
                                    {
                                        key: msg.key,
                                        update: { messageStubParameters: [NO_MESSAGE_FOUND_ERROR_TEXT, requestId] }
                                    }
                                ]);
                            }
                        })
                            .catch(err => {
                            logger.warn({ err, msgId: msg.key.id }, 'failed to request placeholder resend for unavailable message');
                        });
                        acked = true;
                        await sendMessageAck(node);
                    }
                    else {
                        if (msg.statusKind === 'personal' || msg.statusKind === 'group' || msg.isGroupStatus) {
                            const messageAge = unixTimestampSeconds() - toNumber(msg.messageTimestamp);
                            if (messageAge > STATUS_EXPIRY_SECONDS) {
                                logger.debug({ msgId: msg.key.id, messageAge, remoteJid: msg.key.remoteJid }, 'skipping retry for expired status message');
                                acked = true;
                                return sendMessageAck(node);
                            }
                        }
                        logger.debug('[handleMessage] Attempting retry request for failed decryption');
                        const retrySent = await attemptRetryRequest(node, statusSessionMode, msg.statusKind, getRetryReason());
                        acked = true;
                        if (retrySent === false && ws.isOpen) {
                            await sendMessageAck(node, NACK_REASONS.UnhandledError);
                        }
                    }
                }
                else {
                    groupRetries.get(messageChatKey)?.pending.delete(retryKey(node));
                    if (msg.key.id && category !== 'peer') {
                        messageRetryManager?.cancelPendingPhoneRequest(msg.key.id);
                        if (pendingPlaceholderResends.has(msg.key.id)) {
                            // the message is here, so its delivery never waits for the cache store
                            cancelPlaceholderResend(msg.key.id);
                        }
                    }
                    const isNewsletter = isJidNewsletter(msg.key.remoteJid);
                    if (!isNewsletter) {
                        let type = undefined;
                        let participant = msg.key.participant;
                        if (category === 'peer') {
                            type = 'peer_msg';
                        }
                        else if (msg.key.fromMe) {
                            type = 'sender';
                            // WA Web (WAWebSendDeliveryReceiptJob): 1:1 sender receipts go to the sending device (author),
                            // with the chat peer as `recipient`
                            const remoteJid = msg.key.remoteJid ?? undefined;
                            if (isPnUser(remoteJid) ||
                                isLidUser(remoteJid) ||
                                isHostedPnUser(remoteJid) ||
                                isHostedLidUser(remoteJid)) {
                                participant = author;
                            }
                        }
                        else if (!sendActiveReceipts) {
                            type = 'inactive';
                        }
                        acked = true;
                        await answerDecrypted(node, () => sendReceipt(msg.key.remoteJid, participant, [msg.key.id], type, 
                        // WAWebDeliveryReceiptClassUtils: personal and channel statuses, and group statuses flagged
                        // on the stanza; a wrapped post in a plain <message> gets no class
                        msg.statusKind === 'personal' || msg.statusKind === 'channel' || isGroupStatusStanza(node)
                            ? 'status'
                            : undefined));
                        // send ack for history message
                        const isAnyHistoryMsg = getHistoryMsg(msg.message);
                        if (isAnyHistoryMsg) {
                            const jid = jidNormalizedUser(msg.key.remoteJid);
                            // TODO: investigate
                            await sendReceipt(jid, undefined, [msg.key.id], 'hist_sync').catch(error => logger.error({ error, msgId: msg.key.id }, 'failed to send history sync receipt'));
                        }
                    }
                    else {
                        acked = true;
                        await sendMessageAck(node);
                        logger.debug({ key: msg.key }, 'processed newsletter message without receipts');
                    }
                }
                if (msg.message?.conditionalRevealMessage) {
                    await preProcessScheduledMessage(node, msg);
                }
                else if (msg.message?.protocolMessage?.type === proto.Message.ProtocolMessage.Type.MESSAGE_UNSCHEDULE) {
                    // the message will not be revealed; processMessage removes it like a revoke
                    const revealKeyId = parseScheduledMessageMeta(node)?.revealKeyId;
                    if (revealKeyId) {
                        await scheduledMessageLocks.mutex(revealKeyId, async () => {
                            const pendingKey = pendingScheduledMessageCacheKey(revealKeyId);
                            if (await scheduledMessageCache.get(pendingKey)) {
                                await scheduledMessageCache.del(pendingKey);
                            }
                            else {
                                // a reveal may have claimed it already; it checks this mark before it emits
                                await scheduledMessageCache.set(cancelledScheduledMessageCacheKey(revealKeyId), true);
                            }
                        });
                    }
                }
                cleanMessage(msg, authState.creds.me.id, authState.creds.me.lid);
                await upsertMessage(msg, node.attrs.offline ? 'append' : 'notify');
                maybeAutoImportGroupHistory(msg);
            });
        }
        catch (error) {
            logger.error({ error, node: binaryNodeToString(node) }, 'error in handling message');
            if (!acked && ws.isOpen) {
                await sendMessageAck(node, NACK_REASONS.UnhandledError).catch(ackErr => logger.error({ ackErr }, 'failed to ack message after error'));
            }
        }
    };
    const handleCall = async (node) => {
        const handlerAck = callHandlerAcks.has(node) ? callHandlerAcks.get(node) : runCallStanzaHandler(node);
        callHandlerAcks.delete(node);
        try {
            const { attrs } = node;
            const [infoChild] = getAllBinaryNodeChildren(node);
            if (!infoChild) {
                throw new Boom('Missing call info in call node');
            }
            const status = getCallStatusFromNode(infoChild);
            const callId = infoChild.attrs['call-id'];
            const from = infoChild.attrs.from || infoChild.attrs['call-creator'];
            const creator = infoChild.attrs['call-creator'] || from;
            const creatorLidUser = isLidUser(creator) || isHostedLidUser(creator) ? jidDecode(creator)?.user : undefined;
            const call = {
                chatId: attrs.from,
                from,
                callerPn: infoChild.attrs['caller_pn'],
                id: callId,
                date: attrs.t === undefined ? new Date() : new Date(+attrs.t * 1000),
                offline: !!attrs.offline,
                status
            };
            if (status === 'relaylatency') {
                const latencyValue = infoChild.attrs.latency || infoChild.attrs['latency_ms'] || infoChild.attrs['latency-ms'];
                const latencyMs = latencyValue ? Number(latencyValue) : undefined;
                if (Number.isFinite(latencyMs)) {
                    call.latencyMs = latencyMs;
                }
            }
            await callLocks.withLock({ namespace: 'call', id: callId }, async () => {
                if (status === 'offer') {
                    call.isVideo = !!getBinaryNodeChild(infoChild, 'video');
                    call.isGroup = infoChild.attrs.type === 'group' || !!infoChild.attrs['group-jid'];
                    call.groupJid = infoChild.attrs['group-jid'];
                    await callOfferCache.set(call.id, call);
                }
                else {
                    const existingCall = await callOfferCache.get(call.id);
                    if (existingCall) {
                        call.isVideo = existingCall.isVideo;
                        call.isGroup = existingCall.isGroup;
                        call.callerPn = call.callerPn || existingCall.callerPn;
                        if (existingCall.groupJid) {
                            call.groupJid = existingCall.groupJid;
                        }
                    }
                    if (!call.callerPn && creatorLidUser) {
                        const pn = await signalRepository.lidMapping.getPNForLID(`${creatorLidUser}@lid`).catch(err => {
                            logger.debug({ err }, 'failed to resolve call caller PN from LID');
                            return null;
                        });
                        if (pn) {
                            call.callerPn = jidNormalizedUser(pn);
                        }
                    }
                }
                if (status === 'reject' || status === 'accept' || status === 'terminate') {
                    await callOfferCache.del(call.id);
                }
                ev.emit('call', [call]);
            });
        }
        catch (error) {
            logger.error({ error, node: binaryNodeToString(node) }, 'error in handling call');
        }
        finally {
            if (!handlerAck || !(await handlerAck)) {
                await sendMessageAck(node).catch(ackErr => logger.error({ ackErr }, 'failed to ack call'));
            }
        }
    };
    const handleMessageAck = async (ack) => {
        const { attrs } = ack;
        const { from, id, server_id: serverId } = attrs;
        const isNewsletter = isJidNewsletter(from);
        const ackKey = from && id ? messageAckKey(from, id) : undefined;
        const pending = ackKey ? pendingMessageAcks.get(ackKey) : undefined;
        const mutation = isNewsletter && (attrs.edit === '3' || attrs.edit === '7' || attrs.edit === '8');
        if ((isNewsletter ? !mutation : !attrs.edit) || pending?.mutation) {
            pending?.finish(ack);
        }
        if (mutation || pending?.mutation) {
            return;
        }
        const key = { remoteJid: from, fromMe: true, id };
        if (attrs.error) {
            const isReachoutTimelocked = attrs.error === String(NACK_REASONS.SenderReachoutTimelocked);
            if (attrs.error === SERVER_ERROR_CODES.MessageAccountRestriction) {
                logger.warn({ msgId: attrs.id, from: attrs.from }, 'error 463: account restricted or missing tctoken for contact');
                const ackFrom = attrs.from;
                if (ackFrom && !inFlight463Recoveries.has(ackFrom)) {
                    inFlight463Recoveries.add(ackFrom);
                    void (async () => {
                        try {
                            const getPNForLID = signalRepository.lidMapping.getPNForLID.bind(signalRepository.lidMapping);
                            const tcStorageJid = await resolveTcTokenJid(ackFrom, getLIDForPN);
                            const issueJid = await resolveIssuanceJid(ackFrom, sock.serverProps.lidTrustedTokenIssueToLid, getLIDForPN, getPNForLID);
                            const result = await issuePrivacyTokens([issueJid], unixTimestampSeconds());
                            await storeTcTokensFromIqResult({
                                result,
                                fallbackJid: tcStorageJid,
                                keys: authState.keys,
                                getLIDForPN,
                                onNewJidStored: trackTcTokenJid
                            });
                            logger.debug({ from: ackFrom }, 'completed 463 token recovery issuance');
                        }
                        catch (err) {
                            logger.debug({ from: ackFrom, err: err?.message }, 'failed 463 token recovery issuance');
                        }
                        finally {
                            inFlight463Recoveries.delete(ackFrom);
                        }
                    })();
                }
            }
            else if (attrs.error === SERVER_ERROR_CODES.SmaxInvalid) {
                logger.warn({ msgId: attrs.id, from: attrs.from }, 'smax-invalid (479): stanza rejected by server — likely stale device session or malformed addressing');
            }
            else if (isReachoutTimelocked) {
                await fetchAccountReachoutTimelock().catch(err => logger.warn({ err }, 'failed to fetch reachout timelock'));
                logger.warn({ attrs }, 'received error in ack');
            }
            else {
                logger.warn({ attrs }, 'received error in ack');
            }
            ev.emit('messages.update', [
                {
                    key,
                    update: {
                        status: WAMessageStatus.ERROR,
                        messageStubParameters: isReachoutTimelocked ? [attrs.error, ACCOUNT_RESTRICTED_TEXT] : [attrs.error]
                    }
                }
            ]);
        }
        else if (isNewsletter && ackKey && serverId) {
            newsletterServerIds.set(ackKey, serverId);
            ev.emit('messages.update', [
                {
                    key,
                    update: { key: { ...key, server_id: serverId }, status: WAMessageStatus.SERVER_ACK }
                }
            ]);
        }
    };
    const processNodeWithBuffer = async (node, identifier, exec) => {
        ev.buffer();
        await execTask();
        ev.flush();
        function execTask() {
            return exec(node, false).catch(err => onUnexpectedError(err, identifier));
        }
    };
    const handleStatus = async (node) => {
        const from = node.attrs.from;
        if (!from || (!isJidStatusBroadcast(from) && !isJidGroup(from) && !isJidNewsletter(from))) {
            await sendMessageAck(node, NACK_REASONS.ParsingError);
            return;
        }
        await handleMessage(node);
    };
    const offlineNodeProcessor = makeOfflineNodeProcessor(new Map([
        ['message', handleMessage],
        ['status', handleStatus],
        ['call', handleCall],
        ['receipt', handleReceipt],
        ['notification', handleNotification]
    ]), {
        isWsOpen: () => ws.isOpen,
        onUnexpectedError,
        yieldToEventLoop: () => new Promise(resolve => setImmediate(resolve))
    });
    const processNode = async (type, node, identifier, exec) => {
        const from = node.attrs.from;
        let ignoreJid = from;
        if ((type === 'receipt' || type === 'message') && from) {
            const attrs = node.attrs;
            const senderJid = type === 'receipt' ? attrs.participant || from : from;
            const isLid = isLidUser(senderJid) || isHostedLidUser(senderJid);
            const isNodeFromMe = areJidsSameUser(senderJid, isLid ? authState.creds.me?.lid : authState.creds.me?.id);
            if (type === 'receipt') {
                ignoreJid = !isNodeFromMe || isJidGroup(from) ? from : attrs.recipient;
            }
            else if (isNodeFromMe) {
                if (attrs.category === 'peer') {
                    ignoreJid = undefined;
                }
                else if (attrs.recipient && !isJidMetaAI(attrs.recipient)) {
                    ignoreJid = attrs.recipient;
                }
            }
        }
        if (ignoreJid && ignoreJid !== S_WHATSAPP_NET && shouldIgnoreJid(ignoreJid)) {
            await sendMessageAck(node, type === 'message' ? NACK_REASONS.UnhandledError : undefined);
            return;
        }
        if (type === 'call') {
            callHandlerAcks.set(node, runCallStanzaHandler(node));
        }
        const isOffline = !!node.attrs.offline;
        if (isOffline) {
            offlineNodeProcessor.enqueue(type, node);
        }
        else {
            await processNodeWithBuffer(node, identifier, exec);
        }
    };
    ws.on('CB:message', async (node) => {
        await processNode('message', node, 'processing message', handleMessage);
    });
    ws.on('CB:call', async (node) => {
        await processNode('call', node, 'handling call', handleCall);
    });
    ws.on('CB:receipt', async (node) => {
        await processNode('receipt', node, 'handling receipt', handleReceipt);
    });
    ws.on('CB:status', async (node) => {
        await processNode('status', node, 'processing status', handleStatus);
    });
    ws.on('CB:notification', async (node) => {
        await processNode('notification', node, 'handling notification', handleNotification);
    });
    ws.on('CB:ack,class:message', (node) => {
        handleMessageAck(node).catch(error => onUnexpectedError(error, 'handling message ack'));
    });
    ev.on('call', async ([call]) => {
        if (!call) {
            return;
        }
        if (call.status === 'timeout' || (call.status === 'offer' && call.isGroup)) {
            const msg = {
                key: {
                    remoteJid: call.chatId,
                    id: call.id,
                    fromMe: false
                },
                messageTimestamp: unixTimestampSeconds(call.date)
            };
            if (call.status === 'timeout') {
                if (call.isGroup) {
                    msg.messageStubType = call.isVideo
                        ? WAMessageStubType.CALL_MISSED_GROUP_VIDEO
                        : WAMessageStubType.CALL_MISSED_GROUP_VOICE;
                }
                else {
                    msg.messageStubType = call.isVideo ? WAMessageStubType.CALL_MISSED_VIDEO : WAMessageStubType.CALL_MISSED_VOICE;
                }
            }
            else {
                msg.message = { call: { callKey: Buffer.from(call.id) } };
            }
            const protoMsg = proto.WebMessageInfo.fromObject(msg);
            await upsertMessage(protoMsg, call.offline ? 'append' : 'notify');
        }
    });
    let lastTcTokenPruneTs = 0;
    const inFlight463Recoveries = new Set();
    ev.on('connection.update', ({ isOnline, connection }) => {
        if (typeof isOnline !== 'undefined') {
            sendActiveReceipts = isOnline;
            logger.trace(`sendActiveReceipts set to "${sendActiveReceipts}"`);
        }
        if (connection === 'close' && tcTokenIndexTimer) {
            clearTimeout(tcTokenIndexTimer);
            tcTokenIndexTimer = undefined;
            try {
                void Promise.resolve(flushTcTokenIndex()).catch(() => { });
            }
            catch {
            }
        }
        if (isOnline) {
            const now = Date.now();
            const DAY_MS = 24 * 60 * 60 * 1000;
            if (now - lastTcTokenPruneTs >= DAY_MS) {
                lastTcTokenPruneTs = now;
                void pruneExpiredTcTokens();
            }
        }
    });
    registerSocketEndHandler(() => {
        clearGroupRetryDelays();
        newsletterServerIds.clear();
        // a cache passed in by the caller can outlive this socket, so don't leave entries that block later requests
        for (const msgId of [...pendingPlaceholderResends.keys()]) {
            cancelPlaceholderResend(msgId);
        }
        if (!config.msgRetryCounterCache && msgRetryCache.close) {
            msgRetryCache.close();
        }
        if (!config.callOfferCache && callOfferCache.close) {
            callOfferCache.close();
        }
        if (!config.scheduledMessageCache && scheduledMessageCache.close) {
            scheduledMessageCache.close();
        }
        identityAssertDebounce.close();
    });
    registerConnectionEndHandler(() => {
        clearGroupRetryDelays();
        sendActiveReceipts = false;
    });
    async function pruneExpiredTcTokens() {
        try {
            await tcTokenIndexLoaded;
            const persisted = await readTcTokenIndex(authState.keys);
            const allJids = new Set(tcTokenKnownJids);
            for (const jid of persisted)
                allJids.add(jid);
            if (!allJids.size)
                return;
            const jids = [...allJids];
            const allTokens = await authState.keys.get('tctoken', jids);
            const writes = {};
            const survivors = new Set();
            let mutated = 0;
            for (const jid of jids) {
                const entry = allTokens[jid];
                if (!entry) {
                    mutated++;
                    continue;
                }
                const hasPeerToken = !!entry.token?.length;
                const peerTokenExpired = hasPeerToken && isTcTokenExpired(entry.timestamp);
                const hasSenderTs = entry.senderTimestamp !== undefined;
                const senderTsExpired = hasSenderTs && isTcTokenExpired(entry.senderTimestamp);
                const keepPeerToken = hasPeerToken && !peerTokenExpired;
                const keepSenderTs = hasSenderTs && !senderTsExpired;
                if (!keepPeerToken && !keepSenderTs) {
                    writes[jid] = null;
                    mutated++;
                }
                else if (peerTokenExpired && keepSenderTs) {
                    writes[jid] = { token: Buffer.alloc(0), senderTimestamp: entry.senderTimestamp };
                    survivors.add(jid);
                    mutated++;
                }
                else {
                    survivors.add(jid);
                }
            }
            if (mutated === 0)
                return;
            await authState.keys.set({
                tctoken: {
                    ...writes,
                    [TC_TOKEN_INDEX_KEY]: {
                        token: Buffer.from(JSON.stringify([...survivors]))
                    }
                }
            });
            tcTokenKnownJids.clear();
            for (const jid of survivors)
                tcTokenKnownJids.add(jid);
            logger.debug({ mutated, remaining: survivors.size }, 'pruned expired tctokens');
        }
        catch (err) {
            logger.warn({ err: err?.message }, 'failed to prune expired tctokens');
        }
    }
    return {
        ...sock,
        sendMessageAck,
        sendRetryRequest,
        rejectCall,
        setCallStanzaHandler,
        fetchMessageHistory,
        requestPlaceholderResend,
        importGroupHistoryBundle,
        messageRetryManager
    };
};
