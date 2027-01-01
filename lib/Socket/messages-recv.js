import { Boom, isBoom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { proto } from 'protococktail';
import { DEFAULT_CACHE_TTLS, DEFAULT_CONNECTION_CONFIG, INITIAL_PREKEY_COUNT, KEY_BUNDLE_TYPE, PLACEHOLDER_MAX_AGE_SECONDS, STATUS_EXPIRY_SECONDS } from '../Defaults/index.js';
import { lookUpSession, onSessionWrite } from '../Signal/libsignal.js';
import { DisconnectReason, ReachoutTimelockEnforcementType, WAMessageStatus, WAMessageStubType } from '../Types/index.js';
import { ACCOUNT_RESTRICTED_TEXT, aesDecryptCTR, aesEncryptGCM, cleanMessage, Curve, decodeMediaRetryNode, decodeMessageNode, decryptMessageAddon, decryptMessageNode, delay, derivePairingCodeKey, encodeBigEndian, encodeSignedDeviceIdentity, extractAddressingContext, extractE2ESessionFromRetryReceipt, generateMessageIDV2, getCallStatusFromNode, getChatId, getGroupMetadataUsernames, getHistoryMsg, getMessageKeyUsernames, getNextPreKeys, getStatusFromReceiptType, getStatusSessionScope, handleIdentityChange, hkdf, isGroupStatusStanza, makeAddonParentLookup, MISSING_KEYS_ERROR_TEXT, NACK_REASONS, NO_MESSAGE_FOUND_ERROR_TEXT, normalizeMessageContent, parseAndInjectE2ESessions, parseSharableEventNotification, promiseTimeout, runDetached, SERVER_ERROR_CODES, toNumber, unixTimestampSeconds, UNSUPPORTED_STATUS_SESSION_ERROR_TEXT, xmppPreKey, xmppSignedPreKey } from '../Utils/index.js';
import { makeAddressChangeFilter, parseAccountNotices, parseDisappearingMode, parseNumberChange, withDisappearingMode } from '../Utils/account-notifications.js';
import { makeNonAdminMessageCheck } from '../Utils/admin-only-groups.js';
import { afterTransaction, captureContext } from '../Utils/async-context.js';
import { isBotJid } from '../Utils/bot-message.js';
import { OnDemandLRU } from '../Utils/bounded-lru.js';
import { ChatOrder, getChatKey } from '../Utils/chat-order.js';
import { communityOwnerUpdate } from '../Utils/community.js';
import { describeError } from '../Utils/describe-error.js';
import { getFirstSync } from '../Utils/first-sync-settings.js';
import { flushEvents } from '../Utils/flush-events.js';
import { downloadGroupHistoryBundle, GROUP_HISTORY_BUNDLE_TIME_LIMIT_SECONDS, isGroupHistoryReceiver, processGroupHistoryBundle } from '../Utils/group-history.js';
import { inboundMigrations, InboundReceiver, stopIfLeft } from '../Utils/inbound-decryption.js';
import { getBizNodeForMessage } from '../Utils/interactive-messages.js';
import { askForKeys } from '../Utils/key-requests.js';
import { LiveMap } from '../Utils/live-map.js';
import { makeLockManager } from '../Utils/lock-manager.js';
import { makeKeyedMutex } from '../Utils/make-mutex.js';
import { nextTurn } from '../Utils/map-yielding.js';
import { makeOfflineNodeProcessor } from '../Utils/offline-node-processor.js';
import { PendingHistory } from '../Utils/pending-history.js';
import { addPlaceholderRequest, getPlaceholderCacheKey } from '../Utils/placeholder-requests.js';
import { preKeyAllocation } from '../Utils/pre-key-manager.js';
import { getPreKeyUploadWait } from '../Utils/prekey-digest.js';
import { cancelledScheduledMessageCacheKey, decodeScheduledMessageRevealKey, decryptConditionalRevealMessage, orphanRevealKeyCacheKey, parseScheduledMessageMeta, pendingScheduledMessageCacheKey, sentScheduledMessageCacheKey } from '../Utils/scheduled-messages.js';
import { buildAckStanza } from '../Utils/stanza-ack.js';
import { canDeleteTcToken, commitTcTokenWithIndex, isTcTokenExpired, readTcTokenIndex, resolveIssuanceJid, resolveTcTokenJid, storeTcTokensFromIqResult, TC_TOKEN_INDEX_KEY } from '../Utils/tc-token-utils.js';
import { TtlCache } from '../Utils/ttl-cache.js';
import { isSessionUnusable } from '../Utils/unusable-session.js';
import { areJidsSameUser, getAllBinaryNodeChildren, getBinaryNodeChild, getBinaryNodeChildBuffer, getBinaryNodeChildren, getBinaryNodeChildString, getBinaryNodeChildUInt, isHostedLidUser, isHostedPnUser, isJidBroadcast, isJidGroup, isJidMetaAI, isJidNewsletter, isJidStatusBroadcast, isLidUser, isPnUser, jidDecode, jidEncode, jidNormalizedUser, S_WHATSAPP_NET, transferDevice } from '../WABinary/index.js';
import { contactHash, deviceCacheKey, matchesDeviceRoster } from './device-cache.js';
import { addLIDMapping, collectGroupMetadataLidMappings, extractGroupMetadata, getParticipantUsernames, isLidJid, isPnJid } from './groups.js';
import { makeMessagesSocket, messageAckKey, rememberGroupStatusId } from './messages-send.js';
import { aggregateReceipts, receiptTimestampField } from './receipt.js';
import { copyForPatch } from './send-overrides.js';
const ENFORCEMENT_TYPE_VALUES = new Set(Object.values(ReachoutTimelockEnforcementType));
function isValidEnforcementType(value) {
    return typeof value === 'string' && ENFORCEMENT_TYPE_VALUES.has(value);
}
const MAX_PASSKEY_REQUEST_OPTIONS_BYTES = 4096;
const DBSC_REGISTRATION_BYTES = 32;
function validatePasskeyPrologueRequest(node) {
    if (node.attrs.from !== S_WHATSAPP_NET && node.attrs.from !== 's.whatsapp.net') {
        return 'invalid sender';
    }
    if (node.content !== undefined && !Array.isArray(node.content)) {
        return 'expected child elements';
    }
    const optionsNodes = getBinaryNodeChildren(node, 'passkey_request_options');
    if (optionsNodes.length > 1) {
        return 'multiple passkey_request_options children';
    }
    const optionsNode = optionsNodes[0];
    if (optionsNode) {
        const { content } = optionsNode;
        if (!(content instanceof Uint8Array) || content.length < 1 || content.length > MAX_PASSKEY_REQUEST_OPTIONS_BYTES) {
            return 'invalid passkey_request_options';
        }
    }
    const dbscNodes = getBinaryNodeChildren(node, 'dbsc_registration');
    if (dbscNodes.length > 1) {
        return 'multiple dbsc_registration children';
    }
    const dbscNode = dbscNodes[0];
    if (dbscNode) {
        const { content } = dbscNode;
        if (!(content instanceof Uint8Array) || content.length !== DBSC_REGISTRATION_BYTES) {
            return 'invalid dbsc_registration';
        }
    }
    return undefined;
}
function isSessionPaired(creds) {
    return Boolean(creds.account || creds.signalIdentities?.length || (creds.me && !creds.pairingCode));
}
const placeholderResendsByCache = new WeakMap();
const getPlaceholderResends = (cache) => {
    let resends = cache && placeholderResendsByCache.get(cache);
    if (!resends) {
        resends = { locks: makeLockManager(), owners: new LiveMap() };
        if (cache)
            placeholderResendsByCache.set(cache, resends);
    }
    return resends;
};
const MAX_WIRE_RETRY_COUNT = 5;
const MAX_OFFLINE_END_WAIT_MS = 20000;
const MAX_INDEX_SAVE_WAIT_MS = 30000;
const EXCLUDED_PLACEHOLDER_UNAVAILABLE_TYPES = new Set([
    'sender_drop',
    'acp_unavailable_fanout',
    'bot_unavailable_fanout',
    'hosted',
    'hosted_unavailable_fanout',
    'view_once_unavailable_fanout',
    'view_once'
]);
const getExcludedUnavailableType = (node) => {
    const unavailableNode = getBinaryNodeChild(node, 'unavailable');
    if (!unavailableNode)
        return undefined;
    const unavailableType = unavailableNode.attrs?.type;
    if (unavailableType && EXCLUDED_PLACEHOLDER_UNAVAILABLE_TYPES.has(unavailableType)) {
        return unavailableType;
    }
    if (unavailableNode.attrs?.hosted === 'true') {
        return 'hosted';
    }
    if (getBinaryNodeChild(node, 'bot')) {
        return 'bot_unavailable_fanout';
    }
    return undefined;
};
const isExcludedPlaceholderNode = (node) => !!getExcludedUnavailableType(node);
const isLeftToServer = async (config, chat, arrival) => {
    if (isJidNewsletter(chat ?? undefined))
        return false;
    return config.autoConnect !== false || (await arrival.isSentAgain) !== false;
};
const REPLACEMENT_KEYS_TIMEOUT_MS = 5000;
const assertWsOpen = (ws) => {
    if (!ws.isOpen)
        throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
};
const normalizeRetryChatJid = (jid) => {
    if (isHostedLidUser(jid)) {
        const user = jidDecode(jid)?.user;
        return user ? jidEncode(user, 'lid') : jid;
    }
    if (isHostedPnUser(jid)) {
        const user = jidDecode(jid)?.user;
        return user ? jidEncode(user, 's.whatsapp.net') : jid;
    }
    if (isPnUser(jid) || isLidUser(jid)) {
        return jidNormalizedUser(jid);
    }
    return jid;
};
export const makeMessagesRecvSocket = (config) => {
    const { logger, retryRequestDelayMs, maxMsgRetryCount, getMessage, shouldIgnoreJid, enableAutoSessionRecreation } = config;
    const hasMessagePatch = config.patchMessageBeforeSending !== DEFAULT_CONNECTION_CONFIG.patchMessageBeforeSending;
    const pendingMessageAcks = new Map();
    const newsletterServerIds = new OnDemandLRU(1024);
    const sentMessageRecipients = new OnDemandLRU(1024);
    const sentToMissedDevices = new OnDemandLRU(1024);
    const migratedSenders = new OnDemandLRU(4096);
    let sessionWriteEpoch = 0;
    let sessionMoveCount = 0;
    const messagesSocket = makeMessagesSocket(config, pendingMessageAcks, newsletterServerIds, sentMessageRecipients, sentToMissedDevices);
    const { assertLoggedIn, deviceLookups } = messagesSocket;
    delete messagesSocket.assertLoggedIn;
    delete messagesSocket.deviceLookups;
    const sock = messagesSocket;
    const { userDevicesCache, devicesMutex, ev, authState, ws, messageMutex, notificationMutex, receiptMutex, signalRepository, query, upsertInboundMessage, learnUsernames, learnLIDMappings, getUsername, fetchDefaultDisappearingMode, applySyncedOwnUsername, resyncAppState, onUnexpectedError, assertSessions, sendNode, relayMessage, forgetGroupSenderKey, groupSenderKeys, sendReceipt, uploadPreKeys, sendPeerDataOperationMessage, messageRetryManager, registerSocketEndHandler, registerConnectionEndHandler, issuePrivacyTokens, fetchAccountReachoutTimelock, groupMetadata, placeholderResendCache, scheduledMessageCache, messageSecretStore, getMediaHost, serverProps, generateMessageTag } = sock;
    const isBlockedNonAdminMessage = makeNonAdminMessageCheck(config, signalRepository.lidMapping, logger);
    const hasSessionWriteHook = onSessionWrite(signalRepository, id => {
        sessionWriteEpoch++;
        const [, user, device] = /^([^._]+)(?:_\d+)?\.(\d+)/.exec(id) ?? [];
        migratedSenders.delete(`${user}:${device}`);
    });
    const importedGroupHistoryBundles = new OnDemandLRU(256);
    const fallbackBaseKeys = new OnDemandLRU(1024, {
        ttl: 15 * 60 * 1000,
        ttlAutopurge: true
    });
    const firstRetryReplacements = new OnDemandLRU(10000, {
        ttl: 60 * 60 * 1000,
        ttlAutopurge: true
    });
    const saveRetryBaseKey = (addr, id, baseKey) => {
        if (messageRetryManager) {
            messageRetryManager.saveBaseKey(addr, id, baseKey);
        }
        else {
            fallbackBaseKeys.set(`${addr}:${id}`, baseKey);
        }
    };
    const hasSameRetryBaseKey = (addr, id, baseKey) => {
        if (messageRetryManager) {
            return messageRetryManager.hasSameBaseKey(addr, id, baseKey);
        }
        const stored = fallbackBaseKeys.get(`${addr}:${id}`);
        if (stored?.length !== baseKey.length)
            return false;
        for (let i = 0; i < stored.length; i++) {
            if (stored[i] !== baseKey[i])
                return false;
        }
        return true;
    };
    const deleteRetryBaseKey = (addr, id) => {
        if (messageRetryManager) {
            messageRetryManager.deleteBaseKey(addr, id);
        }
        else {
            fallbackBaseKeys.delete(`${addr}:${id}`);
        }
    };
    const resolveCanonicalSessionId = async (jid) => {
        const canonical = isPnUser(jid) || isHostedPnUser(jid)
            ? (await signalRepository.lidMapping.getLIDForPN(jid, { useUSync: false }).catch(() => null)) || jid
            : jid;
        return signalRepository.jidToSignalProtocolAddress(canonical);
    };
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
        logger.info({ bundle: message.key.id, count: messages.length }, 'imported group history bundle');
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
    let lidMigrationLocks = makeLockManager();
    const chatOrder = new ChatOrder();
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
            logger.error({ err: describeError(err), msgId: node.attrs.id, child: getAllBinaryNodeChildren(node)[0]?.tag }, 'call stanza handler failed');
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
    const { locks: placeholderResendLocks, owners: placeholderOwners } = getPlaceholderResends(placeholderResendCache);
    const ownPlaceholderResendTimers = new Map();
    const pendingPlaceholderResends = new Map();
    const skippedPlaceholderResends = new OnDemandLRU(1024);
    const isConnectionClosed = (error) => isBoom(error, DisconnectReason.connectionClosed);
    const requestedPlaceholderResends = new OnDemandLRU(4096);
    const autoPlaceholderResendEnabled = config.enableAutoPlaceholderResend !== false;
    const getPlaceholderMaxAgeSeconds = () => {
        const days = serverProps?.placeholderMessageResendMaxDays;
        return typeof days === 'number' && Number.isFinite(days) && days >= 0
            ? days * 24 * 60 * 60
            : PLACEHOLDER_MAX_AGE_SECONDS;
    };
    const isPlaceholderTooOld = (timestamp, maxAgeSeconds = getPlaceholderMaxAgeSeconds()) => {
        const ts = toNumber(timestamp);
        return ts > 0 && unixTimestampSeconds() - ts > maxAgeSeconds;
    };
    const readRetryCount = async (key, msgId) => {
        try {
            return (await msgRetryCache.get(key)) ?? 0;
        }
        catch (error) {
            logger.warn({ error: describeError(error), msgId }, 'failed to read the retry count');
            return 0;
        }
    };
    const saveRetryCount = async (key, count, msgId) => {
        try {
            await msgRetryCache.set(key, count);
        }
        catch (error) {
            logger.warn({ error: describeError(error), msgId }, 'failed to save the retry count');
        }
    };
    const incrementRetryAndGet = async (msgId, participant, minCount) => {
        return retryLocks.withLock(retryLockRef(msgId, participant), async () => {
            const key = `${msgId}:${participant}`;
            const stored = await readRetryCount(key, msgId);
            const next = Math.max(stored, minCount) + 1;
            await saveRetryCount(key, next, msgId);
            return { next, isFirst: !stored };
        });
    };
    const getIncomingEncRetryCount = (node) => {
        let maxCount = 0;
        for (const enc of getBinaryNodeChildren(node, 'enc')) {
            const parsed = Number(enc.attrs.count);
            if (Number.isInteger(parsed) && parsed > maxCount) {
                maxCount = parsed;
            }
        }
        return maxCount;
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
    const tryRetry = async (node, connection, statusSessionMode, statusKind, retryReason, delayAfter = 0) => {
        try {
            if (!ws.isOpen || connection !== endedConnections) {
                logger.debug({ node }, 'Connection closed, skipping retry');
                return false;
            }
            const encNode = getBinaryNodeChild(node, 'enc');
            const sent = await sendRetryReceipt(node, connection, !encNode, statusSessionMode, statusKind, retryReason);
            if (delayAfter)
                await delay(delayAfter);
            return sent;
        }
        catch (err) {
            logger.error({ err: describeError(err) }, 'Failed to send retry');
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
                    await sendMessageAck(job[0]);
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
        new TtlCache({
            stdTTL: DEFAULT_CACHE_TTLS.MSG_RETRY
        });
    const callOfferCache = config.callOfferCache ||
        new TtlCache({
            stdTTL: DEFAULT_CACHE_TTLS.CALL_OFFER
        });
    const scheduledMessageLocks = makeKeyedMutex();
    const identityAssertDebounce = new TtlCache({ stdTTL: 5 });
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
    const fetchRecentConversations = async (conversationCount = 10, messagesPerConversation = 10) => {
        if (!(conversationCount > 0 && messagesPerConversation > 0)) {
            throw new Boom('Both counts must be greater than 0', { statusCode: 400 });
        }
        return sendPeerDataOperationMessage({
            recentConversationsOnDemandRequest: { conversationCount, messagesPerConversation },
            peerDataOperationRequestType: proto.Message.PeerDataOperationRequestType.RECENT_CONVERSATIONS_ON_DEMAND_REQUEST
        });
    };
    const deletePlaceholderEntry = async (msgId) => {
        try {
            await placeholderResendCache.del(msgId);
        }
        catch {
            await placeholderResendCache.del(msgId);
        }
    };
    const cancelPlaceholderResend = (msgId, token, timedOutKey) => {
        if (pendingPlaceholderResends.get(msgId) === token)
            pendingPlaceholderResends.delete(msgId);
        const armed = ownPlaceholderResendTimers.get(msgId);
        if (armed?.token === token) {
            clearTimeout(armed.timer);
            ownPlaceholderResendTimers.delete(msgId);
        }
        placeholderResendLocks
            .withLock({ namespace: 'placeholder-resend', id: msgId }, async () => {
            if (placeholderOwners.get(msgId) !== token)
                return;
            try {
                if (timedOutKey) {
                    if (!(await placeholderResendCache.get(msgId)))
                        return;
                    logger.debug({ messageKey: timedOutKey }, 'PDO message without response after 8 seconds. Phone possibly offline');
                }
                await deletePlaceholderEntry(msgId);
            }
            finally {
                placeholderOwners.delete(msgId);
            }
        })
            .catch(err => logger.warn({ err, msgId }, 'failed to clear placeholder resend cache'));
    };
    const requestPlaceholderResend = async (messageKey, msgData) => {
        if (!authState.creds.me?.id) {
            throw new Boom('Not authenticated');
        }
        if (!messageKey.id) {
            logger.warn({ fromMe: messageKey.fromMe, server: jidDecode(messageKey.remoteJid ?? undefined)?.server }, 'requestPlaceholderResend called with undefined message id');
            return;
        }
        const request = addPlaceholderRequest(placeholderResendCache, {
            participantAlt: msgData?.key?.participantAlt,
            remoteJidAlt: msgData?.key?.remoteJidAlt,
            ...messageKey
        });
        const resendId = request.cacheKey;
        const attemptToken = Symbol(resendId);
        const releaseAttempt = () => {
            if (pendingPlaceholderResends.get(resendId) === attemptToken) {
                pendingPlaceholderResends.delete(resendId);
            }
        };
        const markedEarly = !pendingPlaceholderResends.has(resendId);
        if (markedEarly) {
            pendingPlaceholderResends.set(resendId, attemptToken);
        }
        const alreadyHandled = await placeholderResendLocks
            .withLock({ namespace: 'placeholder-resend', id: resendId }, async () => {
            if (await placeholderResendCache.get(resendId)) {
                logger.debug({ messageKey }, 'already requested resend');
                return true;
            }
            if (openMessages.isDestroyed || (markedEarly && pendingPlaceholderResends.get(resendId) !== attemptToken)) {
                logger.debug({ messageKey }, 'message received while resend requested');
                return true;
            }
            const cachedMetadata = msgData?.key ? { ...msgData, key: { ...msgData.key } } : msgData;
            if (cachedMetadata?.key) {
                cleanMessage({ key: cachedMetadata.key }, authState.creds.me.id, authState.creds.me.lid || '');
            }
            pendingPlaceholderResends.set(resendId, attemptToken);
            await placeholderResendCache.set(resendId, cachedMetadata || true);
            placeholderOwners.set(resendId, attemptToken);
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
        const ownsAttempt = () => pendingPlaceholderResends.get(resendId) === attemptToken && placeholderOwners.get(resendId) === attemptToken;
        let shouldSend = false;
        try {
            await delay(2000);
            shouldSend = ownsAttempt() && !!(await placeholderResendCache.get(resendId)) && ownsAttempt();
        }
        catch (error) {
            cancelPlaceholderResend(resendId, attemptToken);
            throw error;
        }
        finally {
            releaseAttempt();
        }
        if (!shouldSend) {
            if (placeholderOwners.get(resendId) === attemptToken)
                cancelPlaceholderResend(resendId, attemptToken);
            logger.debug({ messageKey }, 'message received while resend requested');
            return 'RESOLVED';
        }
        const skipIfClosed = (error) => {
            if (isConnectionClosed(error)) {
                cancelPlaceholderResend(resendId, attemptToken);
                skippedPlaceholderResends.set(resendId, true);
            }
            throw error;
        };
        try {
            assertLoggedIn();
        }
        catch (error) {
            skipIfClosed(error);
        }
        const { remoteJid, fromMe, participant } = messageKey;
        const phoneKey = { remoteJid, fromMe, id: messageKey.id, participant };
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
        const timer = setTimeout(() => cancelPlaceholderResend(resendId, attemptToken, messageKey), 8000);
        clearTimeout(ownPlaceholderResendTimers.get(resendId)?.timer);
        ownPlaceholderResendTimers.set(resendId, { timer, token: attemptToken });
        request.requestId = generateMessageIDV2(authState.creds.me.id);
        const requestId = await sendPeerDataOperationMessage(pdoMessage, request.requestId).catch(skipIfClosed);
        requestedPlaceholderResends.set(resendId, true);
        return requestId;
    };
    const acceptNumberChange = makeAddressChangeFilter();
    const acceptLidChange = makeAddressChangeFilter();
    const handleMexNotification = async (node) => {
        const updateNode = getBinaryNodeChild(node, 'update');
        if (updateNode) {
            const opName = updateNode.attrs?.op_name;
            if (!opName) {
                logger.warn({ msgId: node.attrs.id, tag: node.tag, type: node.attrs.type }, 'mex notification missing op_name, fallback to legacy');
                await handleLegacyMexNewsletterNotification(node);
                return;
            }
            let mexResponse;
            try {
                mexResponse = JSON.parse(updateNode.content.toString());
            }
            catch (error) {
                logger.error({ err: describeError(error).name, msgId: node.attrs.id, opName, size: updateNode.content?.length }, 'failed to parse mex notification JSON');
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
                case 'NotificationCommunityOwnerUpdate': {
                    const update = communityOwnerUpdate(data);
                    if (update && !shouldIgnoreJid(update.id)) {
                        const { timestamp, ...metadata } = update;
                        ev.emit('groups.update', [
                            { ...metadata, ownerPn: undefined, ownerUsername: undefined, owner_country_code: undefined }
                        ]);
                        ev.emit('community.owner.update', {
                            id: update.id,
                            oldOwner: update.author,
                            newOwner: update.owner,
                            timestamp
                        });
                    }
                    break;
                }
                case 'NotificationGroupMemberLinkPropertyUpdate':
                case 'NotificationGroupPropertyUpdate':
                case 'NotificationGroupHiddenPropertyUpdate':
                case 'NotificationGroupSafetyCheckPropertyUpdate':
                case 'NotificationGroupMemberShareGroupHistoryModePropertyUpdate':
                    handleGroupPropertyNotification(opName, data);
                    break;
                case 'UsernameSetNotification':
                case 'UsernameDeleteNotification':
                case 'AccountSyncUsernameNotification':
                case 'UsernameUpdateNotification':
                    await handleUsernameNotification(opName, data, node.attrs.t);
                    break;
                case 'NotificationScheduledMessageReveal':
                    await handleScheduledMessageReveal(data);
                    break;
                case 'NotificationScheduledMessagePost':
                    await handleScheduledMessagePost(data);
                    break;
                case 'NotificationEventInvite':
                case 'NotificationEventUpdate':
                case 'NotificationEventRsvp':
                case 'NotificationEventDelete':
                case 'NotificationEventReminder':
                case 'NotificationEventInviteRemove':
                    handleSharableEventNotification(opName, data);
                    break;
                case 'LidChangeNotification':
                    handleLidChangeNotification(data, node.attrs.t);
                    break;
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
    const handleLidChangeNotification = (data, t) => {
        const payload = data.xwa2_notify_lid_change;
        const oldLid = jidNormalizedUser(payload?.old ?? undefined);
        const newLid = jidNormalizedUser(payload?.new ?? undefined);
        if (!isLidUser(oldLid) || !isLidUser(newLid) || oldLid === newLid) {
            logger.warn('ignoring a LID change without two different LIDs');
            return;
        }
        if (shouldIgnoreJid(oldLid) || shouldIgnoreJid(newLid))
            return;
        const markHandled = acceptLidChange(oldLid, newLid, Number(t) || undefined);
        if (!markHandled) {
            logger.debug({ oldLid, newLid, t }, 'ignoring a LID change that is a duplicate or older than the last one');
            return;
        }
        markHandled();
        ev.emit('contacts.lid-change', { oldLid, newLid });
    };
    const handleContactsNotification = async (node) => {
        const modify = getBinaryNodeChild(node, 'modify');
        if (modify) {
            const change = parseNumberChange(modify, node.attrs.t);
            if (!change) {
                logger.warn('ignoring a number change without two phone numbers');
                return;
            }
            const { oldJid, newJid, oldLid, newLid, timestamp } = change;
            if ([oldJid, newJid, oldLid, newLid].some(jid => jid && shouldIgnoreJid(jid)))
                return;
            const markHandled = acceptNumberChange(oldJid, newJid, timestamp, [oldLid, newLid]);
            if (!markHandled) {
                logger.debug({ oldJid, newJid, timestamp }, 'ignoring a number change that is a duplicate or older than the last one');
                return;
            }
            if (oldLid && newLid) {
                const pairs = [{ lid: newLid, pn: newJid }];
                if (oldLid !== newLid)
                    pairs.unshift({ lid: oldLid, pn: oldJid });
                const learn = () => learnLIDMappings(pairs);
                await learn()
                    .catch(learn)
                    .then(markHandled, err => logger.warn({ err: describeError(err) }, 'failed to store the LID mappings of a number change'));
            }
            else {
                markHandled();
            }
            ev.emit('contacts.number-change', change);
            return;
        }
        const updated = jidNormalizedUser(getBinaryNodeChild(node, 'update')?.attrs.jid);
        if (updated) {
            if (!shouldIgnoreJid(updated))
                ev.emit('contacts.update', [{ id: updated, imgUrl: 'changed' }]);
            return;
        }
        const sync = getBinaryNodeChild(node, 'sync');
        if (sync) {
            const after = Number(sync.attrs.after);
            ev.emit('contacts.sync-request', after > 0 ? { after } : {});
        }
    };
    const handleAccountSyncNotification = (child, timestamp) => {
        switch (child?.tag) {
            case 'disappearing_mode': {
                const mode = parseDisappearingMode(child);
                const accountSettings = mode && withDisappearingMode(authState.creds.accountSettings, mode);
                if (accountSettings) {
                    logger.info({ newDuration: mode.duration }, 'updated account disappearing mode');
                    ev.emit('creds.update', { accountSettings });
                }
                if (child.attrs.action === 'modify') {
                    runDetached(() => fetchDefaultDisappearingMode(), logger, { op: 'account_sync.disappearing_mode' });
                }
                break;
            }
            case 'blocklist': {
                const blocklists = getBinaryNodeChildren(child, 'item');
                let usernames;
                for (const { attrs } of blocklists) {
                    if (attrs.username)
                        (usernames ?? (usernames = [])).push({ id: attrs.jid, username: attrs.username });
                }
                if (usernames)
                    learnUsernames(usernames, timestamp);
                for (const { attrs } of blocklists) {
                    const blocklist = [attrs.jid];
                    const type = attrs.action === 'block' ? 'add' : 'remove';
                    ev.emit('blocklist.update', { blocklist, type });
                }
                break;
            }
            case 'notice':
            case 'tos': {
                const notices = parseAccountNotices(child);
                if (notices.length)
                    ev.emit('account.notice', notices);
                break;
            }
        }
    };
    const handleUsernameNotification = async (opName, data, timestamp) => {
        switch (opName) {
            case 'UsernameSetNotification': {
                const payload = data.xwa2_notify_username_on_change;
                learnUsernames([{ id: payload?.lid, username: payload?.username }], timestamp, true);
                break;
            }
            case 'UsernameDeleteNotification': {
                const payload = data.xwa2_notify_username_delete;
                learnUsernames([{ id: payload?.lid, username: null }], timestamp, true);
                break;
            }
            case 'AccountSyncUsernameNotification': {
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
                learnUsernames([{ id: payload.lid_jid, username }], timestamp, true);
                await applySyncedOwnUsername(username, timestamp);
                break;
            }
            default:
                logger.debug({ opName }, 'ignoring username notification');
        }
    };
    const preProcessScheduledMessage = async (node, msg) => {
        const scheduled = msg.message?.conditionalRevealMessage;
        const revealKeyId = scheduled?.revealKeyId;
        if (!scheduled || !revealKeyId || !scheduled.encIv?.length || !scheduled.encPayload?.length)
            return;
        try {
            await scheduledMessageLocks.mutex(revealKeyId, () => storeOrRevealScheduledMessage(node, msg, scheduled, revealKeyId));
        }
        catch (error) {
            logger.warn({ error: describeError(error), msgId: msg.key.id }, 'failed to process scheduled message');
        }
    };
    const storeOrRevealScheduledMessage = async (node, msg, scheduled, revealKeyId) => {
        const outerMessageSecret = msg.message?.messageContextInfo?.messageSecret;
        const meta = parseScheduledMessageMeta(node);
        const stanzaMeta = meta?.revealKeyId === revealKeyId ? meta : undefined;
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
                    logger.warn({ error: describeError(error), msgId: msg.key.id }, 'failed to decrypt scheduled message with an early reveal key');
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
    const revealScheduledMessage = async (revealKeyId, pending, revealKey, timestamp) => {
        let message;
        try {
            message = decryptConditionalRevealMessage({ encIv: Buffer.from(pending.encIv, 'base64'), encPayload: Buffer.from(pending.encPayload, 'base64') }, revealKey, pending.outerMessageSecret ? Buffer.from(pending.outerMessageSecret, 'base64') : undefined);
        }
        catch (error) {
            logger.warn({ error: describeError(error), msgId: pending.key.id }, 'failed to decrypt scheduled message');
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
        await messageMutex.mutex(getChatKey(pending.key.remoteJid), async () => {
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
    const handleScheduledMessageReveal = async (data) => {
        const payload = data.xwa2_notify_scheduled_message_reveal;
        const revealKeyId = typeof payload?.rkid === 'string' ? payload.rkid : undefined;
        const revealKey = typeof payload?.rk === 'string' ? decodeScheduledMessageRevealKey(payload.rk) : undefined;
        if (!revealKeyId || !revealKey) {
            logger.warn('scheduled message reveal notification missing rkid or a valid rk');
            return;
        }
        const notificationChat = typeof payload?.chat_jid === 'string' ? payload.chat_jid : undefined;
        const pending = await scheduledMessageLocks.mutex(revealKeyId, async () => {
            const pending = await scheduledMessageCache.get(pendingScheduledMessageCacheKey(revealKeyId));
            if (!pending) {
                await scheduledMessageCache.set(orphanRevealKeyCacheKey(revealKeyId), Buffer.from(revealKey).toString('base64'));
                return;
            }
            if (pending.revealKey)
                return;
            if (pending.key.fromMe || isIgnoredScheduledMessage(pending)) {
                await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
                return;
            }
            if (!(await isSameScheduledMessageChat(notificationChat, pending.key.remoteJid ?? undefined))) {
                logger.warn({ msgId: pending.key.id }, 'scheduled message reveal is for another chat, ignoring');
                return;
            }
            await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
            return pending;
        });
        if (!pending)
            return;
        await revealScheduledMessage(revealKeyId, pending, revealKey, toNumber(Number(payload?.st) || 0) || pending.scheduledTimestamp);
    };
    const handleScheduledMessagePost = async (data) => {
        const payload = data.xwa2_notify_scheduled_message_post;
        const revealKeyId = typeof payload?.rkid === 'string' ? payload.rkid : undefined;
        const status = typeof payload?.status === 'string' ? payload.status : undefined;
        if (!revealKeyId || !status) {
            logger.warn('scheduled message post notification missing rkid or status');
            return;
        }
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
            logger.warn({ msgId: pending.key.id, status }, 'scheduled message failed to post');
            ev.emit('messages.update', [{ key: pending.key, update: { status: WAMessageStatus.ERROR } }]);
            return;
        }
        if (!pending.revealKey)
            return;
        await revealScheduledMessage(revealKeyId, pending, Buffer.from(pending.revealKey, 'base64'), pending.scheduledTimestamp);
    };
    const isIgnoredScheduledMessage = (pending) => !!pending.key.remoteJid && shouldIgnoreJid(pending.key.remoteJid) === true;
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
    const handleSharableEventNotification = (opName, data) => {
        const notification = parseSharableEventNotification(opName, data);
        if (!notification) {
            logger.warn({ opName }, 'sharable event notification missing or invalid payload');
            return;
        }
        const { creatorLid, inviteeLid, removedLid, actorLid } = notification;
        const ignored = [creatorLid, inviteeLid, removedLid, actorLid].find(lid => lid && !areJidsSameUser(lid, authState.creds.me?.lid) && shouldIgnoreJid(lid));
        if (ignored) {
            logger.debug({ opName, ignored }, 'ignored sharable event notification');
            return;
        }
        ev.emit('event.notification', notification);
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
    const handleGroupPropertyNotification = (opName, data) => {
        const payload = data.xwa2_notify_group_on_prop_change;
        const id = typeof payload?.id === 'string' ? jidNormalizedUser(payload.id) : '';
        const props = payload?.properties;
        if (!isJidGroup(id) || shouldIgnoreJid(id) || !props || typeof props !== 'object')
            return;
        const update = { id };
        switch (opName) {
            case 'NotificationGroupPropertyUpdate':
                if (typeof props.allow_non_admin_sub_group_creation !== 'boolean')
                    return;
                update.allowNonAdminSubGroupCreation = props.allow_non_admin_sub_group_creation;
                break;
            case 'NotificationGroupHiddenPropertyUpdate':
                if (typeof props.hidden_group !== 'boolean')
                    return;
                update.hiddenGroup = props.hidden_group;
                break;
            case 'NotificationGroupSafetyCheckPropertyUpdate':
                if (typeof props.group_safety_check !== 'boolean')
                    return;
                update.groupSafetyCheck = props.group_safety_check;
                break;
            case 'NotificationGroupMemberLinkPropertyUpdate':
                if (props.member_link_mode !== 'ALL_MEMBER_LINK' && props.member_link_mode !== 'ADMIN_LINK')
                    return;
                update.memberLinkMode = props.member_link_mode === 'ALL_MEMBER_LINK' ? 'all_member_link' : 'admin_link';
                break;
            case 'NotificationGroupMemberShareGroupHistoryModePropertyUpdate': {
                const mode = props.member_share_group_history_mode;
                if (typeof mode !== 'string' || !mode)
                    return;
                update.memberShareGroupHistoryMode = mode === 'ALL_MEMBER_SHARE' ? 'all_member_share' : 'admin_share';
                break;
            }
            default:
                return;
        }
        const timestamp = Number(payload.update_time);
        if (Number.isFinite(timestamp) && timestamp > 0)
            update.propertyUpdateTime = Math.floor(timestamp / 1000);
        const author = payload.updated_by;
        if (typeof author?.id === 'string' && author.id)
            update.author = author.id;
        if (typeof author?.pn === 'string' && author.pn)
            update.authorPn = author.pn;
        ev.emit('groups.update', [update]);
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
            logger.warn({ msgId: node.attrs.id, tag: node.tag, type: node.attrs.type }, 'invalid mex newsletter notification');
            return;
        }
        let data;
        try {
            const payloadContent = payloadNode.content;
            if (Array.isArray(payloadContent)) {
                logger.warn({ msgId: node.attrs.id, tag: payloadNode.tag }, 'invalid mex newsletter notification payload format');
                return;
            }
            const contentBuf = typeof payloadContent === 'string' ? Buffer.from(payloadContent, 'binary') : Buffer.from(payloadContent);
            data = JSON.parse(contentBuf.toString());
        }
        catch (error) {
            const reason = describeError(error).message.replace(/".*"/s, '"…"');
            logger.error({ err: reason, msgId: node.attrs.id, tag: payloadNode.tag, size: payloadNode.content.length }, 'failed to parse mex newsletter notification');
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
            logger.warn({ msgId: node.attrs.id, operation }, 'invalid mex newsletter notification content');
            return;
        }
        logger.info({ operation, count: updates.length }, 'got mex newsletter notification');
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
                    await signalRepository.lidMapping.storeLIDPNMappings(mappings, { emit: false });
                }
                break;
            default:
                logger.info({ operation }, 'unhandled mex newsletter notification');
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
                            await upsertInboundMessage(fullMessage, 'append');
                            logger.debug('Processed plaintext newsletter message');
                        }
                        catch (error) {
                            logger.error({ error }, 'Failed to decode plaintext newsletter message');
                        }
                    }
                    break;
                }
                default:
                    logger.warn({ msgId: node.attrs.id, tag: child.tag }, 'Unknown newsletter notification child');
                    break;
            }
        }
    };
    const sendMessageAck = async (node, errorCode) => {
        const stanza = buildAckStanza(node, errorCode, authState.creds.me?.id);
        logger.debug({
            tag: node.tag,
            id: node.attrs.id,
            type: node.attrs.type,
            ...(errorCode !== undefined ? { error: errorCode } : {})
        }, 'sent ack');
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
    let endedConnections = 0;
    const loggedOutConnections = new Set();
    registerConnectionEndHandler(error => {
        const { statusCode } = error?.output ?? {};
        if (statusCode === DisconnectReason.loggedOut)
            loggedOutConnections.add(endedConnections);
        endedConnections += 1;
    });
    const offlineSlots = new WeakMap();
    const sendRetryReceipt = async (node, connection, forceIncludeKeys, statusSessionMode, decodedStatusKind, retryReason) => {
        const { fullMessage, author: sessionJid } = decodeMessageNode(node, authState.creds.me.id, authState.creds.me.lid || '');
        fullMessage.statusKind = decodedStatusKind ?? fullMessage.statusKind;
        const { key: msgKey } = fullMessage;
        const msgId = msgKey.id;
        const retryParticipant = msgKey?.participant ?? msgKey?.remoteJid ?? node.attrs.from;
        const key = `${msgId}:${retryParticipant}`;
        const assertConnected = () => {
            if (!ws.isOpen || connection !== endedConnections) {
                throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
            }
        };
        const getResendId = () => getPlaceholderCacheKey(placeholderResendCache, msgKey);
        const requestFromPhoneOnFirstAttempt = async (isFirstAttempt) => {
            if (autoPlaceholderResendEnabled &&
                (isFirstAttempt || skippedPlaceholderResends.has(getResendId())) &&
                !requestedPlaceholderResends.has(getResendId()) &&
                !isExcludedPlaceholderNode(node) &&
                !isPlaceholderTooOld(fullMessage.messageTimestamp)) {
                skippedPlaceholderResends.delete(getResendId());
                if (messageRetryManager) {
                    messageRetryManager.schedulePhoneRequest(key, async () => {
                        if (requestedPlaceholderResends.has(getResendId())) {
                            return;
                        }
                        try {
                            const requestId = await requestPlaceholderResend(msgKey, fullMessage);
                            logger.debug(`sendRetryRequest: requested placeholder resend (${requestId}) for message ${msgId} (scheduled)`);
                        }
                        catch (error) {
                            logger[isConnectionClosed(error) ? 'debug' : 'warn']({ error: describeError(error), msgId }, 'failed to send scheduled phone request');
                        }
                    });
                }
                else {
                    try {
                        const requestId = await requestPlaceholderResend(msgKey, fullMessage);
                        logger.debug(`sendRetryRequest: requested placeholder resend for message ${requestId}`);
                    }
                    catch (error) {
                        logger[isConnectionClosed(error) ? 'debug' : 'warn']({ error: describeError(error), msgId }, 'failed to request the message from the phone');
                    }
                }
            }
        };
        const incomingEncRetryCount = getIncomingEncRetryCount(node);
        let retryCount;
        let isFirstLocalAttempt;
        if (messageRetryManager) {
            const attempt = await retryLocks.withLock(retryLockRef(msgId, retryParticipant), async () => {
                const stored = await readRetryCount(key, msgId);
                const isFirst = !stored && !messageRetryManager.getRetryCount(key);
                messageRetryManager.restoreRetryCount(key, Math.max(stored, incomingEncRetryCount));
                const result = { ...messageRetryManager.tryIncrement(key), isFirst };
                if (result.proceed) {
                    await saveRetryCount(key, result.count, msgId);
                }
                return result;
            });
            if (!attempt.proceed) {
                logger.debug({ msgId, count: attempt.count }, 'reached retry limit with new retry manager');
                messageRetryManager.markRetryFailed(key);
                await requestFromPhoneOnFirstAttempt(attempt.isFirst);
                return false;
            }
            retryCount = attempt.count;
            isFirstLocalAttempt = attempt.isFirst;
        }
        else {
            const { next, isFirst } = await incrementRetryAndGet(msgId, retryParticipant, incomingEncRetryCount);
            if (next > maxMsgRetryCount) {
                logger.debug({ retryCount: next, msgId }, 'reached retry limit');
                await requestFromPhoneOnFirstAttempt(isFirst);
                return false;
            }
            retryCount = next;
            isFirstLocalAttempt = isFirst;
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
                assertConnected();
                const result = messageRetryManager.shouldRecreateSession(retrySessionKey, hasSession.exists);
                shouldRecreateSession = result.recreate;
                recreateReason = result.reason;
                if (shouldRecreateSession) {
                    logger.debug({ msgId, retryCount, reason: recreateReason }, 'recreating session for retry');
                    await signalRepository.deleteSession([sessionJid], sessionScope ?? 'default');
                    forceIncludeKeys = true;
                }
            }
            catch (error) {
                logger.warn({ error: describeError(error), msgId, server: jidDecode(fromJid)?.server }, 'failed to check session recreation');
            }
        }
        await requestFromPhoneOnFirstAttempt(isFirstLocalAttempt);
        const deviceIdentity = encodeSignedDeviceIdentity(account, true);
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
        assertConnected();
        if (retryCount > 1 || forceIncludeKeys || shouldRecreateSession) {
            const content = receipt.content;
            const runOutside = captureContext();
            try {
                const allocate = async () => {
                    assertConnected();
                    const { creds, keys } = authState;
                    const { update, preKeys } = await getNextPreKeys({ creds: { ...creds, firstUnuploadedPreKeyId: creds.nextPreKeyId }, keys }, 1);
                    assertConnected();
                    const [keyId] = Object.keys(preKeys);
                    const key = preKeys[+keyId];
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
                    runOutside(() => ev.emit('creds.update', update));
                };
                await authState.keys.transaction(preKeyAllocation({ assertNeeded: assertConnected }, allocate), authState.creds.me?.id || 'sendRetryRequest');
            }
            catch (err) {
                if (content.at(-1)?.tag === 'keys')
                    content.pop();
                logger.error({ err: describeError(err), msgId }, 'failed to prepare the pre-key, sending the retry receipt without keys');
            }
            assertConnected();
        }
        await sendNode(receipt);
        logger.info({ msgId: node.attrs.id, type: node.attrs.type, retryCount }, 'sent retry receipt');
        return true;
    };
    const sendRetryRequest = async (node, forceIncludeKeys = false, statusSessionMode = config.getStatusSessionMode?.(), decodedStatusKind) => {
        await sendRetryReceipt(node, endedConnections, forceIncludeKeys, statusSessionMode, decodedStatusKind);
    };
    const inFlightPreKeyLow = new Set();
    const reissueTcTokenAfterIdentityChange = (from) => {
        void (async () => {
            const normalizedJid = jidNormalizedUser(from);
            const tcJid = await resolveTcTokenJid(normalizedJid, getLIDForPN);
            const tcTokenData = await authState.keys.get('tctoken', [tcJid]);
            const senderTs = tcTokenData?.[tcJid]?.senderTimestamp;
            if (senderTs === null || senderTs === undefined || isTcTokenExpired(senderTs, serverProps.tcTokenSentLifetime)) {
                return;
            }
            logger.debug({ jid: normalizedJid, senderTimestamp: senderTs }, 'identity changed, re-issuing tctoken');
            const getPNForLID = signalRepository.lidMapping.getPNForLID.bind(signalRepository.lidMapping);
            const issueJid = await resolveIssuanceJid(normalizedJid, serverProps.lidTrustedTokenIssueToLid, getLIDForPN, getPNForLID);
            const result = await issuePrivacyTokens([issueJid], senderTs);
            await storeIncomingTcTokens(result, tcJid);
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
            const wait = getPreKeyUploadWait(authState.creds);
            if (wait) {
                logger.debug({ count, wait }, 'recv pre-key count, but the last upload got no confirmation yet');
                return;
            }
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
                validateSession: authState.keys.lidLayout
                    ? async (jid) => {
                        assertWsOpen(ws);
                        return lookUpSession(signalRepository, 'validateSession', jid, () => assertWsOpen(ws));
                    }
                    : signalRepository.validateSession,
                assertSessions,
                debounceCache: identityAssertDebounce,
                inFlightRefreshes: inFlightIdentityRefreshes,
                logger,
                onBeforeSessionRefresh: reissueTcTokenAfterIdentityChange,
                onIdentityChange: async (jid, { lid, offline }) => {
                    const jids = lid ? [jid, lid] : [jid];
                    try {
                        if (offline) {
                            await signalRepository.deleteSession(jids);
                        }
                        else {
                            const users = await groupSenderKeys.resolveUsers(jids);
                            await dropDeviceLists([...users].map(user => deviceCacheKey(jidDecode(user))));
                        }
                    }
                    finally {
                        await groupSenderKeys.rotateForUser(jids, offline ? 0 : undefined);
                    }
                }
            });
            if (result.action === 'session_refreshed') {
                await groupSenderKeys.rotateForUser(node.attrs.lid ? [from, node.attrs.lid] : [from]);
            }
            if (result.action === 'no_identity_node') {
                logger.info({ msgId: node.attrs.id, child: getAllBinaryNodeChildren(node)[0]?.tag }, 'unknown encrypt notification');
            }
        }
    };
    const sameAddress = (a, b) => !!a && !!b && isLidJid(a) === isLidJid(b) && areJidsSameUser(a, b);
    const handleGroupNotification = async (fullNode, child, append) => {
        const msg = {};
        const actingParticipantLid = fullNode.attrs.participant;
        const actingParticipantPn = fullNode.attrs.participant_pn;
        const actingParticipantUsername = fullNode.attrs.participant_username;
        const id = jidNormalizedUser(fullNode.attrs.from);
        const timestamp = Number(fullNode.attrs.t);
        const update = (change) => ev.emit('groups.update', [
            {
                id,
                author: actingParticipantLid,
                authorPn: actingParticipantPn,
                authorUsername: actingParticipantUsername,
                ...change
            }
        ]);
        const isActor = (jid) => !!jid &&
            (sameAddress(jid, actingParticipantLid) ||
                sameAddress(jid, actingParticipantPn) ||
                sameAddress(jid, fullNode.attrs.participant_lid));
        switch (child?.tag) {
            case 'delete':
                ev.emit('groups.delete', { id, timestamp, author: actingParticipantLid, reason: child.attrs.reason });
                break;
            case 'reports':
                ev.emit('group.admin-report', { id, timestamp });
                break;
            case 'revoke':
                for (const { attrs } of getBinaryNodeChildren(child, 'participant')) {
                    if (attrs.jid && attrs.expiration)
                        ev.emit('group.invite-revoked', {
                            id,
                            participant: attrs.jid,
                            expiration: Number(attrs.expiration),
                            author: actingParticipantLid
                        });
                }
                break;
            case 'link':
            case 'unlink': {
                const direction = child.tag === 'link' ? child.attrs.link_type : child.attrs.unlink_type;
                if (direction !== 'parent_group' && direction !== 'sub_group' && direction !== 'sibling_group')
                    break;
                const groups = getBinaryNodeChildren(child, 'group').flatMap(group => {
                    const { jid, subject, s_t } = group.attrs;
                    if (!jid || !isJidGroup(jid))
                        return [];
                    return [
                        {
                            id: jid,
                            subject,
                            subjectTime: s_t ? Number(s_t) : undefined,
                            hiddenGroup: direction !== 'parent_group' && child.tag === 'link'
                                ? !!getBinaryNodeChild(group, 'hidden_group')
                                : undefined
                        }
                    ];
                });
                if (direction === 'parent_group' && (groups.length || child.tag === 'unlink')) {
                    const parent = child.tag === 'link' ? groups[0] : undefined;
                    update({ linkedParent: parent?.id, linkedParentSubject: parent?.subject });
                }
                ev.emit('community.groups.update', {
                    id,
                    action: child.tag,
                    direction,
                    groups,
                    reason: child.attrs.unlink_reason,
                    author: actingParticipantLid,
                    timestamp
                });
                break;
            }
            case 'no_frequently_forwarded':
            case 'frequently_forwarded_ok':
                update({ noFrequentlyForwarded: child.tag === 'no_frequently_forwarded' });
                break;
            case 'allow_non_admin_sub_group_creation':
            case 'not_allow_non_admin_sub_group_creation':
                update({ allowNonAdminSubGroupCreation: child.tag === 'allow_non_admin_sub_group_creation' });
                break;
            case 'growth_locked':
                if (child.attrs.type && child.attrs.expiration)
                    update({ growthLock: { type: child.attrs.type, expiration: Number(child.attrs.expiration) } });
                break;
            case 'growth_unlocked':
                update({ growthLock: null });
                break;
            case 'auto_add_disabled':
                update({ autoAddDisabled: true });
                break;
            case 'group_safety_check':
                update({ groupSafetyCheck: true });
                break;
            case 'missing_participant_identification':
                update({ missingParticipantIdentification: true });
                break;
            case 'groups_dirty': {
                const jids = getBinaryNodeChildren(child, 'group')
                    .map(group => group.attrs.jid)
                    .filter((jid) => !!jid && !!isJidGroup(jid) && !shouldIgnoreJid(jid));
                if (jids.length)
                    ev.emit('groups.dirty', [...new Set(jids)]);
                break;
            }
            case 'create':
                const metadata = extractGroupMetadata(child);
                learnUsernames(getGroupMetadataUsernames(metadata), timestamp);
                await storeGroupMappings(collectGroupMetadataLidMappings(metadata));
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
                getFirstSync(ev)?.addChats([{ id: metadata.id }]);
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
                update({
                    ephemeralDuration: Number(child.attrs.expiration || 0),
                    ephemeralTrigger: child.attrs.trigger ? Number(child.attrs.trigger) : undefined
                });
                msg.message = {
                    protocolMessage: {
                        type: proto.Message.ProtocolMessage.Type.EPHEMERAL_SETTING,
                        ephemeralExpiration: +(child.attrs.expiration || 0)
                    }
                };
                break;
            case 'modify':
            case 'linked_group_promote':
            case 'linked_group_demote':
            case 'promote':
            case 'demote':
            case 'remove':
            case 'add':
            case 'leave':
                const participants = getBinaryNodeChildren(child, 'participant')
                    .filter(participant => participant.attrs.jid)
                    .map(({ attrs }) => {
                    return {
                        id: attrs.jid,
                        phoneNumber: isLidJid(attrs.jid) && isPnJid(attrs.phone_number) ? attrs.phone_number : undefined,
                        lid: isPnJid(attrs.jid) && isLidJid(attrs.lid) ? attrs.lid : undefined,
                        username: attrs.participant_username || attrs.username || undefined,
                        ...(child.tag !== 'modify' ? { admin: (attrs.type || null) } : {}),
                        joinTime: attrs.join_time ? Number(attrs.join_time) : undefined,
                        historySentState: attrs.group_history_sent_state,
                        reason: child.attrs.reason
                    };
                });
                learnUsernames(getParticipantUsernames(getBinaryNodeChildren(child, 'participant')), timestamp);
                if (child.tag === 'linked_group_promote' || child.tag === 'linked_group_demote') {
                    if (participants.length)
                        ev.emit('community-participants.update', {
                            id,
                            linkedGroupJid: child.attrs.jid,
                            author: actingParticipantLid,
                            participants,
                            action: child.tag === 'linked_group_promote' ? 'promote' : 'demote'
                        });
                    break;
                }
                const stubType = 'GROUP_PARTICIPANT_' + child.tag.toUpperCase();
                msg.messageStubType =
                    child.tag === 'modify'
                        ? WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER
                        : WAMessageStubType[stubType];
                if (participants.length === 1 &&
                    (isActor(participants[0]?.id) || isActor(participants[0]?.phoneNumber) || isActor(participants[0]?.lid)) &&
                    child.tag === 'remove') {
                    msg.messageStubType = WAMessageStubType.GROUP_PARTICIPANT_LEAVE;
                }
                msg.messageStubParameters = participants.map(a => JSON.stringify(a));
                break;
            case 'subject':
                if (child.attrs.s_o && child.attrs.s_o_username) {
                    learnUsernames([{ id: child.attrs.s_o, username: child.attrs.s_o_username }], timestamp);
                }
                if (child.attrs.s_o || child.attrs.s_t)
                    update({
                        ...(child.attrs.s_o
                            ? {
                                subjectOwner: child.attrs.s_o,
                                subjectOwnerPn: child.attrs.s_o_pn,
                                subjectOwnerUsername: child.attrs.s_o_username
                            }
                            : {}),
                        ...(child.attrs.s_t ? { subjectTime: Number(child.attrs.s_t) } : {})
                    });
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_SUBJECT;
                msg.messageStubParameters = [child.attrs.subject];
                break;
            case 'description':
                const description = getBinaryNodeChild(child, 'delete') ? undefined : getBinaryNodeChildString(child, 'body');
                if (child.attrs.id)
                    update({
                        descId: child.attrs.id,
                        descTime: timestamp,
                        descOwner: actingParticipantLid,
                        descOwnerPn: actingParticipantPn,
                        descOwnerUsername: actingParticipantUsername
                    });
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
                update({ restrictThreshold: child.attrs.threshold });
                msg.messageStubType = WAMessageStubType.GROUP_CHANGE_RESTRICT;
                msg.messageStubParameters = [child.tag === 'locked' ? 'on' : 'off'];
                break;
            case 'allow_admin_reports':
            case 'not_allow_admin_reports':
                update({ allowAdminReports: child.tag === 'allow_admin_reports' });
                break;
            case 'suspended':
            case 'unsuspended':
                update({ suspended: child.tag === 'suspended' });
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
                    if (child.attrs.triggered)
                        update({ joinApprovalTrigger: child.attrs.triggered });
                    msg.messageStubType = WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_MODE;
                    msg.messageStubParameters = [approvalMode.attrs.state];
                }
                break;
            case 'membership_approval_request':
                ev.emit('group.membership-request', {
                    id: jidNormalizedUser(fullNode.attrs.from),
                    method: child.attrs.request_method,
                    parentGroupJid: child.attrs.parent_group_jid,
                    timestamp: Number(fullNode.attrs.t)
                });
                break;
            case 'created_membership_requests':
            case 'revoked_membership_requests': {
                const created = child.tag === 'created_membership_requests';
                const requested = created ? getBinaryNodeChildren(child, 'requested_user') : [];
                const entries = requested.length ? requested : getBinaryNodeChildren(child, 'participant');
                if (created && !getAllBinaryNodeChildren(child).length && actingParticipantLid) {
                    entries.push({
                        tag: 'requested_user',
                        attrs: { jid: actingParticipantLid, ...(actingParticipantPn ? { phone_number: actingParticipantPn } : {}) }
                    });
                }
                learnUsernames(getParticipantUsernames(entries), timestamp);
                for (const { attrs } of entries) {
                    if (!attrs.jid)
                        continue;
                    const actor = isActor(attrs.jid) || isActor(attrs.phone_number) || isActor(attrs.lid);
                    const parameters = [
                        JSON.stringify({
                            lid: attrs.jid,
                            pn: attrs.phone_number,
                            username: attrs.username,
                            parentGroupJid: child.attrs.parent_group_jid,
                            suppressSystemMessage: child.attrs.suppress_sys_msg === undefined ? undefined : child.attrs.suppress_sys_msg === 'true'
                        }),
                        created ? 'created' : actor ? 'revoked' : 'rejected'
                    ];
                    if (created && child.attrs.request_method)
                        parameters.push(child.attrs.request_method);
                    await append({
                        messageStubType: WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD,
                        messageStubParameters: parameters
                    });
                }
                break;
            }
        }
        if (msg.messageStubType || msg.message)
            await append(msg);
    };
    const storeGroupMappings = (pairs) => learnLIDMappings(pairs).catch(err => logger.warn({ err: describeError(err) }, 'failed to store LID-PN mappings from group notification'));
    const dropDeviceLists = (keys) => devicesMutex.mutex(async () => {
        deviceLookups.markChanged(keys);
        for (const key of keys)
            await userDevicesCache.del(key);
    });
    const handleDevicesNotification = async (node) => {
        const [child] = getAllBinaryNodeChildren(node);
        const from = jidNormalizedUser(node.attrs.from);
        const lidMappings = [];
        addLIDMapping(lidMappings, from, node.attrs.lid);
        for (const { attrs } of child ? getBinaryNodeChildren(child, 'device') : []) {
            if (areJidsSameUser(attrs.jid, from))
                addLIDMapping(lidMappings, attrs.jid, node.attrs.lid);
        }
        await learnLIDMappings(lidMappings).catch(err => logger.warn({ err: describeError(err) }, 'failed to store LID-PN mapping from devices notification'));
        if (!child) {
            logger.debug({ from }, 'devices notification missing child, skipping');
            return;
        }
        const tag = child.tag;
        const deviceHash = child.attrs.device_hash;
        const devices = getBinaryNodeChildren(child, 'device');
        if (areJidsSameUser(from, authState.creds.me.id) || areJidsSameUser(from, authState.creds.me.lid)) {
            logger.info({ tag, count: devices.length }, 'got my own devices');
        }
        if (!devices.length) {
            if (tag !== 'update') {
                logger.debug({ from, tag }, 'no devices in notification, skipping');
                return;
            }
            const users = await groupSenderKeys.resolveUsers(node.attrs.lid ? [from, node.attrs.lid] : [from]);
            const changed = new Set([...users].map(user => deviceCacheKey(jidDecode(user))));
            await dropDeviceLists(changed);
            const { hash } = child.attrs;
            const hasHash = (key) => contactHash(jidDecode(key)?.user ?? '') === hash;
            if (hash)
                await dropDeviceLists(deviceLookups.keys().filter(hasHash));
            if (hash && 'keys' in userDevicesCache && typeof userDevicesCache.keys === 'function') {
                try {
                    const keys = await userDevicesCache.keys();
                    await dropDeviceLists([...keys].filter(hasHash));
                }
                catch (err) {
                    logger.warn({ err }, 'could not search the cached devices for the hash in a notification');
                }
            }
            logger.debug({ count: changed.size, hasHash: !!hash }, 'device list updated, dropped the cached devices');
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
        const lidOfSender = (jid) => (node.attrs.lid && areJidsSameUser(jid, from) ? [node.attrs.lid] : []);
        const getOtherKey = async (key) => {
            const [sender, lid] = [from, node.attrs.lid].map(jid => {
                const parts = jidDecode(jid);
                return parts && deviceCacheKey(parts);
            });
            if (isPnUser(sender) && isLidUser(lid)) {
                if (key === sender)
                    return lid;
                if (key === lid)
                    return sender;
            }
            const users = [...(await groupSenderKeys.resolveUsers([key]))].map(user => deviceCacheKey(jidDecode(user)));
            return users.find(user => user !== key);
        };
        try {
            await devicesMutex.mutex(async () => {
                if (tag === 'remove')
                    await signalRepository.deleteSession(decoded.map(d => d.jid));
                const byUser = new Map();
                const include = (key, device) => {
                    const list = byUser.get(key) ?? [];
                    if (!list.some(d => d.device === device.device))
                        byUser.set(key, [...list, device]);
                };
                for (const { user, server, device } of decoded)
                    include(deviceCacheKey({ user, server }), { user, server, device });
                for (const [key, entries] of [...byUser]) {
                    const otherKey = await getOtherKey(key);
                    if (!otherKey)
                        continue;
                    const { user, server } = jidDecode(otherKey);
                    const hostedServer = server === 'lid' ? 'hosted.lid' : 'hosted';
                    for (const entry of entries) {
                        const isHosted = entry.server === 'hosted' || entry.server === 'hosted.lid';
                        include(otherKey, { user, server: isHosted ? hostedServer : server, device: entry.device });
                    }
                }
                deviceLookups.markChanged(byUser.keys());
                if (tag === 'update') {
                    logger.debug({ count: byUser.size }, 'device list updated, dropping cached devices');
                    for (const user of byUser.keys()) {
                        await userDevicesCache?.del(user);
                    }
                    return;
                }
                for (const [user, entries] of byUser) {
                    const existingCache = (await userDevicesCache?.get(user)) || [];
                    if (!existingCache.length || !matchesDeviceRoster(user, existingCache)) {
                        logger.debug({ tag, server: jidDecode(user)?.server }, 'device list not cached, deferring to USync refresh');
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
        }
        finally {
            if (tag === 'remove') {
                for (const { jid, device } of decoded) {
                    await groupSenderKeys.rotateForUser([jid, ...lidOfSender(jid)], device ?? 0);
                }
            }
        }
    };
    const rotateGroupKeyAfterChange = async (node, child) => {
        const groupJid = node.attrs.from;
        if (!child || !isJidGroup(groupJid))
            return;
        if (child.tag === 'modify') {
            await groupSenderKeys.rotateGroup(groupJid);
        }
        else if (child.tag === 'remove' || child.tag === 'leave') {
            const members = getBinaryNodeChildren(child, 'participant').flatMap(({ attrs }) => [
                attrs.jid,
                attrs.phone_number,
                attrs.lid
            ]);
            const left = members.length ? members : [node.attrs.participant, node.attrs.participant_pn];
            await groupSenderKeys.rotateForParticipants(groupJid, left.filter(jid => !!jid));
        }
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
                    logger.error({ error: describeError(error), msgId: node.attrs.id, child: getAllBinaryNodeChildren(node)[0]?.tag }, 'failed to handle devices notification');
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
                const pictureJid = jidNormalizedUser(pictureChange.attrs.jid);
                const hashOnly = !pictureJid && !!pictureChange.attrs.hash;
                const pictureTarget = pictureJid || jidNormalizedUser(node?.attrs?.from) || '';
                if (!hashOnly && pictureTarget && !shouldIgnoreJid(pictureTarget)) {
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
                        participant: pictureChange.attrs.author
                    };
                }
                break;
            case 'account_sync':
                handleAccountSyncNotification(child, node.attrs.t);
                break;
            case 'contacts':
                await handleContactsNotification(node);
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
                        id: generateMessageTag(),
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
    let tcTokenIndexDirty = false;
    let tcTokenIndexTimer;
    let tcTokenIndexSave;
    let tcTokenAbort;
    const tcTokenWrites = new LiveMap();
    async function storeIncomingTcTokens(result, fallbackJid) {
        if (isConnectionOver || openMessages.isDestroyed)
            return;
        const connection = endedConnections;
        const { signal } = (tcTokenAbort ?? (tcTokenAbort = new AbortController()));
        const write = storeTcTokensFromIqResult({
            result,
            fallbackJid,
            keys: authState.keys,
            getLIDForPN,
            signal,
            onNewJidStored: jid => {
                if (signal.aborted && (connection <= loggedOutConnection || openMessages.isDestroyed))
                    return;
                if (!jid || jid === TC_TOKEN_INDEX_KEY || tcTokenKnownJids.has(jid))
                    return;
                tcTokenKnownJids.add(jid);
                tcTokenIndexDirty = true;
                if (!signal.aborted || sock.getStatus() === 'open')
                    scheduleTcTokenIndexSave();
            }
        });
        await trackTcTokenWrite(write);
    }
    async function trackTcTokenWrite(write) {
        tcTokenWrites.set(write, true);
        try {
            await write;
        }
        finally {
            tcTokenWrites.delete(write);
        }
    }
    function scheduleTcTokenIndexSave() {
        tcTokenAbort ?? (tcTokenAbort = new AbortController());
        clearTimeout(tcTokenIndexTimer);
        tcTokenIndexTimer = setTimeout(flushTcTokenIndex, 5000);
    }
    function flushTcTokenIndex() {
        clearTimeout(tcTokenIndexTimer);
        tcTokenIndexTimer = undefined;
        const saving = commitTcTokenWithIndex(authState.keys, tcTokenKnownJids, undefined, tcTokenAbort?.signal)
            .then(() => {
            if (tcTokenIndexSave === saving && !tcTokenIndexTimer)
                tcTokenIndexDirty = false;
        })
            .catch(err => logger.warn({ err: describeError(err) }, 'failed to save tctoken index'))
            .finally(() => {
            if (tcTokenIndexSave === saving)
                tcTokenIndexSave = undefined;
        });
        tcTokenIndexSave = saving;
    }
    function finishTcTokenIndex(error) {
        const controller = tcTokenAbort;
        if (isBoom(error, DisconnectReason.loggedOut)) {
            controller?.abort();
            tcTokenIndexDirty = false;
            clearTimeout(tcTokenIndexTimer);
            tcTokenIndexTimer = undefined;
            tcTokenKnownJids.clear();
        }
        if (!controller)
            return;
        const finish = async () => {
            if (tcTokenWrites.size)
                await Promise.allSettled(tcTokenWrites.keys());
            if (controller !== tcTokenAbort)
                return;
            if (tcTokenIndexTimer)
                flushTcTokenIndex();
            await tcTokenIndexSave;
        };
        return promiseTimeout(MAX_INDEX_SAVE_WAIT_MS, (resolve, reject) => {
            finish().then(resolve, reject);
        })
            .catch(err => {
            controller.abort();
            clearTimeout(tcTokenIndexTimer);
            tcTokenIndexTimer = undefined;
            tcTokenWrites.clear();
            tcTokenIndexSave = undefined;
            logger.warn({ err: describeError(err) }, 'timed out saving tctoken index on close');
        })
            .finally(() => {
            tcTokenAbort = undefined;
        });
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
        logger.debug({ server: jidDecode(from)?.server, hasSenderLid: !!senderLid }, 'processing privacy token notification');
        await storeIncomingTcTokens(node, fallbackJid);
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
        await retryLocks.withLock(retryLockRef(id, participant), async () => {
            const key = `${id}:${participant}`;
            const count = (await msgRetryCache.get(key)) ?? 0;
            await msgRetryCache.set(key, count + 1);
        });
    };
    const acceptRetryIds = async (ids, participant, retryNode, receiptId) => {
        const isExhausted = Number(retryNode.attrs.count) >= MAX_WIRE_RETRY_COUNT;
        const retryId = retryNode.attrs.id || receiptId;
        const accepted = [];
        for (const id of ids) {
            if (!id || (isExhausted && id === retryId))
                continue;
            if (await willSendMessageAgain(id, participant)) {
                await updateSendMessageAgainCount(id, participant);
                accepted.push(id);
            }
        }
        return accepted;
    };
    const isOwnRetryAccount = (jid) => {
        const { id: meId, lid: meLid } = authState.creds.me;
        return isLidJid(jid) ? !!meLid && areJidsSameUser(jid, meLid) : areJidsSameUser(jid, meId);
    };
    const getRetryRequesterCandidates = async (requester) => {
        const user = jidNormalizedUser(requester);
        const candidates = [user];
        try {
            const alternate = isLidJid(user)
                ? await signalRepository.lidMapping.getPNForLID(user)
                : await signalRepository.lidMapping.getLIDForPN(user, { useUSync: false });
            if (alternate) {
                candidates.push(jidNormalizedUser(alternate));
            }
        }
        catch (err) {
            logger.warn({ err: describeError(err), server: jidDecode(requester)?.server }, 'failed to resolve alternate addressing for retry requester');
        }
        return candidates;
    };
    const isAllowedGroupHistoryRetry = async (bundle, requester) => {
        if (isOwnRetryAccount(requester)) {
            return true;
        }
        const user = jidNormalizedUser(requester);
        if (isGroupHistoryReceiver(bundle.messageHistoryMetadata, [user])) {
            return true;
        }
        try {
            const alternate = isLidJid(user)
                ? await signalRepository.lidMapping.getPNForLID(user)
                : await signalRepository.lidMapping.getLIDForPN(user, { useUSync: false });
            return isGroupHistoryReceiver(bundle.messageHistoryMetadata, [alternate]);
        }
        catch (err) {
            logger.warn({ err: describeError(err), server: jidDecode(requester)?.server }, 'failed to map history bundle retry requester');
            return false;
        }
    };
    const groupLookups = new Map();
    const fetchGroupForRetry = (jid) => {
        let lookup = groupLookups.get(jid);
        if (!lookup) {
            lookup = groupMetadata(jid)
                .catch(err => {
                logger.warn({ err: describeError(err) }, 'could not check whether a retry requester is in the group');
                return undefined;
            })
                .finally(() => groupLookups.delete(jid));
            groupLookups.set(jid, lookup);
        }
        return lookup;
    };
    const isAllowedRetryRequester = async (remoteJid, id, msg, requester) => {
        if (isOwnRetryAccount(requester)) {
            return true;
        }
        const content = normalizeMessageContent(msg);
        const historyBundle = content?.messageHistoryBundle;
        if (historyBundle) {
            return isAllowedGroupHistoryRetry(historyBundle, requester);
        }
        if (isJidStatusBroadcast(remoteJid)) {
            const reactionTargetKey = content?.reactionMessage?.key || content?.encReactionMessage?.targetMessageKey;
            if (reactionTargetKey) {
                if (reactionTargetKey.fromMe) {
                    return false;
                }
                if (reactionTargetKey.participant) {
                    const targetUser = jidNormalizedUser(reactionTargetKey.participant);
                    const candidates = await getRetryRequesterCandidates(requester);
                    return candidates.some(candidate => isLidJid(candidate) === isLidJid(targetUser) && candidate === targetUser);
                }
            }
        }
        const recordedRecipients = sentMessageRecipients.get(`${remoteJid}\u0000${id}`);
        if (recordedRecipients) {
            const candidates = await getRetryRequesterCandidates(requester);
            if (candidates.some(candidate => recordedRecipients.has(candidate)))
                return true;
            if (!isJidGroup(remoteJid) || !config.cachedGroupMetadata)
                return false;
        }
        if (!isJidGroup(remoteJid))
            return true;
        const candidates = await getRetryRequesterCandidates(requester);
        const isMember = (metadata) => !!metadata?.participants?.some(({ id, lid, phoneNumber }) => [id, lid, phoneNumber].some(jid => !!jid && candidates.includes(jidNormalizedUser(jid))));
        const cached = await config.cachedGroupMetadata?.(remoteJid).catch(() => undefined);
        if (isMember(cached))
            return true;
        return isMember(await fetchGroupForRetry(remoteJid));
    };
    const replaceSession = async (jid) => {
        const lid = isPnUser(jid) || isHostedPnUser(jid)
            ? await signalRepository.lidMapping.getLIDForPN(jid, { useUSync: false })
            : undefined;
        const result = await askForKeys(authState.creds, async () => {
            const answer = await query({
                tag: 'iq',
                attrs: { xmlns: 'encrypt', type: 'get', to: S_WHATSAPP_NET },
                content: [{ tag: 'key', attrs: {}, content: [{ tag: 'user', attrs: { jid: lid || jid } }] }]
            }, Math.min(config.defaultQueryTimeoutMs || Infinity, REPLACEMENT_KEYS_TIMEOUT_MS));
            assertWsOpen(ws);
            return answer;
        });
        await parseAndInjectE2ESessions(result, signalRepository);
    };
    const sendMessagesAgain = async (key, ids, retryNode, receiptNode) => {
        const remoteJid = key.remoteJid;
        const participant = key.participant || remoteJid;
        const retryId = retryNode.attrs.id || receiptNode.attrs.id;
        const getCount = (id) => (id === retryId && +retryNode.attrs.count) || 1;
        const msgId = ids.find(id => id === retryId) ?? ids[0];
        const retryCount = getCount(msgId);
        const msgs = [];
        let overrides;
        const groupStatusIds = new Set();
        let deniedUnauthorized = false;
        for (const id of ids) {
            let msg;
            let sendOverrides;
            if (messageRetryManager) {
                const cachedMsg = messageRetryManager.getRecentMessage(remoteJid, id);
                if (cachedMsg) {
                    msg = hasMessagePatch ? copyForPatch(cachedMsg.message) : cachedMsg.message;
                    sendOverrides = cachedMsg.sendOverrides;
                    if (cachedMsg.groupStatus) {
                        groupStatusIds.add(id);
                    }
                    logger.debug({ msgId: id }, 'found message in retry cache');
                }
            }
            if (!msg) {
                msg = await getMessage({ ...key, id });
                if (msg) {
                    logger.debug({ msgId: id }, 'found message via getMessage');
                }
            }
            if (msg && messageRetryManager?.isGroupStatusMessage(remoteJid, id)) {
                groupStatusIds.add(id);
            }
            if (msg && !(await isAllowedRetryRequester(remoteJid, id, msg, participant))) {
                const requester = jidDecode(participant);
                logger.warn({ msgId: id, server: requester?.server, device: requester?.device ?? 0 }, 'ignoring retry request from a non-recipient');
                msg = undefined;
                deniedUnauthorized = true;
            }
            else if (msg && messageRetryManager && !isJidBroadcast(remoteJid)) {
                messageRetryManager.markRetrySuccess(id, remoteJid, true);
            }
            if (msg && sendOverrides)
                (overrides ?? (overrides = new Map())).set(msgs.length, sendOverrides);
            msgs.push(msg);
        }
        const hasMessage = msgs.some(Boolean);
        if (deniedUnauthorized && !hasMessage) {
            return;
        }
        const hasLidLayout = !!authState.keys.lidLayout;
        if (hasLidLayout && !ws.isOpen) {
            logger.debug({ ids }, 'connection ended before the messages were sent again');
            return;
        }
        const assertOpen = hasLidLayout ? () => assertWsOpen(ws) : undefined;
        let injectedFromBundle = false;
        const isOfflineRetry = receiptNode.attrs.offline !== undefined;
        const bundle = extractE2ESessionFromRetryReceipt(receiptNode);
        if (bundle) {
            let allowInject = true;
            if (isOfflineRetry) {
                const existingInfo = assertOpen
                    ? await lookUpSession(signalRepository, 'getSessionInfo', participant, assertOpen)
                    : await signalRepository.getSessionInfo(participant);
                if (!existingInfo) {
                    logger.debug({ msgId, retryCount }, 'skipping offline retry key bundle without local session');
                    allowInject = false;
                }
                else if (existingInfo.registrationId !== 0 && existingInfo.registrationId !== bundle.registrationId) {
                    logger.info({
                        msgId,
                        device: jidDecode(participant)?.device ?? 0,
                        stored: existingInfo.registrationId,
                        received: bundle.registrationId
                    }, 'reg id mismatch on offline retry bundle, deleting stale session instead of injecting');
                    await signalRepository.deleteSession([participant]);
                    allowInject = false;
                }
            }
            if (allowInject) {
                try {
                    await signalRepository.injectE2ESession({ jid: participant, session: bundle });
                    injectedFromBundle = true;
                    logger.debug({ msgId, retryCount }, 'injected session from retry receipt key bundle');
                }
                catch (error) {
                    logger.warn({ error: describeError(error), msgId, device: jidDecode(participant)?.device ?? 0 }, 'failed to inject session from retry receipt');
                }
            }
        }
        if (!injectedFromBundle) {
            const receivedRegId = getBinaryNodeChildUInt(receiptNode, 'registration', 4);
            if (typeof receivedRegId === 'number' && Number.isInteger(receivedRegId)) {
                const info = assertOpen
                    ? await lookUpSession(signalRepository, 'getSessionInfo', participant, assertOpen)
                    : await signalRepository.getSessionInfo(participant);
                if (info && info.registrationId !== 0 && info.registrationId !== receivedRegId) {
                    logger.info({
                        msgId,
                        device: jidDecode(participant)?.device ?? 0,
                        stored: info.registrationId,
                        received: receivedRegId
                    }, 'reg id mismatch on retry without bundle, deleting session');
                    await signalRepository.deleteSession([participant]);
                }
            }
        }
        const BASE_KEY_CHECK_RETRY = 2;
        const sessionInfo = assertOpen
            ? await lookUpSession(signalRepository, 'getSessionInfo', participant, assertOpen)
            : await signalRepository.getSessionInfo(participant);
        const sessionId = await resolveCanonicalSessionId(participant);
        if (msgId && sessionInfo) {
            if (retryCount === BASE_KEY_CHECK_RETRY) {
                saveRetryBaseKey(sessionId, msgId, sessionInfo.baseKey);
            }
            else if (retryCount > BASE_KEY_CHECK_RETRY) {
                if (hasSameRetryBaseKey(sessionId, msgId, sessionInfo.baseKey)) {
                    logger.warn({ msgId, device: jidDecode(participant)?.device ?? 0, retryCount }, 'base key collision on retry, forcing fresh session');
                    await signalRepository.deleteSession([participant], 'default');
                    deleteRetryBaseKey(sessionId, msgId);
                }
            }
        }
        let shouldRecreateSession = false;
        let recreateReason = '';
        if (hasMessage &&
            enableAutoSessionRecreation &&
            messageRetryManager &&
            retryCount <= 1 &&
            !injectedFromBundle &&
            isSessionUnusable(remoteJid, retryNode) &&
            !firstRetryReplacements.has(sessionId)) {
            firstRetryReplacements.set(sessionId, true);
            try {
                const hasSession = assertOpen
                    ? await lookUpSession(signalRepository, 'validateSession', participant, assertOpen)
                    : await signalRepository.validateSession(participant);
                if (hasSession.exists)
                    await replaceSession(participant);
            }
            catch (error) {
                assertWsOpen(ws);
                logger.warn({ error: describeError(error), msgId, device: jidDecode(participant)?.device ?? 0 }, 'failed to replace the session on a first retry');
            }
        }
        if (hasMessage && enableAutoSessionRecreation && messageRetryManager && retryCount > 1 && !injectedFromBundle) {
            try {
                const hasSession = assertOpen
                    ? await lookUpSession(signalRepository, 'validateSession', participant, assertOpen)
                    : await signalRepository.validateSession(participant);
                const result = messageRetryManager.shouldRecreateSession(sessionId, hasSession.exists);
                shouldRecreateSession = result.recreate;
                recreateReason = result.reason;
                if (shouldRecreateSession) {
                    logger.debug({ msgId, retryCount, reason: recreateReason }, 'recreating session for outgoing retry');
                    await signalRepository.deleteSession([participant], 'default');
                }
            }
            catch (error) {
                assertOpen?.();
                logger.warn({ error: describeError(error), msgId, device: jidDecode(participant)?.device ?? 0 }, 'failed to check session recreation for outgoing retry');
            }
        }
        if (!injectedFromBundle && hasMessage) {
            await assertSessions([participant]);
        }
        logger.debug({ msgId, shouldRecreateSession, recreateReason, injectedFromBundle }, 'prepared session for retry resend');
        try {
            for (const [i, msg] of msgs.entries()) {
                if (!ids[i])
                    continue;
                if (msg) {
                    const msgRelayOpts = {
                        messageId: ids[i],
                        participant: { jid: participant, count: getCount(ids[i]) }
                    };
                    const sendOverrides = overrides?.get(i);
                    if (sendOverrides)
                        msgRelayOpts.sendOverrides = sendOverrides;
                    if (groupStatusIds.has(ids[i])) {
                        msgRelayOpts.groupStatus = true;
                    }
                    const bizNode = getBizNodeForMessage(msg);
                    if (bizNode)
                        msgRelayOpts.additionalNodes = [bizNode];
                    await relayMessage(key.remoteJid, msg, msgRelayOpts);
                }
                else {
                    logger.debug({ msgId: ids[i] }, 'recv retry request, but message not available');
                }
            }
        }
        finally {
            if (isJidGroup(remoteJid)) {
                await forgetGroupSenderKey(remoteJid, participant);
            }
        }
    };
    const handleReceipt = async (node) => {
        const { attrs, content } = node;
        const senderJid = attrs.participant || attrs.from;
        const isLid = isLidUser(senderJid) || isHostedLidUser(senderJid);
        const isNodeFromMe = areJidsSameUser(senderJid, isLid ? authState.creds.me?.lid : authState.creds.me?.id);
        const remoteJid = !isNodeFromMe || isJidGroup(attrs.from) || isJidBroadcast(attrs.from) ? attrs.from : attrs.recipient;
        const fromMe = !attrs.recipient || ((attrs.type === 'retry' || attrs.type === 'sender') && isNodeFromMe);
        const key = {
            remoteJid,
            id: '',
            fromMe,
            participant: attrs.participant
        };
        if (attrs.participant && attrs.participant_username) {
            learnUsernames([{ id: attrs.participant, username: attrs.participant_username }], attrs.t);
        }
        const ids = [attrs.id];
        if (Array.isArray(content)) {
            const list = getBinaryNodeChild(node, 'list');
            if (list) {
                for (const item of getBinaryNodeChildren(list, 'item')) {
                    if (item.attrs.id)
                        ids.push(item.attrs.id);
                }
            }
        }
        try {
            await Promise.all([
                receiptMutex.mutex(remoteJid ? normalizeRetryChatJid(remoteJid) : '__no-chat__', async () => {
                    const participants = Array.isArray(content) && getBinaryNodeChild(node, 'participants');
                    if (participants) {
                        if (remoteJid && (isJidGroup(remoteJid) || isJidStatusBroadcast(remoteJid))) {
                            const { updates, usernames } = aggregateReceipts(remoteJid, participants, attrs.type);
                            if (usernames.length)
                                learnUsernames(usernames, attrs.t);
                            if (updates.length)
                                ev.emit('message-receipt.update', updates);
                        }
                        return;
                    }
                    const status = getStatusFromReceiptType(attrs.type);
                    if (typeof status !== 'undefined' &&
                        (status >= proto.WebMessageInfo.Status.SERVER_ACK || !isNodeFromMe)) {
                        const grouped = isJidGroup(remoteJid) || isJidStatusBroadcast(remoteJid);
                        if (!grouped) {
                            ev.emit('messages.update', ids.map(id => ({
                                key: { ...key, id },
                                update: { status }
                            })));
                        }
                        const user = grouped ? attrs.participant : attrs.from;
                        const timestamp = Number(attrs.t);
                        const field = receiptTimestampField(status);
                        if (user && field && Number.isSafeInteger(timestamp) && timestamp > 0) {
                            const userJid = jidNormalizedUser(user);
                            ev.emit('message-receipt.update', ids.map(id => ({
                                key: { ...key, id },
                                receipt: { userJid, [field]: timestamp }
                            })));
                        }
                    }
                    if (attrs.type === 'retry') {
                        key.participant = key.participant || attrs.from;
                        if (key.remoteJid)
                            key.remoteJid = normalizeRetryChatJid(key.remoteJid);
                        const retryNode = getBinaryNodeChild(node, 'retry');
                        if (!retryNode) {
                            logger.warn({ msgId: attrs.id, type: attrs.type }, 'recv retry receipt missing <retry> node');
                        }
                        else if (!key.fromMe) {
                            logger.info({ msgId: attrs.id, type: attrs.type }, 'recv retry for not fromMe message');
                        }
                        else if (key.participant) {
                            try {
                                const acceptedIds = await acceptRetryIds(ids, key.participant, retryNode, attrs.id);
                                if (acceptedIds.length) {
                                    logger.debug({ msgId: attrs.id, type: attrs.type, ids: acceptedIds }, 'recv retry request');
                                    await sendMessagesAgain(key, acceptedIds, retryNode, node);
                                }
                                else {
                                    logger.info({ msgId: attrs.id, type: attrs.type }, 'will not send message again, as sent too many times');
                                }
                            }
                            catch (error) {
                                logger.error({ msgId: attrs.id, ids, trace: error instanceof Error ? error.stack : 'Unknown error' }, 'error in sending message again');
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
    let passkeyRequiredNotified = false;
    const handlePasskeyPrologueRequest = (node) => {
        const validationError = validatePasskeyPrologueRequest(node);
        if (validationError) {
            logger.warn({ msgId: node.attrs.id, server: jidDecode(node.attrs.from)?.server, reason: validationError }, 'invalid passkey_prologue_request notification');
            return NACK_REASONS.ParsingError;
        }
        if (isSessionPaired(authState.creds)) {
            logger.debug({ msgId: node.attrs.id }, 'ignoring passkey_prologue_request: session is already paired');
            return undefined;
        }
        if (passkeyRequiredNotified) {
            logger.debug({ msgId: node.attrs.id }, 'ignoring duplicate passkey_prologue_request notification');
            return undefined;
        }
        passkeyRequiredNotified = true;
        logger.warn({ msgId: node.attrs.id }, 'WhatsApp requested passkey verification to finish linking this device; Baileys cannot complete the passkey handshake yet');
        ev.emit('connection.update', { passkeyRequired: true });
        return undefined;
    };
    const appendNotification = async (node, msg, index = 0) => {
        const { from: remoteJid, participant, participant_username: participantUsername, id } = node.attrs;
        const { senderAlt: participantAlt, addressingMode } = extractAddressingContext(node);
        const me = authState.creds.me;
        const actor = participant || remoteJid;
        const fromMe = node.attrs.type === 'w:gp2'
            ? sameAddress(actor, me?.id) ||
                sameAddress(actor, me?.lid) ||
                sameAddress(participantAlt, me?.id) ||
                sameAddress(participantAlt, me?.lid)
            : areJidsSameUser(actor, me?.id);
        msg.key = {
            remoteJid,
            fromMe,
            participant,
            participantAlt,
            participantUsername,
            addressingMode,
            id: index ? `${id}-${index}` : id,
            ...msg.key
        };
        msg.participant ?? (msg.participant = participant);
        msg.messageTimestamp = Number(node.attrs.t);
        if (msg.key.remoteJidUsername || msg.key.participantUsername) {
            learnUsernames(getMessageKeyUsernames(msg.key), node.attrs.t);
        }
        const fullMsg = proto.WebMessageInfo.fromObject(msg);
        if (node.attrs.type === 'w:gp2')
            fullMsg.key = msg.key;
        await upsertInboundMessage(fullMsg, 'append');
    };
    const processGroupNotification = async (node) => {
        const children = getAllBinaryNodeChildren(node);
        const pairs = [];
        addLIDMapping(pairs, node.attrs.participant, node.attrs.participant_pn);
        addLIDMapping(pairs, node.attrs.participant, node.attrs.participant_lid);
        for (const child of children) {
            for (const { tag, attrs } of getAllBinaryNodeChildren(child)) {
                if (tag !== 'participant' && tag !== 'requested_user')
                    continue;
                addLIDMapping(pairs, attrs.jid, attrs.phone_number);
                addLIDMapping(pairs, attrs.jid, attrs.lid);
            }
        }
        if (pairs.length)
            await storeGroupMappings(pairs);
        let index = 0;
        const append = (msg) => {
            if (node.attrs.notify)
                msg.pushName = node.attrs.notify;
            return appendNotification(node, msg, index++);
        };
        for (const child of children) {
            await rotateGroupKeyAfterChange(node, child).catch(err => logger.warn({ err: describeError(err) }, 'failed to replace our group sender key'));
            try {
                await handleGroupNotification(node, child, append);
            }
            catch (err) {
                logger.warn({ err: describeError(err), tag: child.tag }, 'failed to process group action');
            }
        }
    };
    const handleNotification = async (node) => {
        let ackErrorCode;
        try {
            if (node.attrs.type === 'passkey_prologue_request') {
                ackErrorCode = handlePasskeyPrologueRequest(node);
                return;
            }
            await notificationMutex.mutex(async () => {
                if (node.attrs.type === 'w:gp2')
                    return processGroupNotification(node);
                const msg = await processNotification(node);
                if (msg)
                    await appendNotification(node, msg);
            });
        }
        finally {
            await sendMessageAck(node, ackErrorCode).catch(ackErr => logger.error({ ackErr }, 'failed to ack notification'));
        }
    };
    let isConnectionOver = false;
    const openMessages = new InboundReceiver(authState.creds, ev, logger);
    let isSentAgain;
    let loggedOutConnection = -1;
    let setSentAgain;
    ws.on('open', () => {
        isConnectionOver = false;
        isSentAgain = new Promise(resolve => (setSentAgain = resolve));
    });
    const processMessageInTurn = (node, chat, arrival, message, work) => messageMutex.mutex(getChatKey(chat), async () => {
        const isOver = isConnectionOver || arrival.connection !== endedConnections;
        if (isOver && (await isLeftToServer(config, chat, arrival))) {
            logger.debug({ msgId: node.attrs.id }, 'connection ended before the message was processed');
            return;
        }
        const release = () => openMessages.release(message);
        openMessages.add(message);
        try {
            await work(release);
        }
        finally {
            release();
        }
    });
    const answerDecrypted = async (node, sendDeliveryReceipt) => {
        const connection = endedConnections;
        try {
            await sendDeliveryReceipt();
            return true;
        }
        catch (error) {
            logger.error({ error, msgId: node.attrs.id }, 'failed to send delivery receipt');
            if (!ws.isOpen || connection !== endedConnections)
                return false;
            try {
                await sendMessageAck(node);
                return true;
            }
            catch (ackErr) {
                logger.error({ ackErr }, 'failed to ack message without receipt');
                return false;
            }
        }
    };
    const pendingReceipts = new Set();
    const answerBeforeClose = (node, send) => new Promise((resolve, reject) => {
        const finish = () => {
            pendingReceipts.delete(finish);
            resolve();
        };
        pendingReceipts.add(finish);
        answerDecrypted(node, send).then(finish, err => {
            pendingReceipts.delete(finish);
            reject(err);
        });
    });
    const handleBotMessage = async (node, encNode, slot) => {
        const metaNode = getBinaryNodeChild(node, 'meta');
        const botNode = getBinaryNodeChild(node, 'bot');
        const arrival = { connection: endedConnections, isSentAgain };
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
            const turnWait = slot.waitForTurn();
            if (turnWait)
                await turnWait;
            const turn = processMessageInTurn(node, msg.key.remoteJid, arrival, {}, async () => {
                const result = await decryptMessageAddon({
                    key: msg.key,
                    bot: {
                        ciphertext: encNode.content,
                        author,
                        targetId: metaNode.attrs.target_id,
                        targetSenderJid: metaNode.attrs.target_sender_jid,
                        targetChatJid: metaNode.attrs.target_chat_jid,
                        targetChatLid: metaNode.attrs.target_chat_jid_lid,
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
                if (result.message.protocolMessage?.type === proto.Message.ProtocolMessage.Type.MESSAGE_EDIT &&
                    !result.message.protocolMessage.key?.id &&
                    botNode?.attrs.edit_target_id) {
                    result.message.protocolMessage.key = {
                        ...result.message.protocolMessage.key,
                        id: botNode.attrs.edit_target_id
                    };
                }
                msg.message = result.message;
                acked = true;
                const isInlineOrGroupBotReply = !isBotJid(msg.key.remoteJid ?? undefined) && isBotJid(author);
                const isAnswered = await answerDecrypted(node, () => {
                    if (isInlineOrGroupBotReply) {
                        const isGroupReply = isJidGroup(msg.key.remoteJid ?? undefined);
                        return sendNode({
                            tag: 'ack',
                            attrs: {
                                id: msg.key.id,
                                to: isGroupReply ? msg.key.remoteJid : author,
                                ...(isGroupReply
                                    ? { participant: jidNormalizedUser(author) }
                                    : { recipient: jidNormalizedUser(msg.key.remoteJid) }),
                                class: 'message',
                                type: 'text'
                            }
                        });
                    }
                    return sendReceipt(msg.key.remoteJid, msg.key.participant, [msg.key.id], sendActiveReceipts ? undefined : 'inactive');
                });
                if (!isAnswered && !ws.isOpen && (await arrival.isSentAgain))
                    return;
                cleanMessage(msg, authState.creds.me.id, authState.creds.me.lid);
                await upsertInboundMessage(msg, node.attrs.offline ? 'append' : 'notify');
            });
            slot.release();
            await turn;
        };
        try {
            await decryptAndUpsert();
        }
        catch (error) {
            logger.error({ error, msgId: node.attrs.id }, 'error in handling msmsg');
            if (!acked && ws.isOpen && arrival.connection === endedConnections) {
                await nack('unhandled-error').catch(ackErr => logger.error({ ackErr }, 'failed to ack msmsg after error'));
            }
        }
        finally {
            slot.release();
        }
    };
    const learnMessageUsernames = (node, key) => {
        if (key.remoteJidUsername || key.participantUsername) {
            learnUsernames(getMessageKeyUsernames(key), node.attrs.t);
        }
        if (key.fromMe && isJidBroadcast(node.attrs.from) && !isJidStatusBroadcast(node.attrs.from)) {
            let recipients;
            for (const { attrs } of getBinaryNodeChildren(getBinaryNodeChild(node, 'participants'), 'to')) {
                if (attrs.peer_recipient_username) {
                    ;
                    (recipients ?? (recipients = [])).push({
                        id: attrs.peer_recipient_lid || attrs.jid,
                        username: attrs.peer_recipient_username
                    });
                }
            }
            if (recipients)
                learnUsernames(recipients, node.attrs.t);
        }
    };
    const moveSender = async (pn, lid, known, inbound, connection) => {
        const move = {
            isLeftToNextSocket: () => inbound.isLeftToNextSocket() || (connection !== endedConnections && !loggedOutConnections.has(connection))
        };
        const checkConnection = () => stopIfLeft(move);
        try {
            checkConnection();
            const migrate = signalRepository.migrateSession;
            try {
                const res = inboundMigrations.has(migrate)
                    ? await migrate(pn, lid, move)
                    : await signalRepository.migrateSession(pn, lid);
                if (res?.migrated)
                    sessionMoveCount++;
            }
            catch (err) {
                if (move.isStopped || !known)
                    throw err;
                logger.warn({ err: describeError(err) }, 'failed to move sessions of a known sender');
                return false;
            }
            checkConnection();
            await signalRepository.lidMapping.storeLIDPNMappings([{ lid, pn }], { checkConnection });
            return !move.isStopped;
        }
        catch (err) {
            if (!move.isStopped)
                throw err;
            inbound.isStopped = true;
            return false;
        }
    };
    const sendHistoryReceipt = ({ key }) => sendReceipt(jidNormalizedUser(key.remoteJid), undefined, [key.id], 'hist_sync');
    const pendingHistory = new PendingHistory({
        creds: authState.creds,
        ev,
        logger,
        secrets: messageSecretStore,
        shouldSync: config.shouldSyncHistoryMessage,
        isOwnJid: jid => sameAddress(jid, authState.creds.me?.id) || sameAddress(jid, authState.creds.me?.lid),
        sendReceipt: sendHistoryReceipt,
        upsert: upsertInboundMessage
    });
    const handledMessages = new Map();
    const handleMessage = async (node) => {
        let slot = offlineSlots.get(node);
        const encNode = getBinaryNodeChildren(node, 'enc').find(enc => enc.attrs.type === 'msmsg');
        if (encNode) {
            return handleBotMessage(node, encNode, slot ?? chatOrder.reserve(getNodeChatKey(node), endedConnections));
        }
        const arrival = { connection: endedConnections, isSentAgain };
        const migrationLocks = lidMigrationLocks;
        const connection = slot?.connection ?? endedConnections;
        const inbound = {
            isLeftToNextSocket: () => openMessages.isDestroyed && !loggedOutConnections.has(connection),
            isOffline: !!node.attrs.offline
        };
        const handled = handledMessages.get(connection) ?? { open: 0, stopped: 0 };
        handledMessages.set(connection, handled);
        handled.open++;
        let acked = false;
        try {
            const statusSessionMode = config.getStatusSessionMode?.() ?? 1;
            const { fullMessage: msg, category, author, decrypt, getRetryReason } = decryptMessageNode(node, authState.creds.me.id, authState.creds.me.lid || '', signalRepository, logger, statusSessionMode, inbound);
            learnMessageUsernames(node, msg.key);
            const alt = msg.key.participantAlt || msg.key.remoteJidAlt;
            if (!slot) {
                const chat = getChatKey(msg.key.remoteJid);
                if (alt || !chatOrder.isFree(chat))
                    slot = chatOrder.reserve(chat, connection);
            }
            let skippedMove;
            if (!!alt) {
                await migrationLocks.withLock({ namespace: 'lid-migration', id: alt }, async () => {
                    const primaryJid = msg.key.participant || msg.key.remoteJid;
                    const isAltLid = isLidUser(alt) || isHostedLidUser(alt);
                    const pn = isAltLid ? primaryJid : alt;
                    const lid = isAltLid ? alt : primaryJid;
                    const existing = isAltLid
                        ? await signalRepository.lidMapping.getPNForLID(alt)
                        :
                            await signalRepository.lidMapping.getLIDForPN(alt, { useUSync: false });
                    const known = sameAddress(existing ?? undefined, primaryJid);
                    const pnDecoded = jidDecode(pn);
                    const lidDecoded = jidDecode(lid);
                    const dev = lidDecoded?.device ?? pnDecoded?.device ?? 0;
                    const senderKey = pnDecoded && lidDecoded ? `${pnDecoded.user}:${dev}` : undefined;
                    if (!hasSessionWriteHook && existing === primaryJid)
                        return;
                    if (known && senderKey && migratedSenders.get(senderKey) === lidDecoded.user) {
                        skippedMove = { key: senderKey, pn, lid };
                        return;
                    }
                    if (senderKey)
                        migratedSenders.delete(senderKey);
                    const epoch = sessionWriteEpoch;
                    const isMoveDone = await moveSender(pn, lid, known, inbound, connection);
                    if (isMoveDone &&
                        hasSessionWriteHook &&
                        senderKey &&
                        epoch === sessionWriteEpoch &&
                        !isConnectionOver &&
                        connection === endedConnections) {
                        migratedSenders.set(senderKey, lidDecoded.user);
                    }
                });
                if (inbound.isStopped)
                    return;
            }
            const turnWait = slot?.waitForTurn();
            if (turnWait)
                await turnWait;
            if (inbound.isStopped)
                return;
            const turn = processMessageInTurn(node, msg.key?.remoteJid, arrival, inbound, async (release) => {
                let isWantedHistory;
                const movesBefore = sessionMoveCount;
                await decrypt();
                if (skippedMove &&
                    msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT &&
                    msg.category !== 'peer') {
                    migratedSenders.delete(skippedMove.key);
                    const { pn, lid } = skippedMove;
                    const reason = msg.messageStubParameters?.[0];
                    if (!inbound.hasUsedKey &&
                        reason !== NO_MESSAGE_FOUND_ERROR_TEXT &&
                        reason !== MISSING_KEYS_ERROR_TEXT &&
                        reason !== UNSUPPORTED_STATUS_SESSION_ERROR_TEXT) {
                        await migrationLocks.withLock({ namespace: 'lid-migration', id: alt }, () => moveSender(pn, lid, true, inbound, connection));
                        if (inbound.isStopped)
                            return;
                        if (sessionMoveCount !== movesBefore) {
                            msg.messageStubType = msg.messageStubParameters = undefined;
                            await decrypt();
                        }
                    }
                }
                if (msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT &&
                    msg.messageStubParameters?.[0] === UNSUPPORTED_STATUS_SESSION_ERROR_TEXT) {
                    logger.warn({ msgId: msg.key.id }, 'status session unsupported by configured repository');
                    acked = true;
                    return sendMessageAck(node, NACK_REASONS.UnrecognizedStanza);
                }
                if (msg.messageStubType === proto.WebMessageInfo.StubType.CIPHERTEXT && msg.category !== 'peer') {
                    release();
                    if (msg?.messageStubParameters?.[0] === MISSING_KEYS_ERROR_TEXT) {
                        acked = true;
                        return sendMessageAck(node, NACK_REASONS.ParsingError);
                    }
                    const excludedUnavailableType = getExcludedUnavailableType(node);
                    if (msg.messageStubParameters?.[0] === NO_MESSAGE_FOUND_ERROR_TEXT && excludedUnavailableType) {
                        if (excludedUnavailableType === 'view_once_unavailable_fanout' || excludedUnavailableType === 'view_once') {
                            msg.key.isViewOnce = true;
                        }
                        msg.messageStubParameters = [NO_MESSAGE_FOUND_ERROR_TEXT, excludedUnavailableType];
                        acked = true;
                        await sendMessageAck(node);
                    }
                    else if (msg.messageStubParameters?.[0] === NO_MESSAGE_FOUND_ERROR_TEXT) {
                        const maxStubAge = Math.max(PLACEHOLDER_MAX_AGE_SECONDS, getPlaceholderMaxAgeSeconds());
                        if (isPlaceholderTooOld(msg.messageTimestamp, maxStubAge)) {
                            const messageAge = unixTimestampSeconds() - toNumber(msg.messageTimestamp);
                            logger.debug({ msgId: msg.key.id, messageAge }, 'skipping placeholder resend for old message');
                            acked = true;
                            return sendMessageAck(node);
                        }
                        if (autoPlaceholderResendEnabled &&
                            !isPlaceholderTooOld(msg.messageTimestamp) &&
                            (!msg.key.id || !requestedPlaceholderResends.has(getPlaceholderCacheKey(placeholderResendCache, msg.key)))) {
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
                                logger[isConnectionClosed(err) ? 'debug' : 'warn']({ err: describeError(err), msgId: msg.key.id }, 'failed to request placeholder resend for unavailable message');
                            });
                        }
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
                        const retrySent = await attemptRetryRequest(node, connection, statusSessionMode, msg.statusKind, getRetryReason());
                        acked = true;
                        if (retrySent === false && ws.isOpen && connection === endedConnections) {
                            await sendMessageAck(node);
                        }
                    }
                }
                else {
                    if (msg.key.id && category !== 'peer') {
                        const sender = msg.key.participant ?? msg.key.remoteJid;
                        messageRetryManager?.cancelPendingPhoneRequest(`${msg.key.id}:${sender}`);
                        if (alt)
                            messageRetryManager?.cancelPendingPhoneRequest(`${msg.key.id}:${transferDevice(sender, alt)}`);
                        const resendId = getPlaceholderCacheKey(placeholderResendCache, msg.key);
                        const pending = pendingPlaceholderResends.get(resendId);
                        if (pending)
                            cancelPlaceholderResend(resendId, pending);
                        const armed = ownPlaceholderResendTimers.get(resendId);
                        if (armed)
                            cancelPlaceholderResend(resendId, armed.token);
                    }
                    if (await isBlockedNonAdminMessage(msg)) {
                        logger.debug({ key: msg.key }, 'dropped non-admin message in admin-only group');
                        acked = true;
                        return sendMessageAck(node);
                    }
                    if (msg.isGroupStatus &&
                        msg.key.remoteJid &&
                        msg.key.id &&
                        isJidGroup(msg.key.remoteJid) &&
                        !normalizeMessageContent(msg.message)?.protocolMessage) {
                        rememberGroupStatusId(ev, msg.key.remoteJid, msg.key.id);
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
                            const remoteJid = msg.key.remoteJid ?? undefined;
                            if (isPnUser(remoteJid) ||
                                isLidUser(remoteJid) ||
                                isHostedPnUser(remoteJid) ||
                                isHostedLidUser(remoteJid) ||
                                isJidMetaAI(remoteJid)) {
                                participant = author;
                            }
                        }
                        else if (!sendActiveReceipts) {
                            type = 'inactive';
                        }
                        isWantedHistory = pendingHistory.receive(msg);
                        acked = true;
                        await answerBeforeClose(node, () => sendReceipt(msg.key.remoteJid, participant, [msg.key.id], type, msg.statusKind === 'personal' || msg.statusKind === 'channel' || isGroupStatusStanza(node)
                            ? 'status'
                            : undefined));
                        const isAnyHistoryMsg = getHistoryMsg(msg.message);
                        if (isAnyHistoryMsg) {
                            release();
                            if (!isWantedHistory) {
                                await sendHistoryReceipt(msg).catch(error => logger.error({ error, msgId: msg.key.id }, 'failed to send history sync receipt'));
                            }
                        }
                    }
                    else {
                        acked = true;
                        await answerBeforeClose(node, () => sendMessageAck(node));
                        logger.debug({ key: msg.key }, 'processed newsletter message without receipts');
                    }
                }
                if (msg.message?.conditionalRevealMessage) {
                    await preProcessScheduledMessage(node, msg);
                }
                else if (msg.message?.protocolMessage?.type === proto.Message.ProtocolMessage.Type.MESSAGE_UNSCHEDULE) {
                    const revealKeyId = parseScheduledMessageMeta(node)?.revealKeyId;
                    if (revealKeyId) {
                        await scheduledMessageLocks.mutex(revealKeyId, async () => {
                            const pendingKey = pendingScheduledMessageCacheKey(revealKeyId);
                            if (await scheduledMessageCache.get(pendingKey)) {
                                await scheduledMessageCache.del(pendingKey);
                            }
                            else {
                                await scheduledMessageCache.set(cancelledScheduledMessageCacheKey(revealKeyId), true);
                            }
                        });
                    }
                }
                cleanMessage(msg, authState.creds.me.id, authState.creds.me.lid);
                const upsertType = node.attrs.offline ? 'append' : 'notify';
                if (isWantedHistory)
                    await pendingHistory.process(msg, upsertType);
                else
                    await upsertInboundMessage(msg, upsertType, isWantedHistory);
                maybeAutoImportGroupHistory(msg);
            });
            slot?.release();
            await turn;
        }
        catch (error) {
            if (inbound.isStopped)
                return;
            logger.error({ error: describeError(error), msgId: node.attrs.id, tag: node.tag, type: node.attrs.type }, 'error in handling message');
            if (!acked && ws.isOpen && connection === endedConnections) {
                await sendMessageAck(node, NACK_REASONS.UnhandledError).catch(ackErr => logger.error({ ackErr }, 'failed to ack message after error'));
            }
        }
        finally {
            slot?.release();
            if (inbound.isStopped)
                handled.stopped++;
            if (!--handled.open) {
                handledMessages.delete(connection);
                if (handled.stopped) {
                    logger.info({ messages: handled.stopped }, 'left undecrypted messages for the next socket');
                }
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
            if (infoChild.attrs.username && isLidJid(attrs.from)) {
                learnUsernames([{ id: attrs.from, username: infoChild.attrs.username }], attrs.t);
            }
            const groupInfo = getBinaryNodeChild(infoChild, 'group_info');
            if (groupInfo) {
                const entries = getParticipantUsernames(getAllBinaryNodeChildren(groupInfo));
                if (entries.length) {
                    learnUsernames(entries.filter(({ id }) => isLidJid(id ?? undefined)), attrs.t);
                }
            }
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
            logger.error({ error: describeError(error), msgId: node.attrs.id, child: getAllBinaryNodeChildren(node)[0]?.tag }, 'error in handling call');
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
                logger.warn({ msgId: attrs.id, error: attrs.error }, 'error 463: account restricted or missing tctoken for contact');
                refreshReachoutTimelockOn463();
                const ackFrom = attrs.from;
                if (ackFrom && !inFlight463Recoveries.has(ackFrom)) {
                    inFlight463Recoveries.add(ackFrom);
                    void (async () => {
                        try {
                            const getPNForLID = signalRepository.lidMapping.getPNForLID.bind(signalRepository.lidMapping);
                            const tcStorageJid = await resolveTcTokenJid(ackFrom, getLIDForPN);
                            const issueJid = await resolveIssuanceJid(ackFrom, serverProps.lidTrustedTokenIssueToLid, getLIDForPN, getPNForLID);
                            const result = await issuePrivacyTokens([issueJid], unixTimestampSeconds());
                            await storeIncomingTcTokens(result, tcStorageJid);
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
                logger.warn({ msgId: attrs.id, error: attrs.error, server: jidDecode(attrs.from)?.server }, 'smax-invalid (479): stanza rejected by server — likely stale device session or malformed addressing');
            }
            else {
                logger.warn({ msgId: attrs.id, error: attrs.error, class: attrs.class, type: attrs.type }, 'received error in ack');
            }
            if (ackKey && sentToMissedDevices.has(ackKey))
                return;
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
        flushEvents(ev, logger);
        openMessages.checkDelivered();
        function execTask() {
            return exec(node, false).catch(err => onUnexpectedError(err, identifier));
        }
    };
    const handleStatus = async (node) => {
        const from = node.attrs.from;
        if (!from || (!isJidStatusBroadcast(from) && !isJidGroup(from) && !isJidNewsletter(from))) {
            offlineSlots.get(node)?.release();
            await sendMessageAck(node, NACK_REASONS.ParsingError);
            return;
        }
        await handleMessage(node);
    };
    let reportOfflineEnd;
    let offlineEndTimer;
    const finishOfflineEnd = () => {
        clearTimeout(offlineEndTimer);
        const report = reportOfflineEnd;
        if (!report)
            return;
        reportOfflineEnd = undefined;
        flushEvents(ev, logger);
        report();
    };
    const offlineNodeProcessor = makeOfflineNodeProcessor(new Map([
        ['message', ev.createBufferedFunction(handleMessage)],
        ['status', ev.createBufferedFunction(handleStatus)],
        ['call', ev.createBufferedFunction(handleCall)],
        ['receipt', ev.createBufferedFunction(handleReceipt)],
        ['notification', ev.createBufferedFunction(handleNotification)]
    ]), {
        isWsOpen: () => ws.isOpen,
        onUnexpectedError,
        yieldToEventLoop: nextTurn,
        yieldAgain: () => new Promise(resolve => setImmediate(resolve)),
        onEmpty: finishOfflineEnd
    });
    ws.on('offline-end', (report) => {
        if (!offlineNodeProcessor.isProcessing)
            return report();
        reportOfflineEnd = report;
        clearTimeout(offlineEndTimer);
        offlineEndTimer = setTimeout(() => {
            logger.warn('waiting messages took too long to finish, reporting the end of catch-up');
            try {
                finishOfflineEnd();
            }
            catch (err) {
                onUnexpectedError(err, 'reporting the end of catch-up');
            }
        }, MAX_OFFLINE_END_WAIT_MS);
    });
    const getNodeChatKey = (node) => {
        const from = node.attrs.from;
        if (!from)
            return '__no-chat__';
        if (isJidGroup(from) || isJidBroadcast(from) || isJidNewsletter(from)) {
            return getChatKey(from);
        }
        if (isJidMetaAI(from) || (isBotJid(from) && Boolean(getBinaryNodeChild(node, 'bot')))) {
            const metaAttrs = getBinaryNodeChild(node, 'meta')?.attrs;
            const targetChat = metaAttrs?.target_chat_jid_lid || metaAttrs?.target_chat_jid;
            return getChatKey(targetChat || from);
        }
        const recipient = node.attrs.recipient;
        if (recipient) {
            const isLid = isLidUser(from) || isHostedLidUser(from);
            const isFromMe = areJidsSameUser(from, isLid ? authState.creds.me?.lid : authState.creds.me?.id);
            if (isFromMe) {
                return getChatKey(recipient);
            }
        }
        return getChatKey(from);
    };
    const processNode = async (type, node, identifier, exec) => {
        const from = node.attrs.from;
        let ignoreJid = from;
        if ((type === 'receipt' || type === 'message') && from) {
            const attrs = node.attrs;
            const senderJid = type === 'receipt' ? attrs.participant || from : from;
            const isLid = isLidUser(senderJid) || isHostedLidUser(senderJid);
            const isNodeFromMe = areJidsSameUser(senderJid, isLid ? authState.creds.me?.lid : authState.creds.me?.id);
            if (type === 'receipt') {
                ignoreJid = !isNodeFromMe || isJidGroup(from) || isJidBroadcast(from) ? from : attrs.recipient;
            }
            else if (isNodeFromMe) {
                if (attrs.category === 'peer') {
                    ignoreJid = undefined;
                }
                else if (attrs.recipient) {
                    ignoreJid = attrs.recipient;
                }
            }
            else if (isJidMetaAI(from) || (isBotJid(from) && Boolean(getBinaryNodeChild(node, 'bot')))) {
                const metaAttrs = getBinaryNodeChild(node, 'meta')?.attrs;
                const targetChat = metaAttrs?.target_chat_jid_lid || metaAttrs?.target_chat_jid;
                if (targetChat && !shouldIgnoreJid(from)) {
                    ignoreJid = jidNormalizedUser(targetChat);
                }
            }
        }
        if (ignoreJid && ignoreJid !== S_WHATSAPP_NET && shouldIgnoreJid(ignoreJid)) {
            await sendMessageAck(node);
            return;
        }
        if (type === 'call') {
            callHandlerAcks.set(node, runCallStanzaHandler(node));
        }
        const isOffline = !!node.attrs.offline;
        if (isOffline) {
            if (type === 'message' || type === 'status') {
                offlineSlots.set(node, chatOrder.reserve(getNodeChatKey(node), endedConnections));
            }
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
            await upsertInboundMessage(protoMsg, call.offline ? 'append' : 'notify');
        }
    });
    let lastTcTokenPruneTs = 0;
    const inFlight463Recoveries = new Set();
    const REACHOUT_TIMELOCK_REFRESH_COOLDOWN_MS = 60000;
    let inFlightReachoutTimelockRefresh = false;
    let lastReachoutTimelockRefreshTs;
    const refreshReachoutTimelockOn463 = () => {
        const now = Date.now();
        if (inFlightReachoutTimelockRefresh ||
            (lastReachoutTimelockRefreshTs !== undefined &&
                now - lastReachoutTimelockRefreshTs < REACHOUT_TIMELOCK_REFRESH_COOLDOWN_MS)) {
            return;
        }
        inFlightReachoutTimelockRefresh = true;
        lastReachoutTimelockRefreshTs = now;
        void fetchAccountReachoutTimelock()
            .catch(err => logger.warn({ err }, 'failed to fetch reachout timelock'))
            .finally(() => {
            inFlightReachoutTimelockRefresh = false;
        });
    };
    ev.on('connection.update', ({ isOnline, connection, receivedPendingNotifications }) => {
        if (receivedPendingNotifications)
            pendingHistory.onCaughtUp();
        if (connection === 'open') {
            pendingHistory.onLogin();
            if (tcTokenIndexDirty && !tcTokenIndexTimer && !tcTokenIndexSave)
                scheduleTcTokenIndexSave();
            try {
                if (authState.creds.accountSyncCounter)
                    ev.flush();
            }
            catch (err) {
                logger.error({ err }, 'a listener failed on buffered events');
            }
            offlineNodeProcessor.start();
        }
        if (typeof isOnline !== 'undefined') {
            sendActiveReceipts = isOnline;
            logger.trace(`sendActiveReceipts set to "${sendActiveReceipts}"`);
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
    registerSocketEndHandler(error => {
        chatOrder.releaseAll();
        newsletterServerIds.clear();
        fallbackBaseKeys.clear();
        firstRetryReplacements.clear();
        sentMessageRecipients.clear();
        migratedSenders.clear();
        for (const [msgId, token] of pendingPlaceholderResends) {
            cancelPlaceholderResend(msgId, token);
        }
        for (const [msgId, { token }] of ownPlaceholderResendTimers) {
            cancelPlaceholderResend(msgId, token);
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
        return finishTcTokenIndex(error);
    });
    registerConnectionEndHandler(error => {
        const isLoggedOut = error?.output?.statusCode === DisconnectReason.loggedOut;
        isConnectionOver = true;
        chatOrder.releaseAll();
        lidMigrationLocks = makeLockManager();
        migratedSenders.clear();
        for (const finish of pendingReceipts)
            finish();
        reportOfflineEnd = undefined;
        clearTimeout(offlineEndTimer);
        offlineNodeProcessor.clear(node => !!callHandlerAcks.get(node) || !!isJidNewsletter(node.attrs.from));
        setSentAgain?.(!isLoggedOut);
        if (isLoggedOut)
            loggedOutConnection = endedConnections - 1;
        pendingHistory.onConnectionEnd(isLoggedOut);
        requestedPlaceholderResends.clear();
        sendActiveReceipts = false;
        passkeyRequiredNotified = false;
        lastReachoutTimelockRefreshTs = undefined;
        const messages = openMessages.endConnection();
        const index = finishTcTokenIndex(error);
        return index ? Promise.all([messages, index]).then(() => { }) : messages;
    });
    registerConnectionEndHandler(() => messageSecretStore.finish());
    async function pruneExpiredTcTokens() {
        if (isConnectionOver || openMessages.isDestroyed)
            return;
        const controller = (tcTokenAbort ?? (tcTokenAbort = new AbortController()));
        const stopped = () => controller !== tcTokenAbort || controller.signal.aborted || isConnectionOver || openMessages.isDestroyed;
        try {
            const persisted = await readTcTokenIndex(authState.keys);
            if (stopped())
                return;
            for (const jid of persisted)
                tcTokenKnownJids.add(jid);
            if (!tcTokenKnownJids.size)
                return;
            const jids = [...tcTokenKnownJids];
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
                const peerTokenExpired = hasPeerToken && canDeleteTcToken(entry.timestamp, serverProps.tcTokenLifetime);
                const hasSenderTs = entry.senderTimestamp !== undefined;
                const senderTsExpired = hasSenderTs && canDeleteTcToken(entry.senderTimestamp, serverProps.tcTokenSentLifetime);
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
            if (!mutated || stopped())
                return;
            await trackTcTokenWrite(Promise.resolve(authState.keys.set({
                tctoken: {
                    ...writes,
                    [TC_TOKEN_INDEX_KEY]: {
                        token: Buffer.from(JSON.stringify([...survivors]))
                    }
                }
            })));
            if (controller.signal.aborted)
                return;
            tcTokenKnownJids.clear();
            for (const jid of survivors)
                tcTokenKnownJids.add(jid);
            logger.debug({ mutated, remaining: survivors.size }, 'pruned expired tctokens');
        }
        catch (err) {
            logger.warn({ err: err?.message }, 'failed to prune expired tctokens');
        }
    }
    const { logout } = sock;
    return Object.assign(sock, {
        logout: (msg) => pendingHistory.logout(() => logout(msg)),
        sendMessageAck,
        sendRetryRequest: authState.keys.lidLayout ? afterTransaction(authState.keys, sendRetryRequest) : sendRetryRequest,
        rejectCall,
        setCallStanzaHandler,
        fetchMessageHistory,
        fetchRecentConversations,
        requestPlaceholderResend,
        importGroupHistoryBundle,
        messageRetryManager
    });
};
