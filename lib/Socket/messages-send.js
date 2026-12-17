import { getGroupSendCache } from '../Utils/group-send-cache.js';
import NodeCache from '@cacheable/node-cache';
import { Boom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { promises as fs } from 'fs';
import { proto } from 'protococktail';
import { DEFAULT_CACHE_TTLS, WA_DEFAULT_EPHEMERAL } from '../Defaults/index.js';
import { DisconnectReason, WAMessageStatus } from '../Types/index.js';
import { messageAssociationTypes } from '../Types/MessageAssociation.js';
import { aggregateMessageKeysNotFromMe, assertMediaContent, assertMeId, bindWaitForEvent, decryptMediaRetryData, downloadContentFromMessage, downloadMediaMessage, encodeNewsletterMessage, encodeSignedDeviceIdentity, encodeWAMessage, encryptMediaRetryRequest, extractDeviceJids, extractMessageContent, generateMessageIDV2, generateParticipantHashV2, generateStatusMentionMessage, generateWAMessage, generateWAMessageFromContent, getContentType, getStatusCodeForMediaRetry, getStatusMentionMetaAttrs, getUrlFromDirectPath, getWAUploadToServer, hasGroupStatusWrapper, MAX_STATUS_MENTIONS, MessageRetryManager, normalizeMessageContent, parseAndInjectE2ESessions, promiseTimeout, runDetached, toNumber, unixTimestampSeconds } from '../Utils/index.js';
import { buildGroupHistoryReportingNode, buildPollAddOptionLists, compressGroupHistory, encodeGroupHistory, generateGroupHistoryReportingTokens, GROUP_HISTORY_MAX_DOWNLOAD_BYTES, GROUP_HISTORY_MAX_INFLATED_BYTES, GROUP_HISTORY_MAX_RECORDS, GROUP_HISTORY_MIMETYPE, GROUP_HISTORY_TIME_LIMIT_SECONDS, isExpiredDisappearingMessage, selectGroupHistoryMessages, selectOutOfWindowPinnedMessages, toGroupHistoryWebMessageInfo } from '../Utils/group-history.js';
import { getBizNodeForMessage } from '../Utils/interactive-messages.js';
import { getUrlInfo } from '../Utils/link-preview.js';
import { makeKeyedMutex, makeMutex } from '../Utils/make-mutex.js';
import { encryptedStream } from '../Utils/messages-media.js';
import { isSameNewsletterUpload, newsletterMediaHandles } from '../Utils/newsletter-media.js';
import { getMessageReportingToken, shouldIncludeReportingToken } from '../Utils/reporting-utils.js';
import { buildScheduledMessageMetaNode, encryptScheduledMessage, getUnschedulableReason, pendingScheduledMessageCacheKey, SCHEDULED_MESSAGE_LIMIT_NACK_CODE, SCHEDULED_MESSAGE_RETENTION_SECONDS, sentScheduledMessageCacheKey } from '../Utils/scheduled-messages.js';
import { issueTcTokenIfNeeded, isTcTokenExpired, resolveTcTokenJid } from '../Utils/tc-token-utils.js';
import { areJidsSameUser, assertNodeErrorFree, getBinaryNodeChild, isHostedLidUser, isHostedPnUser, isJidBot, isJidBroadcast, isJidGroup, isJidNewsletter, isJidStatusBroadcast, isLidUser, isPnUser, jidDecode, jidEncode, jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { USyncQuery, USyncUser } from '../WAUSync/index.js';
import { makeNewsletterSocket } from './newsletter.js';
const { AssociationType } = proto.MessageAssociation;
const NEWSLETTER_MEDIA_TYPES = new Set([
    'audio',
    'collection',
    'document',
    'gif',
    'image',
    'ptt',
    'ptv',
    'sticker',
    'url',
    'vcard',
    'video'
]);
const newsletterAssociationTypes = {
    [AssociationType.MEDIA_POLL]: 'media_poll',
    [AssociationType.HD_IMAGE_DUAL_UPLOAD]: 'hd_image_dual_upload',
    [AssociationType.HD_VIDEO_DUAL_UPLOAD]: 'hd_video_dual_upload',
    [AssociationType.HEVC_VIDEO_DUAL_UPLOAD]: 'hevc_video_dual_upload'
};
const HIDDEN_SECRET_ENC_TYPES = new Set([
    proto.Message.SecretEncryptedMessage.SecretEncType.EVENT_EDIT,
    proto.Message.SecretEncryptedMessage.SecretEncType.MESSAGE_EDIT
]);
const HIDDEN_PROTOCOL_TYPES = new Set([
    proto.Message.ProtocolMessage.Type.EPHEMERAL_SYNC_RESPONSE,
    proto.Message.ProtocolMessage.Type.REQUEST_WELCOME_MESSAGE,
    proto.Message.ProtocolMessage.Type.GROUP_MEMBER_LABEL_CHANGE
]);
const shouldHideDecryptFail = (message) => {
    const content = normalizeMessageContent(message);
    if (!content) {
        return false;
    }
    const protocol = content.protocolMessage;
    return !!(content.reactionMessage ||
        content.encReactionMessage ||
        content.pollUpdateMessage?.vote ||
        content.keepInChatMessage ||
        content.editedMessage ||
        content.pinInChatMessage ||
        content.botInvokeMessage?.message?.protocolMessage?.type ===
            proto.Message.ProtocolMessage.Type.REQUEST_WELCOME_MESSAGE ||
        content.encEventResponseMessage ||
        (typeof content.secretEncryptedMessage?.secretEncType === 'number' &&
            HIDDEN_SECRET_ENC_TYPES.has(content.secretEncryptedMessage.secretEncType)) ||
        content.messageHistoryNotice ||
        content.statusNotificationMessage ||
        (protocol &&
            (protocol.editedMessage || (typeof protocol.type === 'number' && HIDDEN_PROTOCOL_TYPES.has(protocol.type)))));
};
const isViewOnceMedia = (message) => {
    const inner = message.ephemeralMessage?.message ?? message;
    const wrapped = (inner.viewOnceMessage || inner.viewOnceMessageV2 || inner.viewOnceMessageV2Extension)?.message;
    return !!(wrapped?.imageMessage || wrapped?.videoMessage || wrapped?.ptvMessage || wrapped?.audioMessage);
};
const MAX_ENC_MEDIA_TYPE_DEPTH = 10;
/**
 * The `mediatype` attribute of `<enc>`, following WA Web's mediaTypeFromProtobuf
 * (WAWebBackendJobsCommon). WA Web passes it the whole message and unwraps view once,
 * ephemeral, document with caption and the other containers before picking the type.
 * viewOnceMessageV2 and liveLocationMessage are not in WA Web's list, which never sends
 * them; they are kept here because Baileys can send them. WA Web also tags link previews
 * as `url`, but sends them with stanza type `media`; that pair is left for a separate change.
 */
/** a `scheduledTimestamp` option in unix seconds, or 0 when it is not a valid time */
const toScheduledSeconds = (value) => {
    const seconds = value instanceof Date ? Math.floor(value.getTime() / 1000) : Math.floor(Number(value));
    return Number.isSafeInteger(seconds) && seconds > 0 ? seconds : 0;
};
const getEncMediaType = (message, depth = 0) => {
    if (!message || depth > MAX_ENC_MEDIA_TYPE_DEPTH) {
        return undefined;
    }
    const wrapped = message.deviceSentMessage ||
        message.ephemeralMessage ||
        message.groupMentionedMessage ||
        message.viewOnceMessageV2Extension ||
        message.viewOnceMessage ||
        message.viewOnceMessageV2 ||
        message.documentWithCaptionMessage ||
        message.spoilerMessage ||
        message.botInvokeMessage ||
        message.associatedChildMessage ||
        message.pollCreationOptionImageMessage;
    if (wrapped) {
        return getEncMediaType(wrapped.message, depth + 1);
    }
    if (message.imageMessage)
        return 'image';
    if (message.instantImageMessage)
        return 'instant_image';
    if (message.instantVideoMessage)
        return 'instant_video';
    if (message.stickerMessage)
        return 'sticker';
    if (message.stickerPackMessage || message.audioStickerPackMessage)
        return 'sticker_pack';
    if (message.lottieStickerMessage || message.audioStickerMessage)
        return 'sticker';
    if (message.locationMessage)
        return message.locationMessage.isLive ? 'livelocation' : 'location';
    if (message.liveLocationMessage)
        return 'livelocation';
    if (message.contactMessage)
        return 'vcard';
    if (message.contactsArrayMessage)
        return 'contact_array';
    if (message.documentMessage)
        return 'document';
    if (message.audioMessage)
        return message.audioMessage.ptt ? 'ptt' : 'audio';
    if (message.videoMessage)
        return message.videoMessage.gifPlayback ? 'gif' : 'video';
    if (message.ptvMessage)
        return 'ptv';
    if (message.buttonsResponseMessage)
        return 'buttons_response';
    if (message.listMessage)
        return 'list';
    if (message.listResponseMessage)
        return 'list_response';
    if (message.orderMessage)
        return 'order';
    if (message.productMessage)
        return 'product';
    if (message.groupInviteMessage || message.eventInviteMessage)
        return 'url';
    if (message.interactiveResponseMessage)
        return 'native_flow_response';
    if (message.messageHistoryBundle)
        return 'group_history';
    if (message.musicMessage)
        return 'music';
    if (message.albumMessage)
        return 'collection';
    const container = message.questionMessage || message.questionReplyMessage || message.newsletterAdminProfileMessage;
    return container ? getEncMediaType(container.message, depth + 1) : undefined;
};
const getNewsletterMediaPayload = (message) => {
    const key = getContentType(message);
    const payload = key && message[key];
    return payload && typeof payload === 'object' ? payload : undefined;
};
const associateMessage = (message, associationType, parentKey, isNewsletterMutation, jid) => {
    const edit = message.message?.protocolMessage;
    const attachToEdit = associationType !== AssociationType.MEDIA_ALBUM &&
        (isNewsletterMutation || (associationType === AssociationType.MEDIA_POLL && !!edit?.editedMessage));
    const child = attachToEdit ? edit?.editedMessage : message.message;
    if (!child)
        return;
    const { messageContextInfo, ...payload } = child;
    const childContext = {
        ...messageContextInfo,
        messageAssociation: { associationType, parentMessageKey: parentKey }
    };
    if (associationType === AssociationType.MEDIA_POLL) {
        const wrapped = { pollCreationOptionImageMessage: { message: payload }, messageContextInfo: childContext };
        if (attachToEdit && edit) {
            edit.editedMessage = wrapped;
        }
        else {
            message.message = wrapped;
        }
    }
    else if (associationType === AssociationType.HD_IMAGE_DUAL_UPLOAD && !isJidNewsletter(jid)) {
        message.message = { associatedChildMessage: { message: payload }, messageContextInfo: childContext };
    }
    else {
        child.messageContextInfo = childContext;
    }
};
export const newsletterAckKey = (jid, id) => JSON.stringify([jid, id]);
export const messageAckKey = (jid, id) => newsletterAckKey(isJidNewsletter(jid) ? jid : jidNormalizedUser(jid), id);
export const makeMessagesSocket = (config, pendingMessageAcks = new Map(), newsletterServerIds) => {
    const { logger, linkPreviewImageThumbnailWidth, generateHighQualityLinkPreview, options: httpRequestOptions, patchMessageBeforeSending, cachedGroupMetadata, enableRecentMessageCache, recentMessageCache, maxMsgRetryCount } = config;
    const sock = makeNewsletterSocket(config);
    const { ev, authState, messageMutex, signalRepository, upsertMessage, query, fetchPrivacySettings, sendNode, groupMetadata, groupToggleEphemeral, registerSocketEndHandler, registerConnectionEndHandler, refreshMediaConn, getMediaHost, messageSecretStore } = sock;
    const getLIDForPN = signalRepository.lidMapping.getLIDForPN.bind(signalRepository.lidMapping);
    const userDevicesCache = config.userDevicesCache ||
        new NodeCache({
            stdTTL: DEFAULT_CACHE_TTLS.USER_DEVICES,
            useClones: false
        });
    const devicesMutex = makeMutex();
    /** scheduled messages waiting to be revealed or posted, and reveal keys that came before their message */
    const scheduledMessageCache = config.scheduledMessageCache ||
        new NodeCache({
            stdTTL: SCHEDULED_MESSAGE_RETENTION_SECONDS,
            useClones: false
        });
    // Initialize message retry manager if enabled
    const messageRetryManager = enableRecentMessageCache
        ? new MessageRetryManager(logger, maxMsgRetryCount, recentMessageCache)
        : null;
    const encryptionMutex = makeKeyedMutex();
    const groupRelayMutex = makeKeyedMutex();
    const sendReceipt = async (jid, participant, messageIds, type,
    receiptClass) => {
        if (!messageIds || messageIds.length === 0) {
            throw new Boom('missing ids in receipt');
        }
        const node = {
            tag: 'receipt',
            attrs: {
                id: messageIds[0]
            }
        };
        if (receiptClass) {
            node.attrs.class = receiptClass;
        }
        const isReadReceipt = type === 'read' || type === 'read-self';
        if (isReadReceipt) {
            node.attrs.t = unixTimestampSeconds().toString();
        }
        if (type === 'sender' && (isPnUser(jid) || isLidUser(jid) || isHostedPnUser(jid) || isHostedLidUser(jid))) {
            node.attrs.recipient = jidNormalizedUser(jid);
            node.attrs.to = participant;
        }
        else {
            node.attrs.to = jid;
            if (participant) {
                node.attrs.participant = participant;
            }
        }
        if (type) {
            node.attrs.type = type;
        }
        if (receiptClass) {
            node.attrs.class = receiptClass;
        }
        const remainingMessageIds = messageIds.slice(1);
        if (remainingMessageIds.length) {
            node.content = [
                {
                    tag: 'list',
                    attrs: {},
                    content: remainingMessageIds.map(id => ({
                        tag: 'item',
                        attrs: { id }
                    }))
                }
            ];
        }
        logger.debug({ attrs: node.attrs, messageIds }, 'sending receipt for messages');
        await sendNode(node);
    };
    const sendReceipts = async (keys, type) => {
        const recps = aggregateMessageKeysNotFromMe(keys);
        for (const { jid, participant, messageIds } of recps) {
            await sendReceipt(jid, participant, messageIds, type);
        }
    };
    const readMessages = async (keys) => {
        const privacySettings = await fetchPrivacySettings();
        const readType = privacySettings.readreceipts === 'all' ? 'read' : 'read-self';
        await sendReceipts(keys, readType);
    };
    const groupSendCache = getGroupSendCache(groupMetadata);
    const getGroupMetadataForSend = async (jid, allowCache = false) => {
        if (allowCache && !groupSendCache && cachedGroupMetadata) {
            const cached = await cachedGroupMetadata(jid);
            if (cached?.id === jid && Array.isArray(cached.participants))
                return cached;
        }
        const metadata = await groupMetadata(jid);
        if (metadata.id !== jid)
            throw new Boom('Invalid group metadata response: unexpected group id', { data: metadata.id });
        return metadata;
    };
    const resolveGroupDirectRecipients = (receivers, participants) => {
        const byUser = new Map();
        const add = (jid, id) => {
            const user = jidDecode(jid)?.user;
            if (user && !byUser.has(user))
                byUser.set(user, id);
        };
        for (const { id, lid, phoneNumber } of participants) {
            add(id, id);
            if (lid)
                add(lid, id);
            if (phoneNumber)
                add(phoneNumber, id);
        }
        const result = new Set();
        const departed = [];
        for (const receiver of receivers) {
            const id = byUser.get(jidDecode(receiver)?.user);
            if (id)
                result.add(jidNormalizedUser(id));
            else
                departed.push(receiver);
        }
        return { recipients: [...result], departed };
    };
    const parseDeviceJids = jids => {
        const explicit = [];
        const jidsWithUser = [];
        const usersToFetch = [];
        for (const jid of jids) {
            const decoded = jidDecode(jid);
            const user = decoded?.user;
            const device = decoded?.device;
            const isExplicitDevice = typeof device === 'number' && device >= 0;
            if (isExplicitDevice && user) {
                explicit.push({
                    user,
                    device,
                    jid
                });
                continue;
            }
            const server = decoded?.server;
            const normalized = decoded ? jidEncode(user, server === 'c.us' ? 's.whatsapp.net' : server) : '';
            jidsWithUser.push({ jid: normalized, user });
            if (user)
                usersToFetch.push(user);
        }
        return { explicit, jidsWithUser, usersToFetch };
    };
    const getUSyncDevices = async (jids, useCache, ignoreZeroDevices) =>
        resolveDevices(parseDeviceJids(jids), useCache, ignoreZeroDevices);
    const resolveDevices = async ({ explicit, jidsWithUser, usersToFetch }, useCache, ignoreZeroDevices) => {
        const deviceResults = explicit.map(device => ({ ...device }));
        if (!useCache) {
            logger.debug('not using cache for devices');
        }
        const toFetch = [];
        let mgetDevices;
        if (useCache && userDevicesCache.mget) {
            mgetDevices = await userDevicesCache.mget(usersToFetch.slice());
        }
        for (const { jid, user } of jidsWithUser) {
            if (useCache) {
                const devices = mgetDevices?.[user] ||
                    (userDevicesCache.mget ? undefined : (await userDevicesCache.get(user)));
                if (devices) {
                    for (const d of devices)
                        deviceResults.push({ ...d, jid: jidEncode(d.user, d.server, d.device) });
                    logger.trace({ user }, 'using cache for devices');
                }
                else {
                    toFetch.push(jid);
                }
            }
            else {
                toFetch.push(jid);
            }
        }
        if (!toFetch.length) {
            return deviceResults;
        }
        const requestedLidUsers = new Set();
        for (const jid of toFetch) {
            if (isLidUser(jid) || isHostedLidUser(jid)) {
                const user = jidDecode(jid)?.user;
                if (user)
                    requestedLidUsers.add(user);
            }
        }
        const query = new USyncQuery().withContext('message').withDeviceProtocol().withLIDProtocol();
        for (const jid of toFetch) {
            query.withUser(new USyncUser().withId(jid));
        }
        const result = await sock.executeUSyncQuery(query);
        if (result) {
            const lidResults = result.list.filter(a => !!a.lid);
            if (lidResults.length > 0) {
                logger.trace('Storing LID maps from device call');
                const pairs = lidResults.map(a => ({ lid: a.lid, pn: a.id }));
                const byPn = pairs.map(({ lid, pn }) => isLidUser(lid) || isHostedLidUser(lid) ? { lid, pn } : { lid: pn, pn: lid });
                const knownLidUserByPnUser = new Map();
                const existing = await signalRepository.lidMapping.getLIDsForPNs(byPn.map(p => p.pn), { useUSync: false });
                for (const { pn, lid } of existing || []) {
                    const pnUser = jidDecode(pn)?.user;
                    const lidUser = jidDecode(lid)?.user;
                    if (pnUser && lidUser)
                        knownLidUserByPnUser.set(pnUser, lidUser);
                }
                await signalRepository.lidMapping.storeLIDPNMappings(pairs);
                const newLids = [];
                const knownLids = [];
                for (const [i, { lid, pn }] of byPn.entries()) {
                    const pnUser = jidDecode(pn)?.user;
                    const lidUser = jidDecode(lid)?.user;
                    if (pnUser && lidUser && knownLidUserByPnUser.get(pnUser) === lidUser) {
                        knownLids.push(pairs[i].lid);
                    }
                    else {
                        newLids.push(pairs[i].lid);
                    }
                }
                if (newLids.length) {
                    try {
                        await assertSessions(newLids, true);
                    }
                    catch (err) {
                        logger.warn({ err, count: newLids.length }, 'failed to assert sessions for newly mapped LIDs');
                    }
                }
                if (knownLids.length) {
                    try {
                        await assertSessions(knownLids);
                    }
                    catch (err) {
                        logger.warn({ err, count: knownLids.length }, 'failed to assert sessions for known LIDs');
                    }
                }
            }
            const extracted = extractDeviceJids(result?.list, authState.creds.me.id, authState.creds.me.lid, ignoreZeroDevices);
            const deviceMap = {};
            for (const item of extracted) {
                deviceMap[item.user] = deviceMap[item.user] || [];
                deviceMap[item.user]?.push(item);
            }
            for (const [user, userDevices] of Object.entries(deviceMap)) {
                const isLidUser = requestedLidUsers.has(user);
                for (const item of userDevices) {
                    const finalJid = isLidUser
                        ? jidEncode(user, item.server, item.device)
                        : jidEncode(item.user, item.server, item.device);
                    deviceResults.push({
                        ...item,
                        jid: finalJid
                    });
                    logger.debug({
                        user: item.user,
                        device: item.device,
                        finalJid,
                        usedLid: isLidUser
                    }, 'Processed device with LID priority');
                }
            }
            await devicesMutex.mutex(async () => {
                if (userDevicesCache.mset) {
                    await userDevicesCache.mset(Object.entries(deviceMap).map(([key, value]) => ({ key, value })));
                }
                else {
                    for (const key in deviceMap) {
                        if (deviceMap[key])
                            await userDevicesCache.set(key, deviceMap[key]);
                    }
                }
            });
            const userDeviceUpdates = {};
            for (const [userId, devices] of Object.entries(deviceMap)) {
                if (devices && devices.length > 0) {
                    userDeviceUpdates[userId] = devices.map(d => d.device?.toString() || '0');
                }
            }
            if (Object.keys(userDeviceUpdates).length > 0) {
                try {
                    await authState.keys.set({ 'device-list': userDeviceUpdates });
                    logger.debug({ userCount: Object.keys(userDeviceUpdates).length }, 'stored user device lists for bulk migration');
                }
                catch (error) {
                    logger.warn({ error }, 'failed to store user device lists');
                }
            }
        }
        return deviceResults;
    };
    const updateMemberLabel = (jid, memberLabel) => {
        return relayMessage(jid, {
            protocolMessage: {
                type: proto.Message.ProtocolMessage.Type.GROUP_MEMBER_LABEL_CHANGE,
                memberLabel: {
                    label: memberLabel?.slice(0, 30),
                    labelTimestamp: unixTimestampSeconds()
                }
            }
        }, {
            additionalNodes: [
                {
                    tag: 'meta',
                    attrs: {
                        tag_reason: 'user_update',
                        appdata: 'member_tag'
                    },
                    content: undefined
                }
            ]
        });
    };
    const assertSessions = async (jids, force) => {
        let didFetchNewSession = false;
        const uniqueJids = [...new Set(jids)];
        const jidsRequiringFetch = [];
        logger.debug({ jids }, 'assertSessions call with jids');
        for (const jid of uniqueJids) {
            if (!force) {
                const sessionValidation = await signalRepository.validateSession(jid);
                if (sessionValidation.exists) {
                    continue;
                }
            }
            jidsRequiringFetch.push(jid);
        }
        if (jidsRequiringFetch.length) {
            const wireJids = [
                ...jidsRequiringFetch.filter(jid => !!isLidUser(jid) || !!isHostedLidUser(jid)),
                ...((await signalRepository.lidMapping.getLIDsForPNs(jidsRequiringFetch.filter(jid => !!isPnUser(jid) || !!isHostedPnUser(jid)))) || []).map(a => a.lid)
            ];
            logger.debug({ jidsRequiringFetch, wireJids }, 'fetching sessions');
            const result = await query({
                tag: 'iq',
                attrs: {
                    xmlns: 'encrypt',
                    type: 'get',
                    to: S_WHATSAPP_NET
                },
                content: [
                    {
                        tag: 'key',
                        attrs: {},
                        content: wireJids.map(jid => {
                            const attrs = { jid };
                            if (force)
                                attrs.reason = 'identity';
                            return { tag: 'user', attrs };
                        })
                    }
                ]
            });
            await parseAndInjectE2ESessions(result, signalRepository);
            didFetchNewSession = true;
        }
        return didFetchNewSession;
    };
    const assertSessionsForSend = async (jids) => {
        try {
            await assertSessions(jids);
            return undefined;
        }
        catch (err) {
            logger.warn({ err, count: jids.length }, 'could not fetch every session, sending to the devices that have one');
            return err;
        }
    };
    const sendPeerDataOperationMessage = async (pdoMessage) => {
        if (!authState.creds.me?.id) {
            throw new Boom('Not authenticated');
        }
        const protocolMessage = {
            protocolMessage: {
                peerDataOperationRequestMessage: pdoMessage,
                type: proto.Message.ProtocolMessage.Type.PEER_DATA_OPERATION_REQUEST_MESSAGE
            }
        };
        const meJid = jidNormalizedUser(authState.creds.me.id);
        const msgId = await relayMessage(meJid, protocolMessage, {
            additionalAttributes: {
                category: 'peer',
                push_priority: 'high_force'
            },
            additionalNodes: [
                {
                    tag: 'meta',
                    attrs: { appdata: 'default' }
                }
            ]
        });
        return msgId;
    };
    const isOwnDevice = (deviceJid) => {
        const meLid = authState.creds.me?.lid;
        return isLidUser(deviceJid) || isHostedLidUser(deviceJid)
            ? !!meLid && areJidsSameUser(deviceJid, meLid)
            : areJidsSameUser(deviceJid, authState.creds.me.id);
    };
    const createParticipantNodes = async (recipientJids, message, extraAttrs, dsmMessage,
    optional = false) => {
        if (!recipientJids.length) {
            return { nodes: [], shouldIncludeDeviceIdentity: false };
        }
        const patched = await patchMessageBeforeSending(message, recipientJids);
        const patchedMessages = Array.isArray(patched)
            ? patched.map(item => {
                const { recipientJid, ...rest } = item;
                const legacy = item.message;
                return { recipientJid, message: legacy && typeof legacy === 'object' ? legacy : rest };
            })
            : recipientJids.map(jid => ({ recipientJid: jid, message: patched }));
        let shouldIncludeDeviceIdentity = false;
        const meId = authState.creds.me.id;
        const meLid = authState.creds.me?.lid;
        const failures = [];
        const encryptionPromises = patchedMessages.map(async ({ recipientJid: jid, message: patchedMessage }) => {
            try {
                if (!jid)
                    return null;
                let msgToEncrypt = patchedMessage;
                if (dsmMessage) {
                    const isExactSenderDevice = jid === meId || (meLid && jid === meLid);
                    if (isOwnDevice(jid) && !isExactSenderDevice) {
                        msgToEncrypt = dsmMessage;
                        logger.debug({ jid }, 'Using DSM for own device');
                    }
                }
                const bytes = encodeWAMessage(msgToEncrypt);
                const mutexKey = jid;
                const node = await encryptionMutex.mutex(mutexKey, async () => {
                    const { type, ciphertext } = await signalRepository.encryptMessage({ jid, data: bytes });
                    if (type === 'pkmsg') {
                        shouldIncludeDeviceIdentity = true;
                    }
                    return {
                        tag: 'to',
                        attrs: { jid },
                        content: [
                            {
                                tag: 'enc',
                                attrs: { v: '2', type, ...(extraAttrs || {}) },
                                content: ciphertext
                            }
                        ]
                    };
                });
                return node;
            }
            catch (err) {
                failures.push({ jid, cause: err });
                logger.error({ jid, err }, 'Failed to encrypt for recipient');
                return null;
            }
        });
        const nodes = (await Promise.all(encryptionPromises)).filter(node => node !== null);
        if (nodes.length === 0 && !optional) {
            throw new Boom('All encryptions failed', {
                statusCode: 500,
                data: {
                    failed: failures.map(f => ({ jid: f.jid, error: String(f.cause) })),
                    firstCause: failures[0]?.cause ? String(failures[0].cause) : undefined
                }
            });
        }
        if (failures.length > 0) {
            logger.warn({
                succeededCount: nodes.length,
                failedCount: failures.length,
                failed: failures.map(f => ({ jid: f.jid, error: String(f.cause) }))
            }, 'createParticipantNodes: partial encryption failure');
        }
        return { nodes, shouldIncludeDeviceIdentity, failures };
    };
    const sendStatusMentionNotices = async (statusKey, targets) => {
        const userJid = authState.creds.me.id;
        const results = await Promise.allSettled(targets.map(async (target) => {
            const notice = generateWAMessageFromContent(target, generateStatusMentionMessage(statusKey, target), {
                userJid
            });
            await relayMessageInternal(target, notice.message, {
                messageId: notice.key.id,
                additionalNodes: [{ tag: 'meta', attrs: getStatusMentionMetaAttrs(target) }]
            });
        }));
        results.forEach((result, index) => {
            if (result.status === 'rejected') {
                logger.warn({ err: result.reason, target: targets[index], statusId: statusKey.id }, 'failed to send status mention');
            }
        });
    };
    const relayMessageInternal = async (jid, message, { messageId: msgId, participant, additionalAttributes, additionalNodes, useUserDevicesCache, useCachedGroupMetadata, statusJidList, groupStatus, newsletterSubscriberOnly, newsletterMutation, newsletterMessage, newsletterReactionServerId, newsletterReactionTargetId, groupDirectReceivers, awaitServerAck, encMediaType }) => {
        const meId = assertMeId(authState.creds);
        const meLid = authState.creds.me?.lid;
        const isRetryResend = Boolean(participant?.jid);
        let isGroupStatusSend = false;
        let shouldIncludeDeviceIdentity = isRetryResend;
        const statusJid = 'status@broadcast';
        const { user, server } = jidDecode(jid);
        const isGroup = server === 'g.us';
        const isStatus = jid === statusJid;
        const isLid = server === 'lid';
        const isNewsletter = server === 'newsletter';
        const isGroupOrStatus = isGroup || isStatus;
        const finalJid = jid;
        msgId = msgId || generateMessageIDV2(meId);
        useUserDevicesCache = useUserDevicesCache !== false;
        const participants = [];
        const destinationJid = !isStatus ? finalJid : statusJid;
        const binaryNodeContent = [];
        let reportingMessage;
        if (!isRetryResend) {
            messageSecretStore.remember({ remoteJid: destinationJid, fromMe: true, id: msgId }, message, unixTimestampSeconds());
        }
        // the target of a revoke, cleaned up once the revoke has been sent
        const normalizedMsg = normalizeMessageContent(message);
        const statusReactionKey = isStatus
            ? (normalizedMsg?.reactionMessage?.key ?? normalizedMsg?.encReactionMessage?.targetMessageKey ?? undefined)
            : undefined;
        const isStatusReaction = isStatus && Boolean(normalizedMsg?.reactionMessage || normalizedMsg?.encReactionMessage);
        const protocolMsg = normalizedMsg?.protocolMessage;
        const revokedKey = !isRetryResend && protocolMsg?.type === proto.Message.ProtocolMessage.Type.REVOKE && protocolMsg.key?.id
            ? protocolMsg.key
            : undefined;
        const meMsg = {
            deviceSentMessage: {
                destinationJid,
                message
            },
            messageContextInfo: message.messageContextInfo
        };
        const extraAttrs = {};
        let senderKeyMemoryUpdate;
        if (participant && !isGroup && !isStatus) {
            additionalAttributes = { ...additionalAttributes, device_fanout: 'false' };
        }
        let groupWatch;
        await (async () => {
            const associationType = message.messageContextInfo?.messageAssociation?.associationType;
            const trackParentAck = !isRetryResend && !additionalAttributes?.edit && !newsletterMutation;
            if (isNewsletter) {
                const originalPayload = getNewsletterMediaPayload(normalizeMessageContent(message) ?? message);
                const patched = newsletterMutation === 'revoke'
                    ? {}
                    : (patchMessageBeforeSending ? await patchMessageBeforeSending(message, []) : message);
                const normalizedMessage = normalizeMessageContent(patched) ?? patched;
                if (!newsletterMutation && normalizedMessage.reactionMessage) {
                    const reactionKey = normalizedMessage.reactionMessage.key;
                    if (typeof reactionKey?.remoteJid === 'string' &&
                        jidNormalizedUser(reactionKey.remoteJid) !== jidNormalizedUser(jid)) {
                        throw new Boom('Channel reaction key must match the destination channel', { statusCode: 400 });
                    }
                    // patchMessageBeforeSending may change the target, so the saved server ID only applies to the original one
                    const savedServerId = newsletterReactionServerId && reactionKey?.id === newsletterReactionTargetId
                        ? newsletterReactionServerId
                        : undefined;
                    const serverId = reactionKey?.server_id ||
                        savedServerId ||
                        (reactionKey?.id ? newsletterServerIds?.get(newsletterAckKey(jid, reactionKey.id)) : undefined);
                    if (!serverId) {
                        throw new Boom('Channel reactions require the original server ID (server_id). Wait for the ACK or use the key from messages.update.', { statusCode: 400 });
                    }
                    const reaction = normalizedMessage.reactionMessage.text;
                    // WASmaxMessagePublishNewsletterRPC: reactions use <reaction code="..."/> (and edit="7" when revoking), not <plaintext>
                    const stanza = {
                        tag: 'message',
                        attrs: {
                            to: jid,
                            id: msgId,
                            type: 'reaction',
                            server_id: serverId,
                            ...(reaction ? {} : { edit: '7' }),
                            ...(additionalAttributes || {})
                        },
                        content: [
                            {
                                tag: 'reaction',
                                attrs: reaction ? { code: reaction } : {}
                            }
                        ]
                    };
                    logger.debug({ msgId, serverId }, `sending newsletter reaction to ${jid}`);
                    await sendWithAckTracking(stanza, true, false);
                    // the server accepted it. The reaction keeps its own key: server_id belongs to the post.
                    if (newsletterMessage) {
                        newsletterMessage.status = WAMessageStatus.SERVER_ACK;
                    }
                    return;
                }
                const mediaType = normalizedMessage.extendedTextMessage?.matchedText?.trim()
                    ? 'url'
                    : normalizedMessage.ptvMessage
                        ? 'ptv'
                        : getMediaType(normalizedMessage);
                const isMedia = NEWSLETTER_MEDIA_TYPES.has(mediaType);
                const payload = getNewsletterMediaPayload(normalizedMessage);
                const entry = (payload && newsletterMediaHandles.get(payload)) ||
                    (originalPayload && newsletterMediaHandles.get(originalPayload));
                const handle = entry && payload && isSameNewsletterUpload(entry, payload) ? entry.handle : undefined;
                const pollCreation = normalizedMessage.pollCreationMessage ??
                    normalizedMessage.pollCreationMessageV2 ??
                    normalizedMessage.pollCreationMessageV3 ??
                    normalizedMessage.pollCreationMessageV5 ??
                    normalizedMessage.pollCreationMessageV6;
                const isPollResult = !!(normalizedMessage.pollResultSnapshotMessage || normalizedMessage.pollResultSnapshotMessageV3);
                const type = isMedia
                    ? 'media'
                    : newsletterMutation
                        ? 'text'
                        : pollCreation || isPollResult
                            ? 'poll'
                            : getMessageType(patched);
                const meta = {};
                if (!newsletterMutation && pollCreation) {
                    meta.polltype = 'creation';
                    meta.contenttype = pollCreation.pollContentType === proto.Message.PollContentType.IMAGE ? 'image' : 'text';
                }
                else if (!newsletterMutation && isPollResult) {
                    meta.polltype = 'result_snapshot';
                }
                const associationType = patched.messageContextInfo?.messageAssociation?.associationType;
                const wireAssociation = typeof associationType === 'number' ? newsletterAssociationTypes[associationType] : undefined;
                if (!newsletterMutation && isMedia && wireAssociation) {
                    meta.message_association_type = wireAssociation;
                }
                if (newsletterSubscriberOnly === true && (type === 'text' || isMedia || pollCreation || isPollResult)) {
                    meta.is_wamo_sub = 'true';
                }
                if (Object.keys(meta).length) {
                    binaryNodeContent.push({ tag: 'meta', attrs: meta });
                }
                binaryNodeContent.push({
                    tag: 'plaintext',
                    attrs: isMedia ? { mediatype: mediaType } : {},
                    ...(newsletterMutation === 'revoke' ? {} : { content: encodeNewsletterMessage(patched) })
                });
                const stanza = {
                    tag: 'message',
                    attrs: {
                        to: jid,
                        id: msgId,
                        type,
                        ...(!newsletterMutation && isMedia && handle ? { media_id: handle } : {}),
                        ...(newsletterMutation ? { edit: newsletterMutation === 'edit' ? '3' : '8' } : {}),
                        ...(additionalAttributes || {})
                    },
                    content: binaryNodeContent
                };
                logger.debug({ msgId }, `sending newsletter message to ${jid}`);
                const serverId = await sendWithAckTracking(stanza, !!newsletterMutation, trackParentAck);
                if (serverId && newsletterMessage) {
                    newsletterMessage.key.server_id = serverId;
                    newsletterMessage.status = WAMessageStatus.SERVER_ACK;
                }
                return;
            }
            const mediaType = encMediaType ?? getEncMediaType(message);
            if (associationType === AssociationType.HD_IMAGE_DUAL_UPLOAD) {
                binaryNodeContent.push({ tag: 'meta', attrs: { message_association_type: 'hd_image_dual_upload' } });
            }
            if (isViewOnceMedia(message)) {
                binaryNodeContent.push({ tag: 'meta', attrs: { view_once: 'true' } });
            }
            if (mediaType) {
                extraAttrs['mediatype'] = mediaType;
            }
            const nativeFlowResponseName = normalizeMessageContent(message)?.interactiveResponseMessage?.nativeFlowResponseMessage?.name;
            if (nativeFlowResponseName) {
                extraAttrs['native_flow_name'] = nativeFlowResponseName;
            }
            if (shouldHideDecryptFail(message)) {
                extraAttrs['decrypt-fail'] = 'hide';
            }
            if (isGroupOrStatus && !isRetryResend) {
                const allowCache = isGroup && !groupDirectReceivers && useCachedGroupMetadata !== false;
                if (isGroup) groupWatch = groupSendCache?.watch(jid);
                const [metadata, senderKeyMap] = await Promise.all([
                    isGroup ? getGroupMetadataForSend(jid, allowCache) : undefined,
                    (async () => {
                        if (!participant && !isStatus) {
                            const result = await authState.keys.get('sender-key-memory', [jid]);
                            return { ...(result[jid] || {}) };
                        }
                        return {};
                    })()
                ]);
                // A membership event can arrive while the key store is busy.
                let groupData = metadata;
                if (groupWatch?.changed) {
                    groupWatch.changed = false;
                    groupData = await getGroupMetadataForSend(jid);
                }
                if (groupData?.ephemeralDuration && groupData.ephemeralDuration > 0) {
                    additionalAttributes = {
                        ...additionalAttributes,
                        expiration: groupData.ephemeralDuration.toString()
                    };
                }
                if (isGroup) {
                    additionalAttributes = {
                        ...additionalAttributes,
                        addressing_mode: groupData?.addressingMode || 'lid'
                    };
                }
                if (isGroup && groupDirectReceivers) {
                    const groupAddressingMode = additionalAttributes?.['addressing_mode'] || 'lid';
                    const meForGroup = jidNormalizedUser(groupAddressingMode === 'lid' && meLid ? meLid : meId);
                    const groupParticipants = groupData?.participants || [];
                    const { recipients, departed } = resolveGroupDirectRecipients(groupDirectReceivers, groupParticipants);
                    if (departed.length) {
                        throw new Boom('some receivers are no longer participants of the group', {
                            statusCode: 409,
                            data: { receivers: departed }
                        });
                    }
                    if (!recipients.length) {
                        throw new Boom('no receivers given for a group direct send', { statusCode: 400 });
                    }
                    const groupDevices = await getUSyncDevices([...recipients, meForGroup], !!useUserDevicesCache, false);
                    const { user: mePnUser } = jidDecode(meId);
                    const meLidUser = meLid ? jidDecode(meLid).user : undefined;
                    const meRecipients = [];
                    const otherRecipients = [];
                    for (const device of groupDevices) {
                        if (device.jid === meId || device.jid === meLid || isJidBot(device.jid)) {
                            continue;
                        }
                        if (device.user === mePnUser || device.user === meLidUser) {
                            meRecipients.push(device.jid);
                        }
                        else {
                            otherRecipients.push(device.jid);
                        }
                    }
                    const sessionError = await assertSessionsForSend([...meRecipients, ...otherRecipients]);
                    const [meResult, otherResult] = await Promise.all([
                        createParticipantNodes(meRecipients, meMsg, extraAttrs, undefined, !!otherRecipients.length),
                        createParticipantNodes(otherRecipients, message, extraAttrs)
                    ]).catch((err) => {
                        throw sessionError ?? err;
                    });
                    const deliveredUsers = new Set(otherResult.nodes.map(node => jidDecode(node.attrs.jid)?.user));
                    const undelivered = recipients.filter(recipient => {
                        const recipientUser = jidDecode(recipient)?.user;
                        return recipientUser !== mePnUser && recipientUser !== meLidUser && !deliveredUsers.has(recipientUser);
                    });
                    if (undelivered.length) {
                        throw new Boom('could not encrypt the message for every receiver', {
                            statusCode: 500,
                            data: { receivers: undelivered }
                        });
                    }
                    participants.push(...meResult.nodes, ...otherResult.nodes);
                    shouldIncludeDeviceIdentity =
                        shouldIncludeDeviceIdentity ||
                            meResult.shouldIncludeDeviceIdentity ||
                            otherResult.shouldIncludeDeviceIdentity;
                    reportingMessage = undefined;
                    binaryNodeContent.push({ tag: 'enc', attrs: { v: '2', type: 'skmsg', ...extraAttrs } });
                }
                else if (isStatusReaction) {
                    // WAWebSendStatusReactionAction + WAWebEncryptAndSendStatusMsg.encryptAndSendStatusDirectMsg:
                    // status reactions/likes fan out pairwise (GROUP_DIRECT) to the status poster and our own
                    // other devices with an empty skmsg <enc>, never via sender-key broadcast.
                    const meForStatus = jidNormalizedUser(meLid || meId);
                    const rawTargets = [];
                    if (statusReactionKey?.participant) {
                        rawTargets.push(statusReactionKey.participant);
                    }
                    else if (statusReactionKey?.fromMe) {
                        rawTargets.push(meForStatus);
                    }
                    else if (statusJidList?.length) {
                        rawTargets.push(...statusJidList);
                    }
                    if (!rawTargets.length) {
                        throw new Boom('Status reaction requires the status participant in key.participant or statusJidList', {
                            statusCode: 400
                        });
                    }
                    // WAWebLidStatusMigrationUtils.matWidConvert: resolve PN targets to LID when mapped, else keep PN
                    const resolvedTargets = await Promise.all(rawTargets.map(async (target) => {
                        const normalized = jidNormalizedUser(target);
                        if (isOwnDevice(normalized)) {
                            return meForStatus;
                        }
                        if (isPnUser(normalized)) {
                            const lid = await getLIDForPN(normalized).catch(() => null);
                            if (lid) {
                                return jidNormalizedUser(lid);
                            }
                        }
                        return normalized;
                    }));
                    const targetUsers = [...new Set([...resolvedTargets, meForStatus])];
                    const statusDevices = await getUSyncDevices(targetUsers, !!useUserDevicesCache, false);
                    const meRecipients = [];
                    const otherRecipients = [];
                    const seenDevices = new Set();
                    for (const device of statusDevices) {
                        const deviceJid = device.jid;
                        if (seenDevices.has(deviceJid) ||
                            deviceJid === meId ||
                            (meLid && deviceJid === meLid) ||
                            isJidBot(deviceJid) ||
                            isHostedLidUser(deviceJid) ||
                            isHostedPnUser(deviceJid) ||
                            device.device === 99) {
                            continue;
                        }
                        seenDevices.add(deviceJid);
                        if (isOwnDevice(deviceJid)) {
                            meRecipients.push(deviceJid);
                        }
                        else {
                            otherRecipients.push(deviceJid);
                        }
                    }
                    const sessionError = await assertSessionsForSend([...meRecipients, ...otherRecipients]);
                    const [meResult, otherResult] = await Promise.all([
                        createParticipantNodes(meRecipients, meMsg, extraAttrs, undefined, !!otherRecipients.length),
                        createParticipantNodes(otherRecipients, message, extraAttrs)
                    ]).catch((err) => {
                        throw sessionError ?? err;
                    });
                    participants.push(...meResult.nodes, ...otherResult.nodes);
                    shouldIncludeDeviceIdentity =
                        shouldIncludeDeviceIdentity ||
                            meResult.shouldIncludeDeviceIdentity ||
                            otherResult.shouldIncludeDeviceIdentity;
                    reportingMessage = undefined;
                    // WAWebSendMsgCreateFanoutStanza / WAWebStatusPublishRequestArgs: empty skmsg <enc>
                    binaryNodeContent.push({ tag: 'enc', attrs: { v: '2', type: 'skmsg' } });
                }
                else {
                    const participantsList = isStatus ? statusJidList || [] : groupData.participants.map(p => p.id);
                    const parsed = allowCache && groupSendCache
                        ? groupSendCache.prepare(jid, participantsList, parseDeviceJids)
                        : parseDeviceJids(participantsList);
                    const devices = await resolveDevices(parsed, !!useUserDevicesCache, false);
                    const patched = await patchMessageBeforeSending(message);
                    if (Array.isArray(patched)) {
                        throw new Boom('Per-jid patching is not supported in groups');
                    }
                    const bytes = encodeWAMessage(patched);
                    reportingMessage = patched;
                    const groupAddressingMode = additionalAttributes?.['addressing_mode'] || groupData?.addressingMode || 'lid';
                    const groupSenderIdentity = groupAddressingMode === 'lid' && meLid ? meLid : meId;
                    const { ciphertext, senderKeyDistributionMessage } = await signalRepository.encryptGroupMessage({
                        group: destinationJid,
                        data: bytes,
                        meId: groupSenderIdentity
                    });
                    const senderKeyRecipients = [];
                    const anyDeviceHasKey = devices.some(device => !!senderKeyMap[device.jid]);
                    for (const device of devices) {
                        const deviceJid = device.jid;
                        const hasKey = !!senderKeyMap[deviceJid];
                        if ((!hasKey || !!participant) &&
                            !isHostedLidUser(deviceJid) &&
                            !isHostedPnUser(deviceJid) &&
                            device.device !== 99) {
                            senderKeyRecipients.push(deviceJid);
                            senderKeyMap[deviceJid] = true;
                        }
                    }
                    if (senderKeyRecipients.length) {
                        logger.debug({ senderKeyJids: senderKeyRecipients }, 'sending new sender key');
                        const senderKeyMsg = {
                            senderKeyDistributionMessage: {
                                axolotlSenderKeyDistributionMessage: senderKeyDistributionMessage,
                                groupId: destinationJid
                            }
                        };
                        const sessionError = await assertSessionsForSend(senderKeyRecipients);
                        const result = await createParticipantNodes(senderKeyRecipients, senderKeyMsg, extraAttrs).catch((err) => {
                            if (!anyDeviceHasKey) {
                                throw sessionError ?? err;
                            }
                            logger.warn({ err, count: senderKeyRecipients.length }, 'could not send the sender key to any new device');
                            return { nodes: [], shouldIncludeDeviceIdentity: false };
                        });
                        shouldIncludeDeviceIdentity = shouldIncludeDeviceIdentity || result.shouldIncludeDeviceIdentity;
                        participants.push(...result.nodes);
                        senderKeyMemoryUpdate = result.nodes.length
                            ? Object.fromEntries(result.nodes.map(node => [node.attrs.jid, true]))
                            : undefined;
                    }
                    binaryNodeContent.push({
                        tag: 'enc',
                        attrs: { v: '2', type: 'skmsg', ...extraAttrs },
                        content: ciphertext
                    });
                }
            }
            else {
                const devices = [];
                let ownId = meId;
                if (isLid && meLid) {
                    ownId = meLid;
                    logger.debug({ to: jid, ownId }, 'Using LID identity for @lid conversation');
                }
                else {
                    logger.debug({ to: jid, ownId }, 'Using PN identity for @s.whatsapp.net conversation');
                }
                const { user: ownUser } = jidDecode(ownId);
                if (!participant) {
                    const patchedForReporting = await patchMessageBeforeSending(message, [jid]);
                    reportingMessage = Array.isArray(patchedForReporting)
                        ? patchedForReporting.find(item => item.recipientJid === jid) || patchedForReporting[0]
                        : patchedForReporting;
                }
                if (!isRetryResend) {
                    const targetUserServer = isLid ? 'lid' : 's.whatsapp.net';
                    devices.push({
                        user,
                        device: 0,
                        jid: jidEncode(user, targetUserServer, 0)
                    });
                    if (user !== ownUser) {
                        const ownUserServer = isLid ? 'lid' : 's.whatsapp.net';
                        const ownUserForAddressing = isLid && meLid ? jidDecode(meLid).user : jidDecode(meId).user;
                        devices.push({
                            user: ownUserForAddressing,
                            device: 0,
                            jid: jidEncode(ownUserForAddressing, ownUserServer, 0)
                        });
                    }
                    if (additionalAttributes?.['category'] !== 'peer') {
                        devices.length = 0;
                        const senderIdentity = isLid && meLid
                            ? jidEncode(jidDecode(meLid)?.user, 'lid', undefined)
                            : jidEncode(jidDecode(meId)?.user, 's.whatsapp.net', undefined);
                        const sessionDevices = await getUSyncDevices([senderIdentity, jid], true, false);
                        devices.push(...sessionDevices);
                        logger.debug({
                            deviceCount: devices.length,
                            devices: devices.map(d => `${d.user}:${d.device}@${jidDecode(d.jid)?.server}`)
                        }, 'Device enumeration complete with unified addressing');
                    }
                }
                const allRecipients = [];
                const meRecipients = [];
                const otherRecipients = [];
                for (const { jid } of devices) {
                    const isExactSenderDevice = jid === meId || (meLid && jid === meLid);
                    if (isExactSenderDevice) {
                        logger.debug({ jid, meId, meLid }, 'Skipping exact sender device (whatsmeow pattern)');
                        continue;
                    }
                    if (isOwnDevice(jid)) {
                        meRecipients.push(jid);
                    }
                    else {
                        otherRecipients.push(jid);
                    }
                    allRecipients.push(jid);
                }
                const sessionError = await assertSessionsForSend(allRecipients);
                const [{ nodes: meNodes, shouldIncludeDeviceIdentity: s1 }, { nodes: otherNodes, shouldIncludeDeviceIdentity: s2 }] = await Promise.all([
                    createParticipantNodes(meRecipients, meMsg || message, extraAttrs, undefined, !!otherRecipients.length),
                    createParticipantNodes(otherRecipients, message, extraAttrs, meMsg)
                ]).catch((err) => {
                    throw sessionError ?? err;
                });
                participants.push(...meNodes);
                participants.push(...otherNodes);
                if (meRecipients.length > 0 || otherRecipients.length > 0) {
                    extraAttrs['phash'] = generateParticipantHashV2([...meRecipients, ...otherRecipients]);
                }
                shouldIncludeDeviceIdentity = shouldIncludeDeviceIdentity || s1 || s2;
            }
            if (isRetryResend) {
                const isMe = isOwnDevice(participant.jid);
                let messageToSend = message;
                if (isGroupOrStatus && !isStatusReaction) {
                    let groupSenderIdentity;
                    if (meLid && (await signalRepository.hasSenderKey({ group: destinationJid, meId: meLid }))) {
                        groupSenderIdentity = meLid;
                    }
                    else if (await signalRepository.hasSenderKey({ group: destinationJid, meId })) {
                        groupSenderIdentity = meId;
                    }
                    if (groupSenderIdentity) {
                        try {
                            const skdm = await signalRepository.getSenderKeyDistributionMessage({
                                group: destinationJid,
                                meId: groupSenderIdentity
                            });
                            messageToSend = {
                                ...message,
                                senderKeyDistributionMessage: {
                                    groupId: destinationJid,
                                    axolotlSenderKeyDistributionMessage: skdm
                                }
                            };
                        }
                        catch (err) {
                            logger.warn({ err, jid: destinationJid }, 'failed to build SKDM for retry, sending without it');
                        }
                    }
                }
                const encodedMessageToSend = isMe
                    ? encodeWAMessage({
                        deviceSentMessage: {
                            destinationJid,
                            message: messageToSend
                        }
                    })
                    : encodeWAMessage(messageToSend);
                await assertSessions([participant.jid]);
                const { type, ciphertext: encryptedContent } = await signalRepository.encryptMessage({
                    data: encodedMessageToSend,
                    jid: participant.jid
                });
                binaryNodeContent.push({
                    tag: 'enc',
                    attrs: {
                        v: '2',
                        type,
                        count: participant.count.toString(),
                        ...(extraAttrs['mediatype'] ? { mediatype: extraAttrs['mediatype'] } : {}),
                        ...(extraAttrs['decrypt-fail'] ? { 'decrypt-fail': extraAttrs['decrypt-fail'] } : {})
                    },
                    content: encryptedContent
                });
            }
            if (participants.length) {
                if (additionalAttributes?.['category'] === 'peer') {
                    const peerNode = participants[0]?.content?.[0];
                    if (peerNode) {
                        binaryNodeContent.push(peerNode);
                    }
                }
                else {
                    binaryNodeContent.push({
                        tag: 'participants',
                        attrs: {},
                        content: participants
                    });
                }
            }
            const stanza = {
                tag: 'message',
                attrs: {
                    id: msgId,
                    to: destinationJid,
                    type: getMessageType(message),
                    ...(additionalAttributes || {})
                },
                content: binaryNodeContent
            };
            if (participant) {
                if (isJidGroup(destinationJid) || isStatusReaction) {
                    stanza.attrs.to = destinationJid;
                    stanza.attrs.participant = participant.jid;
                }
                else if (isOwnDevice(participant.jid)) {
                    stanza.attrs.to = participant.jid;
                    stanza.attrs.recipient = destinationJid;
                }
                else {
                    stanza.attrs.to = participant.jid;
                }
            }
            else {
                stanza.attrs.to = destinationJid;
            }
            if (shouldIncludeDeviceIdentity) {
                ;
                stanza.content.push({
                    tag: 'device-identity',
                    attrs: {},
                    content: encodeSignedDeviceIdentity(authState.creds.account, true)
                });
                logger.debug({ jid }, 'adding device identity');
            }
            if (!isNewsletter &&
                !isRetryResend &&
                reportingMessage?.messageContextInfo?.messageSecret &&
                shouldIncludeReportingToken(reportingMessage)) {
                try {
                    const encoded = encodeWAMessage(reportingMessage);
                    const reportingKey = {
                        id: msgId,
                        fromMe: true,
                        remoteJid: destinationJid,
                        participant: participant?.jid
                    };
                    const reportingNode = await getMessageReportingToken(encoded, reportingMessage, reportingKey);
                    if (reportingNode) {
                        ;
                        stanza.content.push(reportingNode);
                        logger.trace({ jid }, 'added reporting token to message');
                    }
                }
                catch (error) {
                    logger.warn({ jid, trace: error?.stack }, 'failed to attach reporting token');
                }
            }
            const isPeerMessage = additionalAttributes?.['category'] === 'peer';
            const is1on1Send = !isGroup && !isRetryResend && !isStatus && !isNewsletter && !isPeerMessage;
            const tcTokenJid = is1on1Send ? await resolveTcTokenJid(destinationJid, getLIDForPN) : destinationJid;
            const contactTcTokenData = is1on1Send ? await authState.keys.get('tctoken', [tcTokenJid]) : {};
            const existingTokenEntry = contactTcTokenData[tcTokenJid];
            let tcTokenBuffer = existingTokenEntry?.token;
            if (tcTokenBuffer?.length && isTcTokenExpired(existingTokenEntry?.timestamp)) {
                logger.debug({ jid: destinationJid, timestamp: existingTokenEntry?.timestamp }, 'tctoken expired, clearing');
                tcTokenBuffer = undefined;
                const cleared = existingTokenEntry?.senderTimestamp !== undefined
                    ? { token: Buffer.alloc(0), senderTimestamp: existingTokenEntry.senderTimestamp }
                    : null;
                try {
                    await authState.keys.set({ tctoken: { [tcTokenJid]: cleared } });
                }
                catch (err) {
                    logger.debug({ jid: destinationJid, err: err?.message }, 'failed to persist tctoken expiry cleanup');
                }
            }
            if (tcTokenBuffer?.length && sock.serverProps.privacyTokenOn1to1) {
                ;
                stanza.content.push({
                    tag: 'tctoken',
                    attrs: {},
                    content: tcTokenBuffer
                });
            }
            if (additionalNodes && additionalNodes.length > 0) {
                ;
                stanza.content.push(...additionalNodes);
            }
            isGroupStatusSend = isGroup && (!!groupStatus || hasGroupStatusWrapper(message));
            if (isGroupStatusSend) {
                const content = stanza.content;
                const meta = content.find(node => node.tag === 'meta');
                if (meta) {
                    meta.attrs.is_group_status = 'true';
                }
                else {
                    content.push({ tag: 'meta', attrs: { is_group_status: 'true' } });
                }
            }
            // WAWebSendMsgMetaNode / WAWebStatusPublishRequestArgs: status reactions carry <meta content_type="add_on">
            if (isStatusReaction) {
                const content = stanza.content;
                const meta = content.find(node => node.tag === 'meta');
                if (meta) {
                    meta.attrs.content_type = 'add_on';
                }
                else {
                    content.push({ tag: 'meta', attrs: { content_type: 'add_on' } });
                }
            }
            logger.debug({ msgId }, `sending message to ${participants.length} devices`);
            if (groupWatch?.changed)
                throw new Boom('Group changed while preparing message', { statusCode: 409 });
            if (trackParentAck) {
                await sendWithAckTracking(stanza, !!awaitServerAck, true);
            }
            else {
                await sendNode(stanza);
            }
            if (senderKeyMemoryUpdate) {
                try {
                    await authState.keys.transaction(async () => {
                        const current = await authState.keys.get('sender-key-memory', [jid]);
                        await authState.keys.set({
                            'sender-key-memory': { [jid]: { ...current[jid], ...senderKeyMemoryUpdate } }
                        });
                    }, `sender-key-memory:${jid}`);
                }
                catch (err) {
                    logger.warn({ msgId, err }, 'message sent but sender-key delivery markers could not be saved');
                }
            }
            if (is1on1Send && !normalizeMessageContent(message)?.protocolMessage) {
                void issueTcTokenIfNeeded(tcTokenSocket, destinationJid, logger);
            }
            if (messageRetryManager && !participant) {
                messageRetryManager.addRecentMessage(destinationJid, msgId, message, { groupStatus: isGroupStatusSend });
            }
            if (revokedKey?.id) {
                void messageSecretStore.forget([{ ...revokedKey, remoteJid: destinationJid }]);
                messageRetryManager?.deleteRecentMessage(destinationJid, revokedKey.id);
            }
        })().finally(() => groupWatch?.done());
        return msgId;
    };
    /** Keeps a scheduled message you sent, so the post notification can show it and it can be unscheduled */
    const rememberScheduledMessage = async (key, scheduled, scheduledTimestamp) => {
        const pending = {
            key: { remoteJid: key.remoteJid, fromMe: true, id: key.id, participant: key.participant },
            encIv: Buffer.from(scheduled.encIv).toString('base64'),
            encPayload: Buffer.from(scheduled.encPayload).toString('base64'),
            outerMessageSecret: Buffer.from(scheduled.messageSecret).toString('base64'),
            revealKey: Buffer.from(scheduled.revealKey).toString('base64'),
            scheduledTimestamp
        };
        try {
            await scheduledMessageCache.set(pendingScheduledMessageCacheKey(scheduled.revealKeyId), pending);
            await scheduledMessageCache.set(sentScheduledMessageCacheKey(key.remoteJid, key.id), scheduled.revealKeyId);
        }
        catch (error) {
            logger.warn({ error, key }, 'scheduled message could not be stored');
        }
    };
    const forgetScheduledMessage = async (key, revealKeyId) => {
        await scheduledMessageCache.del(pendingScheduledMessageCacheKey(revealKeyId));
        await scheduledMessageCache.del(sentScheduledMessageCacheKey(key.remoteJid, key.id));
    };
    /**
     * Cancels a message you scheduled with this socket, before it is posted.
     * Like WAWebScheduledMsgUnscheduleDirectSend: a MESSAGE_UNSCHEDULE protocol message with edit="7"
     * and `<meta type="scheduled_message"><key rkid/></meta>`
     */
    const unscheduleMessage = async (jid, key) => {
        if (!key.id) {
            throw new Boom('The scheduled message key needs an id', { statusCode: 400 });
        }
        const revealKeyId = await scheduledMessageCache.get(sentScheduledMessageCacheKey(jid, key.id));
        if (!revealKeyId) {
            throw new Boom('No scheduled message from this socket has this key', { statusCode: 404 });
        }
        // once posted, the record is gone and the message can only be deleted
        if (!(await scheduledMessageCache.get(pendingScheduledMessageCacheKey(revealKeyId)))) {
            await scheduledMessageCache.del(sentScheduledMessageCacheKey(jid, key.id));
            throw new Boom('This scheduled message was already posted or unscheduled', { statusCode: 404 });
        }
        const target = {
            remoteJid: jid,
            fromMe: true,
            id: key.id,
            ...(key.participant ? { participant: key.participant } : {})
        };
        await relayMessage(jid, { protocolMessage: { key: target, type: proto.Message.ProtocolMessage.Type.MESSAGE_UNSCHEDULE } }, {
            messageId: generateMessageIDV2(authState.creds.me?.id),
            additionalAttributes: { edit: '7' },
            additionalNodes: [buildScheduledMessageMetaNode(revealKeyId)]
        });
        await forgetScheduledMessage(target, revealKeyId);
        ev.emit('messages.update', [
            { key: target, update: { message: null, messageStubType: proto.WebMessageInfo.StubType.REVOKE } }
        ]);
    };
    const relayMessage = (jid, message, options) => {
        if (isJidGroup(jid) || isJidStatusBroadcast(jid)) {
            return groupRelayMutex.mutex(jid, () => relayMessageInternal(jid, message, options));
        }
        return relayMessageInternal(jid, message, options);
    };
    const resetGroupSenderKeyMemory = (jid) => groupRelayMutex.mutex(jid, () => authState.keys.transaction(async () => authState.keys.set({ 'sender-key-memory': { [jid]: null } }), `sender-key-memory:${jid}`));
    const ackTimeout = config.defaultQueryTimeoutMs;
    const ackRetention = 2 * (ackTimeout || 60000);
    const waitForAck = async (entry) => {
        if (!ackTimeout) {
            entry.cancelExpiry?.();
        }
        entry.waiters = (entry.waiters ?? 0) + 1;
        let ack;
        try {
            ack = await promiseTimeout(ackTimeout, resolve => {
                void entry.result.then(resolve);
            });
        }
        finally {
            entry.waiters--;
            if (!entry.waiters && entry.expired) {
                entry.finish();
            }
        }
        if (ack instanceof Boom) {
            throw ack;
        }
        assertNodeErrorFree(ack);
        if (ack.attrs.error) {
            throw new Boom('Server rejected the message', { statusCode: Number(ack.attrs.error) || 502 });
        }
    };
    const sendWithAckTracking = async (stanza, mutation, trackParentAck) => {
        const jid = stanza.attrs.to;
        const key = messageAckKey(jid, stanza.attrs.id);
        const isNewsletter = isJidNewsletter(jid);
        const pending = pendingMessageAcks.get(key);
        if (mutation && pending && !pending.mutation) {
            await waitForAck(pending);
        }
        if (pendingMessageAcks.has(key)) {
            // a send that must be acknowledged cannot share another send's acknowledgement
            if (!isNewsletter && mutation) {
                throw new Boom('A message with this ID is already awaiting acknowledgement', { statusCode: 409 });
            }
            if (!isNewsletter) {
                await sendNode(stanza);
                return;
            }
            throw new Boom('A channel operation is already awaiting acknowledgement for this message', { statusCode: 409 });
        }
        if (isNewsletter && !mutation) {
            newsletterServerIds?.delete(key);
        }
        let response;
        let settled = false;
        let finish;
        const result = new Promise(resolve => {
            finish = ack => {
                if (settled)
                    return;
                settled = true;
                response = ack;
                clearTimeout(expiry);
                if (pendingMessageAcks.get(key) === entry) {
                    pendingMessageAcks.delete(key);
                }
                resolve(ack ??
                    new Boom(isNewsletter
                        ? 'Timed out waiting for a channel acknowledgement'
                        : 'Timed out waiting for a message acknowledgement', {
                        statusCode: DisconnectReason.timedOut
                    }));
            };
        });
        const expire = () => {
            if (entry.waiters) {
                entry.expired = true;
            }
            else {
                finish();
            }
        };
        const expiry = trackParentAck && !ackTimeout ? undefined : setTimeout(expire, ackRetention);
        expiry?.unref();
        const entry = { mutation, result, finish, cancelExpiry: () => clearTimeout(expiry) };
        pendingMessageAcks.set(key, entry);
        try {
            const sending = sendNode(stanza);
            await (mutation ? Promise.all([sending, waitForAck(entry)]) : sending);
        }
        catch (err) {
            const retainMutation = mutation && err instanceof Boom && err.output.statusCode === DisconnectReason.timedOut;
            if (!retainMutation && pendingMessageAcks.get(key) === entry) {
                finish();
            }
            throw err;
        }
        if (response && !(response instanceof Boom) && !response.attrs.error && !getBinaryNodeChild(response, 'error')) {
            return response.attrs.server_id;
        }
    };
    const getMessageType = (message) => {
        const normalizedMessage = normalizeMessageContent(message);
        if (!normalizedMessage)
            return 'text';
        if (normalizedMessage.reactionMessage || normalizedMessage.encReactionMessage) {
            return 'reaction';
        }
        if (normalizedMessage.pollCreationMessage ||
            normalizedMessage.pollCreationMessageV2 ||
            normalizedMessage.pollCreationMessageV3 ||
            normalizedMessage.pollCreationMessageV5 ||
            normalizedMessage.pollCreationMessageV6 ||
            normalizedMessage.pollUpdateMessage) {
            return 'poll';
        }
        if (normalizedMessage.eventMessage) {
            return 'event';
        }
        if (getMediaType(normalizedMessage) !== '') {
            return 'media';
        }
        return 'text';
    };
    const getMediaType = (message) => {
        if (message.albumMessage) {
            return 'collection';
        }
        else if (message.imageMessage) {
            return 'image';
        }
        else if (message.videoMessage) {
            return message.videoMessage.gifPlayback ? 'gif' : 'video';
        }
        else if (message.audioMessage) {
            return message.audioMessage.ptt ? 'ptt' : 'audio';
        }
        else if (message.contactMessage) {
            return 'vcard';
        }
        else if (message.documentMessage) {
            return 'document';
        }
        else if (message.contactsArrayMessage) {
            return 'contact_array';
        }
        else if (message.liveLocationMessage) {
            return 'livelocation';
        }
        else if (message.stickerMessage) {
            return 'sticker';
        }
        else if (message.stickerPackMessage) {
            // WA Web sends packs with stanza type media (WAWebE2EProtoUtils.typeAttributeFromProtobuf)
            return 'sticker_pack';
        }
        else if (message.listMessage) {
            return 'list';
        }
        else if (message.listResponseMessage) {
            return 'list_response';
        }
        else if (message.buttonsResponseMessage) {
            return 'buttons_response';
        }
        else if (message.orderMessage) {
            return 'order';
        }
        else if (message.productMessage) {
            return 'product';
        }
        else if (message.interactiveResponseMessage) {
            return 'native_flow_response';
        }
        else if (message.groupInviteMessage) {
            return 'url';
        }
        else if (message.messageHistoryBundle) {
            return 'group_history';
        }
        return '';
    };
    const issuePrivacyTokens = async (jids, timestamp) => {
        const t = (timestamp ?? unixTimestampSeconds()).toString();
        const result = await query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'set',
                xmlns: 'privacy'
            },
            content: [
                {
                    tag: 'tokens',
                    attrs: {},
                    content: jids.map(jid => ({
                        tag: 'token',
                        attrs: {
                            jid: jidNormalizedUser(jid),
                            t,
                            type: 'trusted_contact'
                        }
                    }))
                }
            ]
        });
        return result;
    };
    const tcTokenSocket = { authState, signalRepository, serverProps: sock.serverProps, issuePrivacyTokens };
    const waUploadToServer = getWAUploadToServer(config, refreshMediaConn);
    const waitForMsgMediaUpdate = bindWaitForEvent(ev, 'messages.media-update');
    const clearMessageAcks = () => {
        const error = new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
        for (const pending of pendingMessageAcks.values()) {
            pending.finish(error);
        }
    };
    registerConnectionEndHandler(clearMessageAcks);
    registerSocketEndHandler(() => {
        clearMessageAcks();
        if (!config.userDevicesCache && userDevicesCache.close) {
            userDevicesCache.close();
        }
        if (messageRetryManager) {
            messageRetryManager.clear();
        }
    });
    const emitOwnMessage = (fullMsg) => {
        if (config.emitOwnEvents) {
            process.nextTick(() => runDetached(() =>
            messageMutex.mutex(fullMsg.key.remoteJid ?? '__no-chat__', () => upsertMessage(fullMsg, 'append')), logger, { op: 'emitOwnEvents.upsertMessage', msgId: fullMsg.key.id }));
        }
    };
    const sendGroupHistory = async (groupJid, receivers, messages, options = {}) => {
        if (!isJidGroup(groupJid)) {
            throw new Boom('group history can only be sent to a group', { statusCode: 400 });
        }
        if (!receivers.length) {
            throw new Boom('no history receivers given', { statusCode: 400 });
        }
        const groupData = await getGroupMetadataForSend(groupJid);
        const { recipients: historyReceivers } = resolveGroupDirectRecipients(receivers, groupData.participants);
        if (!historyReceivers.length) {
            throw new Boom('none of the receivers is a participant of the group', { statusCode: 400 });
        }
        if (options.timeLimitSeconds !== undefined &&
            !(Number.isFinite(options.timeLimitSeconds) && options.timeLimitSeconds > 0)) {
            throw new Boom('timeLimitSeconds must be a positive number', { statusCode: 400 });
        }
        const timeLimitSeconds = Math.min(options.timeLimitSeconds ?? GROUP_HISTORY_TIME_LIMIT_SECONDS, GROUP_HISTORY_TIME_LIMIT_SECONDS);
        const selectionNow = unixTimestampSeconds();
        const selected = selectGroupHistoryMessages(groupJid, messages, {
            now: selectionNow,
            limit: options.limit,
            timeLimitSeconds
        });
        if (!selected.length) {
            throw new Boom('none of the messages can be shared as group history', { statusCode: 400 });
        }
        const pins = selectOutOfWindowPinnedMessages(groupJid, options.pinnedMessages || [], selected, {
            now: selectionNow,
            timeLimitSeconds
        });
        const bundledById = new Map();
        for (const { key } of [...selected, ...pins]) {
            if (!key.id)
                continue;
            const sameId = bundledById.get(key.id);
            if (sameId)
                sameId.push(key);
            else
                bundledById.set(key.id, [key]);
        }
        const sameAuthor = (a, b) => a.fromMe || b.fromMe
            ? !!a.fromMe === !!b.fromMe
            : !!a.participant && areJidsSameUser(a.participant, b.participant || undefined);
        const hasBundledParent = (parent) => {
            const candidates = parent?.id ? bundledById.get(parent.id) : undefined;
            if (!parent || !candidates)
                return false;
            if (parent.fromMe || parent.participant)
                return candidates.some(key => sameAuthor(key, parent));
            return candidates.length === 1;
        };
        const comments = (options.commentMessages || []).filter(msg => !!msg.key?.id &&
            !!msg.key.remoteJid &&
            jidNormalizedUser(msg.key.remoteJid) === jidNormalizedUser(groupJid) &&
            !isExpiredDisappearingMessage(msg, selectionNow) &&
            hasBundledParent(msg.commentMetadata?.commentParentKey));
        const theme = options.themeMessage?.key?.remoteJid &&
            jidNormalizedUser(options.themeMessage.key.remoteJid) === jidNormalizedUser(groupJid) &&
            !isExpiredDisappearingMessage(options.themeMessage, selectionNow)
            ? options.themeMessage
            : undefined;
        const pollLists = buildPollAddOptionLists(selected, options.pollAddOptionMessages || [], selectionNow);
        const recordCount = selected.length +
            pins.length +
            comments.length +
            (theme ? 1 : 0) +
            pollLists.reduce((total, list) => total + 1 + list.messages.length, 0);
        if (recordCount > GROUP_HISTORY_MAX_RECORDS) {
            throw new Boom('group history bundle has too many records', { statusCode: 413 });
        }
        const encodedHistory = encodeGroupHistory({
            messages: selected.map(toGroupHistoryWebMessageInfo),
            ...(pins.length ? { outOfWindowPinnedMessages: pins.map(toGroupHistoryWebMessageInfo) } : {}),
            ...(comments.length ? { commentMessages: comments.map(toGroupHistoryWebMessageInfo) } : {}),
            ...(theme ? { themeMessage: toGroupHistoryWebMessageInfo(theme) } : {}),
            ...(pollLists.length ? { uncountedAssociatedMessageLists: pollLists } : {})
        });
        if (encodedHistory.length > GROUP_HISTORY_MAX_INFLATED_BYTES) {
            throw new Boom('group history bundle is too large', { statusCode: 413 });
        }
        const plaintext = compressGroupHistory(encodedHistory);
        if (plaintext.length + 26 > GROUP_HISTORY_MAX_DOWNLOAD_BYTES) {
            throw new Boom('group history bundle is too large', { statusCode: 413 });
        }
        const { mediaKey, encFilePath, fileSha256, fileEncSha256 } = await encryptedStream(plaintext, 'group-history', {
            logger
        });
        let directPath;
        try {
            const uploadNow = unixTimestampSeconds();
            const bundledRecords = [
                ...selected,
                ...pins,
                ...comments,
                ...(theme ? [theme] : []),
                ...pollLists.flatMap(list => list.messages)
            ];
            if (bundledRecords.some(msg => isExpiredDisappearingMessage(msg, uploadNow))) {
                throw new Boom('a bundled message expired while the bundle was built', { statusCode: 409 });
            }
            ;
            ({ directPath } = await waUploadToServer(encFilePath, {
                mediaType: 'group-history',
                fileEncSha256B64: fileEncSha256.toString('base64'),
                timeoutMs: options.mediaUploadTimeoutMs
            }));
        }
        finally {
            await fs.unlink(encFilePath).catch(() => { });
        }
        if (!directPath) {
            throw new Boom('group history upload returned no direct path', { statusCode: 502 });
        }
        const metadata = {
            historyReceivers,
            oldestMessageTimestampInWindow: toNumber(selected[selected.length - 1].messageTimestamp),
            messageCount: selected.length
        };
        const userJid = authState.creds.me.id;
        const bundleSecret = randomBytes(32);
        const reportingNode = buildGroupHistoryReportingNode(generateGroupHistoryReportingTokens(encodedHistory, bundleSecret, jidNormalizedUser(authState.creds.me?.lid || userJid), groupJid));
        const bundle = generateWAMessageFromContent(groupJid, {
            messageHistoryBundle: {
                mimetype: GROUP_HISTORY_MIMETYPE,
                fileSha256,
                fileEncSha256,
                mediaKey,
                directPath,
                mediaKeyTimestamp: unixTimestampSeconds(),
                messageHistoryMetadata: metadata
            },
            messageContextInfo: { messageSecret: bundleSecret }
        }, { userJid });
        const sendNotice = options.sendNotice !== false;
        await relayMessageInternal(groupJid, bundle.message, {
            messageId: bundle.key.id,
            groupDirectReceivers: historyReceivers,
            additionalNodes: reportingNode ? [reportingNode] : undefined,
            awaitServerAck: sendNotice
        });
        if (sendNotice) {
            bundle.status = proto.WebMessageInfo.Status.SERVER_ACK;
        }
        emitOwnMessage(bundle);
        const result = { bundle, sharedMessageKeys: selected.map(msg => msg.key) };
        if (!sendNotice) {
            return result;
        }
        const notice = generateWAMessageFromContent(groupJid, { messageHistoryNotice: { messageHistoryMetadata: metadata } }, { userJid });
        try {
            await relayMessage(groupJid, notice.message, { messageId: notice.key.id, useCachedGroupMetadata: false });
        }
        catch (err) {
            logger.warn({ err, group: groupJid, bundle: bundle.key.id }, 'failed to send the group history notice');
            result.noticeError = err instanceof Error ? err : new Error(String(err));
            return result;
        }
        emitOwnMessage(notice);
        result.notice = notice;
        return result;
    };
    /**
     * Download helpers that auto-inject the per-socket `mediaHost` (the
     * hostname WhatsApp returned in the last `media_conn` IQ — see
     * `refreshMediaConn` above). Routing downloads through the assigned
     * host avoids hitting the wrong shard / regional CDN and matches the
     * behavior the upload path already has via `getWAUploadToServer`.
     *
     * Callers can still pass `options.host` to override (e.g. to follow a
     * redirect to a different shard); the auto-injection only fills the
     * default. Callers can also still import the standalone utilities
     * `downloadMediaMessage` / `downloadContentFromMessage` if they want
     * to bypass the socket binding entirely (e.g. historical messages
     * downloaded after the socket has closed).
     */
    const withSocketDownloadDefaults = (opts) => ({
        host: getMediaHost(),
        ...(config.fetchAgent ? { agent: config.fetchAgent } : {}),
        ...opts,
        options: httpRequestOptions || opts?.options
            ? {
                ...httpRequestOptions,
                ...opts?.options
            }
            : undefined
    });
    const downloadMediaMessageWithHost = (...[message, type, options, ctx]) => downloadMediaMessage(message, type, withSocketDownloadDefaults(options), ctx);
    const downloadContentFromMessageWithHost = (message, type, opts = {}) => downloadContentFromMessage(message, type, withSocketDownloadDefaults(opts));
    return {
        ...sock,
        userDevicesCache,
        devicesMutex,
        scheduledMessageCache,
        unscheduleMessage,
        issuePrivacyTokens,
        assertSessions,
        relayMessage,
        sendGroupHistory,
        resetGroupSenderKeyMemory,
        sendReceipt,
        sendReceipts,
        readMessages,
        refreshMediaConn,
        getMediaHost,
        getMediaUrl: (directPath) => getUrlFromDirectPath(directPath, getMediaHost()),
        downloadMediaMessage: downloadMediaMessageWithHost,
        downloadContentFromMessage: downloadContentFromMessageWithHost,
        waUploadToServer,
        fetchPrivacySettings,
        sendPeerDataOperationMessage,
        createParticipantNodes,
        getUSyncDevices,
        messageRetryManager,
        updateMemberLabel,
        updateMediaMessage: async (message) => {
            // a sticker pack's ZIP is re-uploaded like any other media; it only has a directPath
            const stickerPack = extractMessageContent(message.message)?.stickerPackMessage;
            const content = stickerPack ? undefined : assertMediaContent(message.message);
            const mediaKey = (stickerPack ?? content).mediaKey;
            const meId = authState.creds.me.id;
            const node = encryptMediaRetryRequest(message.key, mediaKey, meId);
            let error = undefined;
            await Promise.all([
                sendNode(node),
                waitForMsgMediaUpdate(async (update) => {
                    const result = update.find(c => c.key.id === message.key.id);
                    if (result) {
                        if (result.error) {
                            error = result.error;
                        }
                        else {
                            try {
                                const media = decryptMediaRetryData(result.media, mediaKey, result.key.id);
                                if (media.result !== proto.MediaRetryNotification.ResultType.SUCCESS) {
                                    const resultStr = proto.MediaRetryNotification.ResultType[media.result];
                                    throw new Boom(`Media re-upload failed by device (${resultStr})`, {
                                        data: media,
                                        statusCode: getStatusCodeForMediaRetry(media.result) || 404
                                    });
                                }
                                if (!media.directPath) {
                                    throw new Boom('Media re-upload returned no directPath', { data: media, statusCode: 502 });
                                }
                                if (stickerPack) {
                                    stickerPack.directPath = media.directPath;
                                }
                                else {
                                    content.directPath = media.directPath;
                                    content.url = getUrlFromDirectPath(media.directPath, getMediaHost());
                                }
                                logger.debug({ directPath: media.directPath, key: result.key }, 'media update successful');
                            }
                            catch (err) {
                                error = err;
                            }
                        }
                        return true;
                    }
                })
            ]);
            if (error) {
                throw error;
            }
            ev.emit('messages.update', [{ key: message.key, update: { message: message.message } }]);
            return message;
        },
        sendMessage: async (jid, content, options = {}) => {
            const userJid = authState.creds.me.id;
            if (typeof content === 'object' &&
                'disappearingMessagesInChat' in content &&
                typeof content['disappearingMessagesInChat'] !== 'undefined' &&
                isJidGroup(jid)) {
                if (options.scheduledTimestamp !== undefined) {
                    throw new Boom('A group setting change cannot be scheduled', { statusCode: 400 });
                }
                const { disappearingMessagesInChat } = content;
                const value = typeof disappearingMessagesInChat === 'boolean'
                    ? disappearingMessagesInChat
                        ? WA_DEFAULT_EPHEMERAL
                        : 0
                    : disappearingMessagesInChat;
                await groupToggleEphemeral(jid, value);
            }
            else {
                const isDeleteMsg = 'delete' in content && !!content.delete;
                const isEditMsg = 'edit' in content && !!content.edit;
                if (options.groupStatus && !isJidGroup(jid)) {
                    throw new Boom('Group statuses can only be sent to a group', { statusCode: 400 });
                }
                const statusMentions = [...new Set(options.statusMentions ?? [])];
                if (statusMentions.length) {
                    if (!isJidStatusBroadcast(jid)) {
                        throw new Boom('Status mentions can only be sent with a status@broadcast status', { statusCode: 400 });
                    }
                    const invalid = statusMentions.filter(target => !isJidGroup(target) && !isPnUser(target) && !isLidUser(target));
                    if (invalid.length) {
                        throw new Boom(`Status mentions must be user or group JIDs: ${invalid.join(', ')}`, { statusCode: 400 });
                    }
                    if (statusMentions.length > MAX_STATUS_MENTIONS) {
                        throw new Boom(`A status can mention at most ${MAX_STATUS_MENTIONS} users or groups`, {
                            statusCode: 400
                        });
                    }
                }
                const association = 'association' in content ? content.association : undefined;
                const albumParentKey = 'albumParentKey' in content ? content.albumParentKey : undefined;
                if (association && albumParentKey) {
                    throw new Boom('Use either association or albumParentKey', { statusCode: 400 });
                }
                const parent = association?.parent;
                const parentKey = parent ? ('key' in parent ? parent.key : parent) : albumParentKey;
                let associationType;
                if (association) {
                    const { type } = association;
                    const isImage = 'image' in content;
                    const isVideo = 'video' in content;
                    const expectedContent = type === 'HD'
                        ? !isImage && !isVideo && 'image or video'
                        : type.endsWith('_VIDEO_DUAL_UPLOAD')
                            ? !isVideo && 'video'
                            : (type === 'MEDIA_POLL' || type.endsWith('_IMAGE_DUAL_UPLOAD')) && !isImage && 'image';
                    if (expectedContent) {
                        throw new Boom(`Association type ${type} requires ${expectedContent} content`, { statusCode: 400 });
                    }
                    const name = type === 'HD' ? (isImage ? 'HD_IMAGE_DUAL_UPLOAD' : 'HD_VIDEO_DUAL_UPLOAD') : type;
                    if (!Object.prototype.hasOwnProperty.call(messageAssociationTypes, name)) {
                        throw new Boom(`Unknown association type ${type}`, { statusCode: 400 });
                    }
                    associationType = messageAssociationTypes[name];
                    if ((associationType === AssociationType.HD_IMAGE_DUAL_UPLOAD ||
                        associationType === AssociationType.HD_VIDEO_DUAL_UPLOAD ||
                        associationType === AssociationType.HEVC_VIDEO_DUAL_UPLOAD) &&
                        (isEditMsg ||
                            ('viewOnce' in content && content.viewOnce) ||
                            options.broadcast ||
                            isJidBroadcast(jid) ||
                            ('video' in content && (content.ptv || content.gifPlayback)))) {
                        throw new Boom(`Association type ${type} requires a regular ${isImage ? 'image' : 'video'}`, {
                            statusCode: 400
                        });
                    }
                }
                const newsletterTarget = isJidNewsletter(jid)
                    ? isDeleteMsg
                        ? content.delete
                        : isEditMsg
                            ? content.edit
                            : undefined
                    : undefined;
                const targetJid = newsletterTarget?.remoteJid;
                if (typeof targetJid === 'string' && jidNormalizedUser(targetJid) !== jidNormalizedUser(jid)) {
                    throw new Boom('Channel mutation key must match the destination channel', { statusCode: 400 });
                }
                const newsletterTargetId = newsletterTarget?.id;
                if (newsletterTarget && !newsletterTargetId) {
                    throw new Boom('Channel edits and deletes require the original message ID', { statusCode: 400 });
                }
                if (newsletterTargetId &&
                    isDeleteMsg &&
                    !newsletterTarget?.server_id &&
                    !newsletterServerIds?.get(newsletterAckKey(jid, newsletterTargetId))) {
                    throw new Boom('Channel deletes require the original server ID (server_id). Wait for the ACK or use the key from messages.update.', { statusCode: 400 });
                }
                const newsletterReactKey = isJidNewsletter(jid) && 'react' in content ? content.react?.key : undefined;
                if (typeof newsletterReactKey?.remoteJid === 'string' &&
                    jidNormalizedUser(newsletterReactKey.remoteJid) !== jidNormalizedUser(jid)) {
                    throw new Boom('Channel reaction key must match the destination channel', { statusCode: 400 });
                }
                const newsletterReactionServerId = newsletterReactKey
                    ? newsletterReactKey.server_id ||
                        (newsletterReactKey.id ? newsletterServerIds?.get(newsletterAckKey(jid, newsletterReactKey.id)) : undefined)
                    : undefined;
                // captured with the server ID, before generation can touch the key
                const newsletterReactionTargetId = newsletterReactKey?.id ?? undefined;
                if (newsletterReactKey && !newsletterReactionServerId) {
                    throw new Boom('Channel reactions require the original server ID (server_id). Wait for the ACK or use the key from messages.update.', { statusCode: 400 });
                }
                const scheduledTimestamp = options.scheduledTimestamp === undefined ? undefined : toScheduledSeconds(options.scheduledTimestamp);
                if (options.scheduledTimestamp !== undefined) {
                    if (!scheduledTimestamp) {
                        throw new Boom('scheduledTimestamp must be a Date or a time in unix seconds', { statusCode: 400 });
                    }
                    if (scheduledTimestamp <= unixTimestampSeconds()) {
                        throw new Boom('A message can only be scheduled for a time in the future', { statusCode: 400 });
                    }
                    // WAWebIsScheduledMessagesAvailableForChat: not channels, bots, status or broadcasts
                    if (!(isPnUser(jid) || isLidUser(jid) || isJidGroup(jid)) || isJidBot(jid)) {
                        throw new Boom('Messages can only be scheduled in individual chats and groups', { statusCode: 400 });
                    }
                    if (isDeleteMsg ||
                        isEditMsg ||
                        association ||
                        albumParentKey ||
                        options.groupStatus ||
                        statusMentions.length ||
                        options.broadcast) {
                        throw new Boom('Edits, deletes, associations and statuses cannot be scheduled', { statusCode: 400 });
                    }
                }
                const generationOptions = {
                    logger,
                    userJid,
                    getUrlInfo: text => getUrlInfo(text, {
                        thumbnailWidth: linkPreviewImageThumbnailWidth,
                        fetchOpts: {
                            timeout: 3000,
                            ...(httpRequestOptions || {})
                        },
                        logger,
                        uploadImage: generateHighQualityLinkPreview ? waUploadToServer : undefined
                    }),
                    getProfilePicUrl: sock.profilePictureUrl,
                    getCallLink: sock.createCallLink,
                    upload: waUploadToServer,
                    mediaCache: config.mediaCache,
                    options: config.options,
                    messageId: generateMessageIDV2(sock.user?.id),
                    ...options
                };
                if (!albumParentKey &&
                    associationType !== AssociationType.MEDIA_ALBUM &&
                    parentKey?.id &&
                    parentKey.fromMe !== false) {
                    const pending = pendingMessageAcks.get(messageAckKey(parentKey.remoteJid ?? jid, parentKey.id));
                    if (pending && !pending.mutation) {
                        await waitForAck(pending);
                    }
                }
                const fullMsg = await generateWAMessage(jid, content, generationOptions);
                if (associationType !== undefined && parentKey) {
                    associateMessage(fullMsg, associationType, parentKey, !!newsletterTargetId, jid);
                }
                const isEventMsg = 'event' in content && !!content.event;
                const isPinMsg = 'pin' in content && !!content.pin;
                const isPollMessage = 'poll' in content && !!content.poll;
                const additionalAttributes = {};
                const additionalNodes = [];
                if (newsletterTargetId) {
                    await relayMessageInternal(jid, isDeleteMsg ? {} : fullMsg.message.protocolMessage.editedMessage, {
                        messageId: newsletterTargetId,
                        newsletterSubscriberOnly: options.newsletterSubscriberOnly,
                        newsletterMutation: isDeleteMsg ? 'revoke' : 'edit'
                    });
                    emitOwnMessage(fullMsg);
                    return fullMsg;
                }
                else if (isDeleteMsg) {
                    if (isJidGroup(content.delete?.remoteJid) && !content.delete?.fromMe) {
                        additionalAttributes.edit = '8';
                    }
                    else {
                        additionalAttributes.edit = '7';
                    }
                }
                else if (isEditMsg) {
                    additionalAttributes.edit = '1';
                }
                else if (isPinMsg) {
                    additionalAttributes.edit = '2';
                }
                else if (isPollMessage) {
                    additionalNodes.push({
                        tag: 'meta',
                        attrs: {
                            polltype: 'creation'
                        }
                    });
                }
                else if (isEventMsg) {
                    additionalNodes.push({
                        tag: 'meta',
                        attrs: {
                            event_type: 'creation'
                        }
                    });
                }
                const bizNode = getBizNodeForMessage(fullMsg.message);
                if (bizNode) {
                    additionalNodes.push(bizNode);
                }
                if (statusMentions.length) {
                    additionalNodes.push({
                        tag: 'meta',
                        attrs: {},
                        content: [
                            {
                                tag: 'mentioned_users',
                                attrs: {},
                                content: statusMentions.map(target => ({ tag: 'to', attrs: { jid: target } }))
                            }
                        ]
                    });
                }
                let scheduled;
                let encMediaType;
                if (scheduledTimestamp) {
                    const reason = getUnschedulableReason(fullMsg.message);
                    if (reason) {
                        throw new Boom(`This message cannot be scheduled: ${reason}`, { statusCode: 400 });
                    }
                    // WAWebScheduledMsgSenderJob.maybeWrapScheduledMessageForSend: the stanza keeps the type and
                    // mediatype of the message inside, and the key goes in <meta type="scheduled_message">
                    const original = fullMsg.message;
                    scheduled = encryptScheduledMessage(original);
                    additionalAttributes.type = getMessageType(original);
                    encMediaType = getEncMediaType(original);
                    additionalNodes.push(buildScheduledMessageMetaNode(scheduled.revealKeyId, {
                        scheduledTimestamp,
                        revealKey: scheduled.revealKey
                    }));
                    fullMsg.message = scheduled.wrapped;
                    // stored before the send, so a post that arrives with the ack finds it
                    await rememberScheduledMessage(fullMsg.key, scheduled, scheduledTimestamp);
                }
                // Keep local per-group serialization for regular sends without holding
                // the group mutex while a scheduled send waits for the server ack.
                const relay = scheduled ? relayMessageInternal : relayMessage;
                try {
                    await relay(jid, fullMsg.message, {
                        messageId: fullMsg.key.id,
                        useCachedGroupMetadata: options.useCachedGroupMetadata,
                        newsletterSubscriberOnly: options.newsletterSubscriberOnly,
                        additionalAttributes,
                        statusJidList: options.statusJidList,
                        groupStatus: options.groupStatus,
                        additionalNodes,
                        newsletterMessage: fullMsg,
                        newsletterReactionServerId,
                        newsletterReactionTargetId,
                        // a scheduled message is accepted only once the server acks it
                        ...(scheduled ? { awaitServerAck: true, encMediaType } : {})
                    });
                }
                catch (error) {
                    // keep the record when the outcome is unknown (timeout, lost connection), so a later post still matches
                    const statusCode = error instanceof Boom ? error.output.statusCode : undefined;
                    if (scheduled &&
                        statusCode !== DisconnectReason.timedOut &&
                        statusCode !== DisconnectReason.connectionClosed) {
                        await forgetScheduledMessage(fullMsg.key, scheduled.revealKeyId);
                    }
                    if (scheduled && error instanceof Boom && error.output.statusCode === SCHEDULED_MESSAGE_LIMIT_NACK_CODE) {
                        throw new Boom('This chat already has as many scheduled messages as WhatsApp allows', {
                            statusCode: SCHEDULED_MESSAGE_LIMIT_NACK_CODE,
                            data: { key: fullMsg.key }
                        });
                    }
                    throw error;
                }
                emitOwnMessage(fullMsg);
                if (statusMentions.length) {
                    await sendStatusMentionNotices(fullMsg.key, statusMentions);
                }
                return fullMsg;
            }
        }
    };
};
