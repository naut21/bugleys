import { Boom } from '@hapi/boom';
import { isSignalError } from 'libsignal';
import { proto } from 'protococktail';
import { areJidsSameUser, getBinaryNodeChild, isHostedLidUser, isHostedPnUser, isJidBroadcast, isJidGroup, isJidMetaAI, isJidNewsletter, isJidStatusBroadcast, isLidUser, isPnUser, jidDecode, jidNormalizedUser, WADeviceId } from '../WABinary/index.js';
import { isBotJid } from './bot-message.js';
import { describeError } from './describe-error.js';
import { unpadRandomMax16 } from './generics.js';
import { hasGroupStatusWrapper, isGroupStatusStanza } from './group-status.js';
import { inboundDecryptions } from './inbound-decryption.js';
import { hasContent } from './message-fields.js';
import { RetryReason } from './message-retry-manager.js';
export const getDecryptionJid = async (sender, repository) => {
    if (isLidUser(sender) || isHostedLidUser(sender)) {
        return sender;
    }
    const mapped = await repository.lidMapping.getLIDForPN(sender);
    return mapped || sender;
};
const storeMappingFromEnvelope = async (stanza, sender, repository, decryptionJid, logger) => {
    const { senderAlt } = extractAddressingContext(stanza);
    if (senderAlt && isLidUser(senderAlt) && isPnUser(sender) && decryptionJid === sender) {
        try {
            await repository.lidMapping.storeLIDPNMappings([{ lid: senderAlt, pn: sender }]);
            await repository.migrateSession(sender, senderAlt);
            logger.debug({ pnServer: jidDecode(sender)?.server, lidServer: jidDecode(senderAlt)?.server }, 'Stored LID mapping from envelope');
        }
        catch (error) {
            logger.warn({ error: describeError(error) }, 'Failed to store LID mapping');
        }
    }
};
export const NO_MESSAGE_FOUND_ERROR_TEXT = 'Message absent from node';
export const MISSING_KEYS_ERROR_TEXT = 'Key used already or never filled';
export const ACCOUNT_RESTRICTED_TEXT = 'Your account has been restricted';
export const DECRYPTION_RETRY_CONFIG = {
    maxRetries: 3,
    baseDelayMs: 100,
    sessionRecordErrors: ['No session record', 'SessionError: No session record']
};
export const NACK_REASONS = {
    SenderReachoutTimelocked: 463,
    ParsingError: 487,
    UnrecognizedStanza: 488,
    UnrecognizedStanzaClass: 489,
    UnrecognizedStanzaType: 490,
    InvalidProtobuf: 491,
    InvalidHostedCompanionStanza: 493,
    MissingMessageSecret: 495,
    SignalErrorOldCounter: 496,
    MessageDeletedOnPeer: 499,
    UnhandledError: 500,
    UnsupportedAdminRevoke: 550,
    UnsupportedLIDGroup: 551,
    DBOperationFailed: 552
};
export const SERVER_ERROR_CODES = {
    MessageAccountRestriction: '463',
    SmaxInvalid: '479'
};
export const extractAddressingContext = (stanza) => {
    let senderAlt;
    let recipientAlt;
    const sender = stanza.attrs.participant || stanza.attrs.from;
    const recipient = stanza.attrs.recipient;
    const addressingMode = stanza.attrs.addressing_mode || (sender?.endsWith('lid') ? 'lid' : 'pn');
    const recipientIsLid = recipient ? isLidUser(recipient) || isHostedLidUser(recipient) : addressingMode === 'lid';
    if (addressingMode === 'lid') {
        senderAlt =
            stanza.attrs.participant_pn || stanza.attrs.sender_pn || (!recipient ? stanza.attrs.peer_recipient_pn : undefined);
    }
    else {
        senderAlt =
            stanza.attrs.participant_lid ||
                stanza.attrs.sender_lid ||
                (!recipient ? stanza.attrs.peer_recipient_lid : undefined);
    }
    if (recipientIsLid) {
        recipientAlt = stanza.attrs.peer_recipient_pn || stanza.attrs.recipient_pn;
    }
    else {
        recipientAlt = stanza.attrs.peer_recipient_lid || stanza.attrs.recipient_lid;
    }
    return {
        addressingMode,
        senderAlt,
        recipientAlt
    };
};
export const unwrapDeviceSentMessage = (msg) => {
    const inner = msg.deviceSentMessage?.message;
    if (!inner) {
        return msg;
    }
    const outerContext = msg.messageContextInfo;
    if (!outerContext) {
        return inner;
    }
    const innerContext = inner.messageContextInfo;
    const context = {
        ...outerContext,
        ...Object.fromEntries(Object.entries(innerContext ?? {}).filter(([, value]) => value !== null && value !== undefined))
    };
    if (!innerContext?.threadId?.length && outerContext.threadId?.length) {
        context.threadId = outerContext.threadId;
    }
    inner.messageContextInfo = context;
    return inner;
};
const getSenderDevice = (author) => {
    if (isJidNewsletter(author) || isBotJid(author)) {
        return undefined;
    }
    return jidDecode(author)?.device ?? WADeviceId.PRIMARY;
};
export function decodeMessageNode(stanza, meId, meLid) {
    let msgType;
    let chatId;
    let author;
    let fromMe = false;
    const msgId = stanza.attrs.id;
    const from = stanza.attrs.from;
    let participant = stanza.attrs.participant;
    const recipient = stanza.attrs.recipient;
    if (!msgId) {
        throw new Boom('Invalid message stanza: missing id attribute', { data: stanza });
    }
    if (!from) {
        throw new Boom('Invalid message stanza: missing from attribute', { data: stanza });
    }
    const addressingContext = extractAddressingContext(stanza);
    const isMe = (jid) => isLidUser(jid) || isHostedLidUser(jid) ? !!meLid && areJidsSameUser(jid, meLid) : areJidsSameUser(jid, meId);
    const metaAttrs = getBinaryNodeChild(stanza, 'meta')?.attrs;
    const targetChatJid = metaAttrs?.target_chat_jid_lid || metaAttrs?.target_chat_jid;
    const fromIsMetaAI = isJidMetaAI(from);
    const isInlinePnBotReply = !fromIsMetaAI && isBotJid(from) && Boolean(getBinaryNodeChild(stanza, 'bot')) && Boolean(targetChatJid);
    const fromIsStatusBroadcast = isJidStatusBroadcast(from);
    const fromIsBroadcast = isJidBroadcast(from);
    if (isInlinePnBotReply && targetChatJid) {
        msgType = 'chat';
        chatId = jidNormalizedUser(targetChatJid);
        participant = from;
        author = from;
    }
    else if (isPnUser(from) || isLidUser(from) || isHostedLidUser(from) || isHostedPnUser(from)) {
        fromMe = isMe(from);
        if (recipient && (!isJidMetaAI(recipient) || fromMe)) {
            if (!fromMe) {
                throw new Boom('receipient present, but msg not from me', { data: stanza });
            }
            chatId = recipient;
        }
        else {
            chatId = from;
        }
        msgType = 'chat';
        author = from;
    }
    else if (fromIsMetaAI) {
        msgType = 'chat';
        if (targetChatJid) {
            chatId = jidNormalizedUser(targetChatJid);
            participant = from;
        }
        else {
            chatId = from;
        }
        author = from;
    }
    else if (isJidGroup(from)) {
        if (!participant) {
            throw new Boom('No participant in group message');
        }
        fromMe = isMe(participant);
        msgType = 'group';
        author = participant;
        chatId = from;
    }
    else if (fromIsBroadcast) {
        if (!participant) {
            throw new Boom('No participant in group message');
        }
        const isParticipantMe = isMe(participant);
        if (fromIsStatusBroadcast) {
            msgType = isParticipantMe ? 'direct_peer_status' : 'other_status';
        }
        else {
            msgType = isParticipantMe ? 'peer_broadcast' : 'other_broadcast';
        }
        fromMe = isParticipantMe;
        chatId = from;
        author = participant;
    }
    else if (isJidNewsletter(from)) {
        msgType = 'newsletter';
        chatId = from;
        author = from;
        fromMe = isMe(from);
    }
    else {
        throw new Boom('Unknown message type', { data: stanza });
    }
    const pushname = stanza?.attrs?.notify;
    const chatIsGroup = isJidGroup(chatId);
    const chatIsBroadcast = isJidBroadcast(chatId);
    const hasDirectAlt = !chatIsGroup && !chatIsBroadcast && !isJidMetaAI(chatId) && !fromIsMetaAI && !isInlinePnBotReply;
    const key = {
        remoteJid: chatId,
        remoteJidAlt: hasDirectAlt
            ? fromMe && recipient && chatId === recipient
                ? addressingContext.recipientAlt
                : addressingContext.senderAlt
            : undefined,
        remoteJidUsername: hasDirectAlt
            ? fromMe
                ? stanza.attrs.peer_recipient_username || stanza.attrs.recipient_username
                : stanza.attrs.username || stanza.attrs.peer_recipient_username || stanza.attrs.recipient_username
            : undefined,
        fromMe,
        id: msgId,
        participant,
        participantAlt: chatIsGroup || chatIsBroadcast ? addressingContext.senderAlt : undefined,
        participantUsername: stanza.attrs.participant
            ? stanza.attrs.participant_username ||
                (isJidStatusBroadcast(chatId) && !fromMe ? stanza.attrs.username : undefined)
            : undefined,
        addressingMode: addressingContext.addressingMode,
        device: getSenderDevice(author),
        ...(msgType === 'newsletter' && stanza.attrs.server_id ? { server_id: stanza.attrs.server_id } : {})
    };
    const fullMessage = {
        key,
        category: stanza.attrs.category,
        messageTimestamp: +stanza.attrs.t,
        pushName: pushname,
        statusKind: fromIsStatusBroadcast
            ? 'personal'
            : stanza.tag === 'status'
                ? msgType === 'group'
                    ? 'group'
                    : msgType === 'newsletter'
                        ? 'channel'
                        : undefined
                : undefined,
        broadcast: fromIsBroadcast
    };
    if (isGroupStatusStanza(stanza)) {
        fullMessage.isGroupStatus = true;
    }
    if (key.fromMe) {
        fullMessage.status = proto.WebMessageInfo.Status.SERVER_ACK;
    }
    return {
        fullMessage,
        author,
        sender: msgType === 'chat' ? author : chatId,
        msgType
    };
}
export const UNSUPPORTED_STATUS_SESSION_ERROR_TEXT = 'Signal repository does not support status sessions';
function assertStatusSessionSupport(repository, scope) {
    if (scope && !repository.supportsStatusSessions)
        throw new Error(UNSUPPORTED_STATUS_SESSION_ERROR_TEXT);
}
export const decryptMessageNode = (stanza, meId, meLid, repository, logger, statusSessionMode = 1, inbound) => {
    const open = async (options, call) => {
        if (!inbound)
            return call(options);
        inboundDecryptions.set(options, inbound);
        try {
            return await call(options);
        }
        finally {
            inboundDecryptions.delete(options);
        }
    };
    const { fullMessage, author, sender, msgType } = decodeMessageNode(stanza, meId, meLid);
    let firstFailure;
    return {
        fullMessage,
        category: stanza.attrs.category,
        author,
        getRetryReason: () => firstFailure?.reason,
        async decrypt() {
            firstFailure = undefined;
            let decryptables = 0;
            let isGroupPartRead = false;
            if (Array.isArray(stanza.content)) {
                for (const { tag, attrs, content } of stanza.content) {
                    if (tag === 'verified_name' && content instanceof Uint8Array) {
                        const cert = proto.VerifiedNameCertificate.decode(content);
                        const details = proto.VerifiedNameCertificate.Details.decode(cert.details);
                        fullMessage.verifiedBizName = details.verifiedName;
                    }
                    if (tag === 'unavailable' && attrs.type === 'view_once') {
                        fullMessage.key.isViewOnce = true;
                    }
                    if (attrs.count && tag === 'enc') {
                        fullMessage.retryCount = Number(attrs.count);
                    }
                    if (tag !== 'enc' && tag !== 'plaintext') {
                        continue;
                    }
                    if (!(content instanceof Uint8Array)) {
                        continue;
                    }
                    if (tag === 'enc' && attrs.type === 'skmsg' && attrs.mediatype === 'group_history' && !content.length) {
                        continue;
                    }
                    decryptables += 1;
                    let msgBuffer;
                    const groupCipher = msgType === 'group' && tag === 'enc' && attrs.type === 'skmsg';
                    let decryptionJid = author;
                    if (!groupCipher || (fullMessage.key.participantAlt && isPnUser(author))) {
                        decryptionJid = await getDecryptionJid(author, repository);
                        if (tag !== 'plaintext')
                            await storeMappingFromEnvelope(stanza, author, repository, decryptionJid, logger);
                    }
                    try {
                        const e2eType = tag === 'plaintext' ? 'plaintext' : attrs.type;
                        switch (e2eType) {
                            case 'skmsg':
                                msgBuffer = await open({ group: sender, authorJid: author, msg: content }, options => repository.decryptGroupMessage(options));
                                break;
                            case 'pkmsg':
                            case 'msg': {
                                const sessionScope = getStatusSessionScope(stanza, statusSessionMode);
                                assertStatusSessionSupport(repository, sessionScope);
                                msgBuffer = await open({
                                    jid: decryptionJid,
                                    type: e2eType,
                                    ciphertext: content,
                                    sessionScope
                                }, options => repository.decryptMessage(options));
                                break;
                            }
                            case 'plaintext':
                                msgBuffer = content;
                                break;
                            default:
                                throw new Error(`Unknown e2e type: ${e2eType}`);
                        }
                        let msg = proto.Message.decode(e2eType !== 'plaintext' ? unpadRandomMax16(msgBuffer) : msgBuffer);
                        msg = unwrapDeviceSentMessage(msg);
                        if (msg.groupStatusMessageV2?.message && isJidGroup(fullMessage.key.remoteJid ?? undefined)) {
                            fullMessage.statusKind = 'group';
                        }
                        if (msg.senderKeyDistributionMessage) {
                            try {
                                await repository.processSenderKeyDistributionMessage({
                                    authorJid: author,
                                    item: msg.senderKeyDistributionMessage
                                });
                            }
                            catch (err) {
                                logger.error({ msgId: fullMessage.key.id, err: describeError(err) }, 'failed to process sender key distribution message');
                            }
                        }
                        if (fullMessage.message) {
                            Object.assign(fullMessage.message, msg);
                        }
                        else {
                            fullMessage.message = msg;
                        }
                        if (e2eType === 'skmsg') {
                            isGroupPartRead = hasContent(msg);
                        }
                    }
                    catch (err) {
                        if (inbound?.isStopped)
                            throw err;
                        const decodedAuthor = jidDecode(author);
                        const errorContext = {
                            msgId: fullMessage.key.id,
                            err: describeError(err),
                            messageType: tag === 'plaintext' ? 'plaintext' : attrs.type,
                            server: decodedAuthor?.server,
                            device: decodedAuthor?.device ?? 0,
                            isSessionRecordError: isSessionRecordError(err)
                        };
                        logger.error(errorContext, 'failed to decrypt message');
                        fullMessage.messageStubType = proto.WebMessageInfo.StubType.CIPHERTEXT;
                        const errorMessage = safeGetErrorMessage(err);
                        fullMessage.messageStubParameters = [errorMessage];
                        if (errorMessage !== MISSING_KEYS_ERROR_TEXT)
                            firstFailure ?? (firstFailure = { reason: toRetryReason(err) });
                        if (errorMessage === UNSUPPORTED_STATUS_SESSION_ERROR_TEXT)
                            return;
                    }
                }
            }
            if (msgType === 'group' && hasGroupStatusWrapper(fullMessage.message)) {
                fullMessage.isGroupStatus = true;
            }
            if (isGroupPartRead && !firstFailure) {
                delete fullMessage.messageStubType;
                delete fullMessage.messageStubParameters;
            }
            if (!decryptables) {
                fullMessage.messageStubType = proto.WebMessageInfo.StubType.CIPHERTEXT;
                fullMessage.messageStubParameters = [NO_MESSAGE_FOUND_ERROR_TEXT];
            }
        }
    };
};
function isSessionRecordError(error) {
    const errorMessage = error?.message || error?.toString() || '';
    return DECRYPTION_RETRY_CONFIG.sessionRecordErrors.some(errorPattern => errorMessage.includes(errorPattern));
}
function toRetryReason(error) {
    if (isSignalError(error, 'NO_SESSION'))
        return RetryReason.SignalErrorNoSession;
    if (isSignalError(error, 'INVALID_KEY'))
        return RetryReason.SignalErrorInvalidKey;
    if (isSignalError(error, 'INVALID_MESSAGE')) {
        if (/BadMac|authentication failed/.test(error.message))
            return RetryReason.SignalErrorBadMac;
        if (error.message.includes('exceeds future limit'))
            return RetryReason.SignalErrorFutureMessage;
        return RetryReason.SignalErrorInvalidMessage;
    }
}
export function getStatusSessionScope(stanza, mode = 1) {
    const from = stanza.attrs.from;
    if (!from)
        return undefined;
    const scope = getBinaryNodeChild(stanza, 'meta')?.attrs.session_scope;
    const statusContext = isJidStatusBroadcast(from) || (stanza.tag === 'status' && isJidGroup(from) && scope === 'status');
    return statusContext && (mode === 3 || (mode !== 0 && scope === 'status')) ? 'status' : undefined;
}
function safeGetErrorMessage(error) {
    if (error instanceof Error) {
        return error.message;
    }
    if (typeof error === 'object' && error !== null && 'message' in error) {
        return String(error.message);
    }
    return String(error);
}
