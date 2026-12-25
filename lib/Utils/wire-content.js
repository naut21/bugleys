import { getFutureProofMessage, wrapContent } from './future-proof-message.js';
import { getContentType } from './messages.js';
/** normalizeMessageContent unwraps five levels too, and `deviceSentMessage` or an edit can add one each */
const MAX_DEPTH = 7;
/** The context info of content without wrappers */
export const getContextInfo = (content) => {
    const type = getContentType(content);
    return type && content[type]?.contextInfo;
};
/** The quoted message gets the wrappers a message of its kind has (WAWebE2EProtoGenerator builds both the same way) */
const wrapQuotedMessage = (content) => {
    const quoted = getContextInfo(content)?.quotedMessage;
    if (!quoted || getFutureProofMessage(quoted))
        return content;
    let quotedMessage = quoted.documentMessage?.caption ? wrapContent('documentWithCaptionMessage', quoted) : quoted;
    if (getContextInfo(quoted)?.groupMentions?.length) {
        quotedMessage = wrapContent('groupMentionedMessage', quotedMessage);
    }
    if (quotedMessage === quoted)
        return content;
    const type = getContentType(content);
    const payload = content[type];
    return { ...content, [type]: { ...payload, contextInfo: { ...payload.contextInfo, quotedMessage } } };
};
/**
 * Puts content in the wrappers WhatsApp Web sends it in (WAWebE2EProtoGenerator): documents with a caption, and voice
 * notes that play once. Runs right before a message is encoded, so callers, events and `patchMessageBeforeSending`
 * keep seeing the plain form. Content that already has its wrapper stays as it is.
 *
 * @param message - the content. It is not changed
 * @param wrapDocument - whether a document at this level still needs its wrapper
 * @param depth - how many levels were opened so far
 * @returns the content to encode, or `message` itself if it needs no wrapper
 */
export const toWireContent = (message, wrapDocument = true, depth = 0) => {
    if (message.conversation || depth > MAX_DEPTH)
        return message;
    if (message.extendedTextMessage) {
        return message.extendedTextMessage.contextInfo?.quotedMessage ? wrapQuotedMessage(message) : message;
    }
    const { deviceSentMessage, protocolMessage } = message;
    if (deviceSentMessage?.message) {
        const inner = toWireContent(deviceSentMessage.message, true, depth + 1);
        return inner === deviceSentMessage.message
            ? message
            : { ...message, deviceSentMessage: { ...deviceSentMessage, message: inner } };
    }
    if (protocolMessage) {
        if (!protocolMessage.editedMessage)
            return message;
        const editedMessage = toWireContent(protocolMessage.editedMessage, true, depth + 1);
        return editedMessage === protocolMessage.editedMessage
            ? message
            : { ...message, protocolMessage: { ...protocolMessage, editedMessage } };
    }
    const wrapper = getFutureProofMessage(message);
    if (wrapper?.message) {
        const field = Object.keys(message).find(name => message[name] === wrapper);
        const isPlainWrapper = field !== 'documentWithCaptionMessage' && !field.startsWith('viewOnceMessage');
        const inner = toWireContent(wrapper.message, isPlainWrapper, depth + 1);
        const isVoiceNote = field === 'viewOnceMessage' && !!inner.audioMessage?.ptt;
        if (inner === wrapper.message && !isVoiceNote)
            return message;
        const rest = { ...message };
        delete rest[field];
        return { ...rest, [isVoiceNote ? 'viewOnceMessageV2Extension' : field]: { ...wrapper, message: inner } };
    }
    const content = wrapQuotedMessage(message);
    return wrapDocument && content.documentMessage?.caption ? wrapContent('documentWithCaptionMessage', content) : content;
};
