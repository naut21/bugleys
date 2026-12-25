import { Boom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { proto } from 'protococktail';
import { isLidUser, jidNormalizedUser } from '../WABinary/index.js';
import { sha256 } from './crypto.js';
import { SECRET_ENC_TYPE } from './message-addon.js';
import { messageSecretCrypto } from './message-secret-crypto.js';
import { normalizeMessageContent } from './messages.js';
const { EventResponseType } = proto.Message.EventResponseMessage;
const EVENT_RESPONSES = {
    going: EventResponseType.GOING,
    notGoing: EventResponseType.NOT_GOING,
    maybe: EventResponseType.MAYBE
};
/** Only the fields a key has on the wire; Baileys keys also carry JID alternates */
const toWireKey = ({ remoteJid, fromMe, id, participant }) => ({
    remoteJid,
    fromMe: !!fromMe,
    id,
    ...(participant ? { participant } : {})
});
const encryptAddon = (plaintext, key, messageSecret, { originalSender, addonSender }, useCase) => {
    if (!key.id) {
        throw new Boom(`${useCase} requires the ID of the message it answers`, { statusCode: 400 });
    }
    const encIv = randomBytes(12);
    const encPayload = messageSecretCrypto.encryptAddon(plaintext, messageSecret, encIv, key.id, { originalSender: jidNormalizedUser(originalSender), addonSender: jidNormalizedUser(addonSender) }, useCase);
    return { encPayload, encIv };
};
/**
 * Build an encrypted poll vote. `sendMessage` with `pollVote` does this for you, and
 * finds the poll's secret and the JIDs.
 */
export const buildPollVoteMessage = ({ key, selectedOptions }, messageSecret, jids) => {
    if (!Array.isArray(selectedOptions)) {
        throw new Boom('pollVote.selectedOptions must be an array; pass an empty one to remove the vote', {
            statusCode: 400
        });
    }
    const hashes = new Map();
    for (const option of selectedOptions) {
        if (typeof option === 'string' ? !option : option?.length !== 32) {
            throw new Boom('Each poll vote option must be an option name or its 32 byte hash', { statusCode: 400 });
        }
        const hash = typeof option === 'string' ? sha256(Buffer.from(option)) : option;
        hashes.set(Buffer.from(hash).toString('base64'), hash);
    }
    const plaintext = proto.Message.PollVoteMessage.encode({ selectedOptions: [...hashes.values()] }).finish();
    return {
        pollUpdateMessage: {
            pollCreationMessageKey: toWireKey(key),
            vote: encryptAddon(plaintext, key, messageSecret, jids, 'Poll Vote'),
            senderTimestampMs: Date.now()
        }
    };
};
/**
 * Build an encrypted answer to an event. `sendMessage` with `eventResponse` does this
 * for you, and finds the event's secret and the JIDs.
 */
export const buildEventResponseMessage = ({ key, response, extraGuestCount }, messageSecret, jids) => {
    if (!Object.prototype.hasOwnProperty.call(EVENT_RESPONSES, response)) {
        throw new Boom('eventResponse.response must be going, notGoing or maybe', { statusCode: 400 });
    }
    if (extraGuestCount !== undefined && (!Number.isInteger(extraGuestCount) || extraGuestCount < 0)) {
        throw new Boom('eventResponse.extraGuestCount must be a whole number, 0 or more', { statusCode: 400 });
    }
    const plaintext = proto.Message.EventResponseMessage.encode({
        response: EVENT_RESPONSES[response],
        timestampMs: Date.now(),
        extraGuestCount
    }).finish();
    return {
        encEventResponseMessage: {
            eventCreationMessageKey: toWireKey(key),
            ...encryptAddon(plaintext, key, messageSecret, jids, 'Event Response')
        }
    };
};
/**
 * Build an encrypted edit or cancellation for an event (WAWebCreateEncryptedEventEditMsgData,
 * WAWebEventsGenerateEventEditMessageProto). `sendMessage` with `eventEdit` does this for you,
 * and finds the event's secret and sender JIDs.
 */
export const buildEventEditMessage = (options, messageSecret, jids) => {
    const name = options.name?.trim();
    if (!name) {
        throw new Boom('eventEdit.name is required', { statusCode: 400 });
    }
    const startTime = Math.floor(options.startDate.getTime() / 1000);
    const endTime = options.endDate ? Math.floor(options.endDate.getTime() / 1000) : undefined;
    // a cancellation repeats the dates the event already has
    if (!options.isCancelled && endTime !== undefined && endTime < startTime) {
        throw new Boom('eventEdit.endDate cannot be before startDate', { statusCode: 400 });
    }
    if (options.reminderOffsetSec !== undefined &&
        (!Number.isInteger(options.reminderOffsetSec) || options.reminderOffsetSec < 0)) {
        throw new Boom('eventEdit.reminderOffsetSec must be a whole number of seconds, 0 or more', { statusCode: 400 });
    }
    const wireKey = toWireKey(options.key);
    const eventMessage = {
        name,
        description: options.description,
        startTime,
        endTime,
        isCanceled: options.isCancelled ?? false,
        location: options.location,
        joinLink: options.joinLink,
        extraGuestsAllowed: options.extraGuestsAllowed,
        ...(options.isScheduleCall !== undefined ? { isScheduleCall: options.isScheduleCall } : {}),
        ...(options.reminderOffsetSec !== undefined
            ? { hasReminder: true, reminderOffsetSec: options.reminderOffsetSec }
            : {})
    };
    const plaintext = proto.Message.encode({
        protocolMessage: {
            key: wireKey,
            type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
            timestampMs: Date.now(),
            editedMessage: { eventMessage }
        }
    }).finish();
    return {
        secretEncryptedMessage: {
            targetMessageKey: wireKey,
            ...encryptAddon(plaintext, options.key, messageSecret, jids, 'Event Edit'),
            secretEncType: proto.Message.SecretEncryptedMessage.SecretEncType.EVENT_EDIT
        }
    };
};
/** Reactions to a comment use its own secret, which only travels inside the encrypted part */
const createCommentContent = (text) => ({
    conversation: text,
    messageContextInfo: { messageSecret: randomBytes(32) }
});
/**
 * Builds an encrypted comment on a post of an announcement group. `sendMessage()` with `comment` does this for you,
 * and finds the secret and the JIDs.
 *
 * @param comment - the post and the text of the comment
 * @param messageSecret - the post's `messageContextInfo.messageSecret`
 * @param jids - the LIDs of who wrote the post, and of who comments
 * @param content - what gets encrypted. By default the text, with a new secret for reactions to the comment
 * @returns the message content
 * @throws `Boom` 400 if the comment has no text, or the author of the post has no LID
 */
export const buildCommentMessage = ({ key, text }, messageSecret, jids, content = createCommentContent(text)) => {
    if (typeof content.conversation !== 'string' || !content.conversation.trim()) {
        throw new Boom('comment requires a text', { statusCode: 400 });
    }
    // WAWebE2EProtoUtils.extractCommentTargetIdAndSenderLid: a comment names both people by LID
    if (!isLidUser(jids.originalSender) || !isLidUser(jids.addonSender)) {
        throw new Boom('comment needs the LID of the author of the post; pass it as key.participant', { statusCode: 400 });
    }
    const plaintext = proto.Message.encode(content).finish();
    return {
        encCommentMessage: {
            // the author is always named, so the stanza of a resend can name them too
            targetMessageKey: toWireKey({ ...key, participant: jidNormalizedUser(jids.originalSender) }),
            ...encryptAddon(plaintext, key, messageSecret, jids, 'Enc Comment')
        }
    };
};
/**
 * The `<meta>` attributes of a vote, comment, event, event answer, event edit, poll edit or event invite. Read from the message
 * itself, so a retry that resends the stored message is marked like the first send.
 */
export const getAddonMetaAttrs = (message) => {
    const content = normalizeMessageContent(message);
    if (content?.pollUpdateMessage?.vote) {
        // WA Web only sends content_type for statuses (WAWebSendMsgMetaNode), phones send it for every vote
        return { polltype: 'vote', content_type: 'add_on' };
    }
    if (content?.eventMessage) {
        return { event_type: 'creation' };
    }
    if (content?.encEventResponseMessage) {
        return { event_type: 'response' };
    }
    const commentTarget = content?.encCommentMessage?.targetMessageKey;
    if (commentTarget?.id && isLidUser(commentTarget.participant ?? undefined)) {
        // the thread is only named together with the LID of its author
        return { thread_msg_id: commentTarget.id, thread_msg_sender_jid: commentTarget.participant };
    }
    if (Number(content?.secretEncryptedMessage?.secretEncType) === SECRET_ENC_TYPE.EVENT_EDIT) {
        return { event_type: 'edit' };
    }
    if (Number(content?.secretEncryptedMessage?.secretEncType) === SECRET_ENC_TYPE.POLL_EDIT) {
        return { polltype: 'edit' };
    }
    if (content?.eventInviteMessage) {
        return { context_source: 'event_invitation' };
    }
    return undefined;
};
