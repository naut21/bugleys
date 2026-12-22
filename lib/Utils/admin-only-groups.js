import { proto } from 'protococktail';
import { isHostedLidUser, isHostedPnUser, isJidGroup, isLidUser, isPnUser, jidDecode } from '../WABinary/index.js';
/** what members may still send while only admins can send messages */
const MEMBER_CONTENT = new Set([
    'senderKeyDistributionMessage',
    'fastRatchetKeySenderKeyDistributionMessage',
    'groupRootKeyShare',
    'rootSecretDistributeMessage',
    'messageContextInfo',
    'reactionMessage',
    'encReactionMessage',
    'pollUpdateMessage',
    'encEventResponseMessage'
]);
const { Type } = proto.Message.ProtocolMessage;
/** deletions, a member's own tag, and group keys. Edits carry new text, and settings are up to admins (WAWebMsgActionCapability) */
const MEMBER_PROTOCOL_TYPES = new Set([
    Type.REVOKE,
    Type.MESSAGE_UNSCHEDULE,
    Type.GROUP_MEMBER_LABEL_CHANGE,
    Type.GROUP_ROOT_KEY_REQUEST,
    Type.GROUP_ROOT_KEY_SHARE
]);
const isMemberProtocolMessage = ({ type, editedMessage }) => !editedMessage && MEMBER_PROTOCOL_TYPES.has(type ?? Type.REVOKE);
/** members reply to community announcements with comments */
const COMMENT_CONTENT = new Set(['commentMessage', 'encCommentMessage']);
/** wrappers that `normalizeMessageContent` opens, any other one counts as a new message */
const WRAPPERS = new Set([
    'ephemeralMessage',
    'viewOnceMessage',
    'documentWithCaptionMessage',
    'viewOnceMessageV2',
    'viewOnceMessageV2Extension',
    'editedMessage',
    'associatedChildMessage',
    'pollCreationOptionImageMessage',
    'groupStatusMessage',
    'groupStatusMessageV2',
    'audioStickerMessage'
]);
/** as many wrappers as `normalizeMessageContent` opens */
const MAX_WRAPPERS = 5;
const isMemberContent = (content, metadata, wrappersLeft = MAX_WRAPPERS) => {
    if (!content) {
        return true;
    }
    // check every field of every layer, so an allowed one can't be used to carry another one along
    return Object.entries(content).every(([key, value]) => !value ||
        MEMBER_CONTENT.has(key) ||
        (key === 'protocolMessage' && isMemberProtocolMessage(value)) ||
        (metadata.isCommunityAnnounce && COMMENT_CONTENT.has(key)) ||
        (wrappersLeft > 0 &&
            WRAPPERS.has(key) &&
            isMemberContent(value.message, metadata, wrappersLeft - 1)));
};
const collectUserIds = (...jids) => {
    const ids = {};
    for (const jid of jids) {
        if (!jid)
            continue;
        if (isLidUser(jid) || isHostedLidUser(jid)) {
            ids.lid || (ids.lid = jidDecode(jid)?.user);
        }
        else if (isPnUser(jid) || isHostedPnUser(jid)) {
            ids.pn || (ids.pn = jidDecode(jid)?.user);
        }
    }
    return ids;
};
const isAdmin = ({ admin, isAdmin, isSuperAdmin }) => !!(admin || isAdmin || isSuperAdmin);
const isSameUser = (a, b) => (!!a.lid && a.lid === b.lid) || (!!a.pn && a.pn === b.pn);
const canCompare = (a, b) => (!!a.lid && !!b.lid) || (!!a.pn && !!b.pn);
/**
 * Makes the check behind `dropNonAdminMessages`. It resolves to `true` only when the cached metadata shows
 * that the group is admin-only and the sender isn't an admin. With missing or incomplete metadata the message stays.
 */
export const makeNonAdminMessageCheck = ({ dropNonAdminMessages, cachedGroupMetadata }, lidMapping, logger) => {
    return async (message) => {
        const { remoteJid, participant, participantAlt, fromMe } = message.key;
        if (!dropNonAdminMessages || fromMe || !participant || !remoteJid || !isJidGroup(remoteJid)) {
            return false;
        }
        try {
            const metadata = await cachedGroupMetadata(remoteJid);
            if (!metadata?.announce || isMemberContent(message.message, metadata)) {
                return false;
            }
            const admins = metadata.participants.filter(isAdmin).map(p => collectUserIds(p.id, p.lid, p.phoneNumber));
            if (!admins.length) {
                return false;
            }
            let sender = collectUserIds(participant, participantAlt);
            if (!admins.every(admin => canCompare(admin, sender))) {
                const alt = sender.lid
                    ? await lidMapping.getPNForLID(participant)
                    : await lidMapping.getLIDForPN(participant, { useUSync: false });
                sender = collectUserIds(participant, participantAlt, alt);
            }
            return admins.every(admin => canCompare(admin, sender) && !isSameUser(admin, sender));
        }
        catch (error) {
            logger.warn({ error, key: message.key }, 'failed to check the sender against the cached group admins');
            return false;
        }
    };
};
