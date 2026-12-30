import { proto } from '../../WAProto/index.js';
import { getStatusFromReceiptType } from '../Utils/generics.js';
import { getBinaryNodeChildren, jidDecode, jidNormalizedUser } from '../WABinary/index.js';
import { isLidJid, isPnJid } from './groups.js';
export function receiptTimestampField(status) {
    switch (status) {
        case proto.WebMessageInfo.Status.DELIVERY_ACK:
            return 'receiptTimestamp';
        case proto.WebMessageInfo.Status.READ:
            return 'readTimestamp';
        case proto.WebMessageInfo.Status.PLAYED:
            return 'playedTimestamp';
    }
}
/** The envelope id acknowledges the batch. Only the participants node identifies the message. */
export function aggregateReceipts(remoteJid, participants, outerType) {
    const byMessage = participants.attrs.message_id !== undefined;
    const id = participants.attrs.message_id ?? participants.attrs.key;
    const updates = [];
    const usernames = [];
    if (id) {
        for (const { attrs } of getBinaryNodeChildren(participants, 'user')) {
            const { jid, participant_username: username } = attrs;
            const timestamp = Number(attrs.t);
            const field = receiptTimestampField(getStatusFromReceiptType(byMessage ? attrs.type : outerType));
            if (!field || !Number.isSafeInteger(timestamp) || timestamp <= 0 || !jid || (!isLidJid(jid) && !isPnJid(jid)))
                continue;
            const device = jidDecode(jid);
            if (!device?.user || (device.device !== undefined && (!Number.isSafeInteger(device.device) || device.device < 0)))
                continue;
            const userJid = jidNormalizedUser(jid);
            if (username)
                usernames.push({ id: userJid, username, timestamp });
            updates.push({
                key: { remoteJid, fromMe: true, id },
                receipt: { userJid, [field]: timestamp }
            });
        }
    }
    return { updates, usernames };
}
