import { S_WHATSAPP_NET, jidNormalizedUser } from '../WABinary/jid-utils.js';

const reasons = { spam: 1, harassment: 2, impersonation: 3, scam: 4, other: 5 };
const child = (node, tag) => Array.isArray(node?.content) && node.content.find(item => item.tag === tag);

export const makeReportSocket = ({ query, signalRepository }) => {
    const resolveContact = async jid => {
        if (typeof jid !== 'string' || !/^\d+(?::\d+)?@(lid|s\.whatsapp\.net)$/.test(jid)) {
            throw new TypeError('Invalid contact JID');
        }
        const normalized = jidNormalizedUser(jid);
        if (!normalized.endsWith('@lid')) return normalized;
        const pn = await signalRepository?.lidMapping?.getPNForLID?.(normalized);
        if (typeof pn !== 'string' || !/^\d+(?::\d+)?@s\.whatsapp\.net$/.test(pn)) throw new Error('No phone number found for LID');
        return jidNormalizedUser(pn);
    };

    const report = async (jid, keys) => {
        if (!Array.isArray(keys)) throw new TypeError('Invalid message keys');
        const content = keys.map(key => {
            const id = typeof key === 'string' ? key : key?.id;
            if (typeof id !== 'string' || !id.trim()) throw new TypeError('Invalid message ID');
            return { tag: 'message', attrs: key.fromMe ? { id } : { id, from: jid } };
        });
        const result = await query({
            tag: 'iq',
            attrs: { type: 'set', xmlns: 'spam', to: S_WHATSAPP_NET },
            content: [{ tag: 'report', attrs: { jid, type: 'spam' }, content }]
        });
        if (result?.attrs?.type === 'error') {
            return { success: false, error: child(result, 'error')?.attrs?.text || 'Report rejected' };
        }
        const node = child(result, 'report');
        const reportId = node?.attrs?.id || child(node, 'id')?.content?.toString();
        if (reportId) return { success: true, reportId };
        if (result?.attrs?.type === 'result') return { success: true };
        return { success: false, error: result ? 'Unexpected response' : 'Empty response' };
    };

    const reportContact = async (jid, keys = []) => report(await resolveContact(jid), keys);

    const reportGroup = async (jid, keys = []) => {
        if (typeof jid !== 'string' || !/^\d+(?:-\d+)?@g\.us$/.test(jid)) {
            throw new TypeError('Invalid group JID');
        }
        return report(jid, keys);
    };

    const reportUser = async (jid, reason = 'spam', waitForAckMs = 5000) => {
        if (typeof reason !== 'string' || !Object.hasOwn(reasons, reason)) throw new TypeError('Invalid report reason');
        const pn = await resolveContact(jid);
        try {
            const result = await query({
                tag: 'iq',
                attrs: { xmlns: 'w:report', to: 's.whatsapp.net', type: 'set' },
                content: [{ tag: 'user', attrs: { jid: pn, reason: String(reasons[reason]) } }]
            }, waitForAckMs);
            return result?.attrs?.type === 'result';
        } catch (error) {
            if ((error.output?.statusCode ?? error.statusCode) === 408 || /timed out/i.test(error.message)) return false;
            throw error;
        }
    };

    return { reportContact, reportGroup, reportUser };
};
