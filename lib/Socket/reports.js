import { randomBytes } from 'crypto';
import { proto } from 'protococktail';
import { getBinaryNodeChild, jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { getReportingTokenContent } from '../Utils/reporting-utils.js';

/** WA Web waits up to 32 s for the spam-report IQ response. */
const REPORT_TIMEOUT_MS = 32000;
/** spam_flow entry points (WA_REPORTING section 7). */
const FLOWS = {
    CHAT: 'chat',
    ACCOUNT_INFO_REPORT: 'account_info_report',
    GROUP_INFO_REPORT: 'group_info_report'
};
/** Legacy reason names kept for reportUser() API compatibility; the spam_list protocol carries no reason. */
const reasons = { spam: 1, harassment: 2, impersonation: 3, scam: 4, other: 5 };
const TRACE_ID_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';

const child = (node, tag) => (Array.isArray(node?.content) ? node.content.find(item => item.tag === tag) : undefined);

const generateTraceId = () => {
    let traceId = '';
    for (const byte of randomBytes(24)) {
        traceId += TRACE_ID_ALPHABET[byte % TRACE_ID_ALPHABET.length];
    }
    return traceId;
};

const mediaTypeOf = message => {
    if (message?.videoMessage?.gifPlayback) return 'gif';
    if (message?.imageMessage) return 'image';
    if (message?.videoMessage) return 'video';
    if (message?.audioMessage) return 'audio';
};

const timestampAttr = value => {
    if (value === null || value === undefined) return '0';
    if (typeof value === 'object' && typeof value.toString === 'function' && !(value instanceof Date)) {
        return value.toString();
    }
    return String(value);
};

const buildMessageNode = (item, { jid, isGroup, meJid }) => {
    const message = item && typeof item === 'object' && item.key ? item : null;
    const key = message ? message.key : typeof item === 'string' ? { id: item } : item;
    const id = key?.id;
    if (typeof id !== 'string' || !id.trim()) throw new TypeError('Invalid message ID');

    const attrs = {
        id,
        t: timestampAttr(message?.messageTimestamp ?? item?.messageTimestamp ?? item?.t ?? 0)
    };
    if (isGroup) {
        const sender = key.participantAlt || key.participant || (key.fromMe ? meJid : undefined);
        if (sender) attrs.from = jidNormalizedUser(sender);
    } else if (key.fromMe) {
        attrs.to = jid;
    } else {
        attrs.from = jid;
    }

    const content = [];
    if (message?.message && typeof message.message === 'object') {
        try {
            const raw = getReportingTokenContent(proto.Message.encode(message.message).finish());
            if (raw?.length) {
                const mediatype = mediaTypeOf(message.message);
                content.push({
                    tag: 'raw',
                    attrs: { v: '3', ...(mediatype ? { mediatype } : {}) },
                    content: raw
                });
            }
        } catch {
            // un-serializable message: the reference (id/t) is still reported
        }
    }
    return content.length ? { tag: 'message', attrs, content } : { tag: 'message', attrs };
};

const buildSpamList = ({ jid, flow, messages = [], subject, source, isKnownChat, traceId }, meJid) => {
    if (typeof flow !== 'string' || !flow.trim()) throw new TypeError('Invalid spam flow');
    const attrs = {
        jid,
        spam_flow: flow,
        wi_trace_id: traceId ?? generateTraceId()
    };
    if (source) attrs.source = jidNormalizedUser(source);
    if (subject !== undefined && subject !== null) attrs.subject = String(subject);
    if (typeof isKnownChat === 'boolean') attrs.is_known_chat = isKnownChat ? 'true' : 'false';

    const isGroup = /@g\.us$/.test(jid);
    const content = messages.map(item => buildMessageNode(item, { jid, isGroup, meJid }));
    return content.length ? { tag: 'spam_list', attrs, content } : { tag: 'spam_list', attrs };
};

const parseReportResult = result => {
    const error = getBinaryNodeChild(result, 'error');
    if (error || result?.attrs?.type === 'error') {
        const code = Number(error?.attrs?.code) || undefined;
        return { success: false, error: error?.attrs?.text || 'Report rejected', ...(code ? { code } : {}) };
    }
    const report = getBinaryNodeChild(result, 'report');
    const reportId =
        report?.attrs?.id ||
        (typeof report?.content === 'string' ? report.content : undefined) ||
        child(report, 'id')?.content?.toString() ||
        getBinaryNodeChild(result, 'report_id')?.content?.toString();
    if (reportId) return { success: true, reportId };
    if (result?.attrs?.type === 'result') return { success: true };
    return { success: false, error: result ? 'Unexpected response' : 'Empty response' };
};

const describeReportError = error => {
    const statusCode = error?.output?.statusCode;
    const code = typeof error?.data === 'number' ? error.data : statusCode;
    const timedOut = statusCode === 408 || code === 408 || /timed?\s*out/i.test(error?.message ?? '');
    return { timedOut, code, message: error?.message || 'Report failed' };
};

export const makeReportSocket = ({ query, signalRepository, authState }) => {
    const getMeJid = () => authState?.creds?.me?.id;

    const resolveContact = async jid => {
        if (typeof jid !== 'string' || !/^\d+(?::\d+)?@(lid|s\.whatsapp\.net)$/.test(jid)) {
            throw new TypeError('Invalid contact JID');
        }
        const normalized = jidNormalizedUser(jid);
        if (!normalized.endsWith('@lid')) return normalized;
        const pn = await signalRepository?.lidMapping?.getPNForLID?.(normalized);
        if (typeof pn !== 'string' || !/^\d+(?::\d+)?@s\.whatsapp\.net$/.test(pn)) {
            throw new Error('No phone number found for LID');
        }
        return jidNormalizedUser(pn);
    };

    const sendSpamReport = async (spamList, timeoutMs) => {
        try {
            const result = await query(
                {
                    tag: 'iq',
                    attrs: { type: 'set', xmlns: 'spam', to: S_WHATSAPP_NET },
                    content: [spamList]
                },
                timeoutMs
            );
            return parseReportResult(result);
        } catch (error) {
            const { timedOut, code, message } = describeReportError(error);
            return {
                success: false,
                error: message,
                ...(timedOut ? { timedOut: true } : {}),
                ...(code !== undefined ? { code } : {})
            };
        }
    };

    const reportContact = async (jid, keys = [], options = {}) => {
        if (!Array.isArray(keys)) throw new TypeError('Invalid message keys');
        const normalized = await resolveContact(jid);
        const spamList = buildSpamList(
            {
                jid: normalized,
                flow: options.flow ?? options.spamFlow ?? (keys.length ? FLOWS.CHAT : FLOWS.ACCOUNT_INFO_REPORT),
                messages: keys,
                subject: options.subject,
                source: options.source,
                isKnownChat: options.isKnownChat,
                traceId: options.traceId
            },
            getMeJid()
        );
        return sendSpamReport(spamList, options.timeoutMs ?? REPORT_TIMEOUT_MS);
    };

    const reportGroup = async (jid, keys = [], options = {}) => {
        if (!Array.isArray(keys)) throw new TypeError('Invalid message keys');
        if (typeof jid !== 'string' || !/^\d+(?:-\d+)?@g\.us$/.test(jid)) {
            throw new TypeError('Invalid group JID');
        }
        const spamList = buildSpamList(
            {
                jid,
                flow: options.flow ?? options.spamFlow ?? FLOWS.GROUP_INFO_REPORT,
                messages: keys,
                subject: options.subject,
                source: options.source,
                isKnownChat: options.isKnownChat,
                traceId: options.traceId
            },
            getMeJid()
        );
        return sendSpamReport(spamList, options.timeoutMs ?? REPORT_TIMEOUT_MS);
    };

    const reportUser = async (jid, reason = 'spam', waitForAckMs = REPORT_TIMEOUT_MS) => {
        if (typeof reason !== 'string' || !Object.hasOwn(reasons, reason)) {
            throw new TypeError('Invalid report reason');
        }
        const normalized = await resolveContact(jid);
        const spamList = buildSpamList(
            {
                jid: normalized,
                flow: FLOWS.ACCOUNT_INFO_REPORT
            },
            getMeJid()
        );
        try {
            const result = await query(
                {
                    tag: 'iq',
                    attrs: { type: 'set', xmlns: 'spam', to: S_WHATSAPP_NET },
                    content: [spamList]
                },
                waitForAckMs
            );
            return result?.attrs?.type === 'result' && !getBinaryNodeChild(result, 'error');
        } catch (error) {
            if (describeReportError(error).timedOut) return false;
            throw error;
        }
    };

    return { reportContact, reportGroup, reportUser };
};
