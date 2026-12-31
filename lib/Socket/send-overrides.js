import { Boom } from '@hapi/boom';
import { proto } from 'protococktail';
import { keepInteractiveChoices } from '../Utils/interactive-choices.js';
import { getAllBinaryNodeChildren } from '../WABinary/index.js';
const transportNodes = new Set([
    'enc',
    'participants',
    'device-identity',
    'plaintext',
    'reaction',
    'reporting',
    'tctoken',
    'cstoken'
]);
/** These pick who gets the message, or tell the server and the devices how it was encrypted. */
const transportAttributes = [
    'participant',
    'recipient',
    'recipient_pn',
    'recipient_lid',
    'peer_recipient_pn',
    'peer_recipient_lid',
    'peer_recipient_username',
    'addressing_mode',
    'phash',
    'device_fanout',
    'category'
];
export const getSendOverrides = ({ additionalAttributes, additionalNodes, patchMessageBeforeSending }) => {
    if (!additionalAttributes && !additionalNodes && !patchMessageBeforeSending)
        return;
    if (additionalAttributes && ('id' in additionalAttributes || 'to' in additionalAttributes)) {
        throw new Boom('Set id with messageId and to with the destination JID', { statusCode: 400 });
    }
    const reserved = additionalAttributes && transportAttributes.find(name => name in additionalAttributes);
    if (reserved)
        throw new Boom(`Baileys manages the ${reserved} attribute`, { statusCode: 400 });
    for (const node of additionalNodes ?? []) {
        if (transportNodes.has(node.tag)) {
            throw new Boom(`Baileys manages the ${node.tag} node`, { statusCode: 400 });
        }
        if (node.tag === 'meta' && node.content !== undefined && node.content !== null && !Array.isArray(node.content)) {
            throw new Boom('A meta node can only contain child nodes', { statusCode: 400 });
        }
    }
    return {
        additionalAttributes: additionalAttributes && { ...additionalAttributes },
        additionalNodes: additionalNodes && structuredClone(additionalNodes),
        patchMessageBeforeSending
    };
};
export const forRecipient = (item) => {
    const { recipientJid, ...rest } = item;
    const legacy = item.message;
    return { recipientJid, message: legacy && typeof legacy === 'object' ? legacy : rest };
};
/** Hooks may patch in place, so they get a copy when the message is used again: for other devices, reporting or retries. */
export const copyForPatch = (message) => {
    const copy = proto.Message.fromObject(structuredClone(message));
    keepInteractiveChoices(message, copy);
    return copy;
};
export const composePatches = (socketPatch, sendPatch) => async (message, jids) => {
    const copy = copyForPatch(message);
    const first = await (jids ? socketPatch(copy, jids) : socketPatch(copy));
    if (!Array.isArray(first)) {
        const result = await (jids ? sendPatch(first, jids) : sendPatch(first));
        if (!Array.isArray(result))
            return result;
        if (!jids?.length)
            throw new Boom('Per-device patches need an individual recipient', { statusCode: 400 });
        const recipients = new Set(jids);
        return result.filter(item => item.recipientJid && recipients.delete(item.recipientJid));
    }
    if (!jids?.length)
        throw new Boom('Per-device patches need an individual recipient', { statusCode: 400 });
    const recipients = new Set(jids);
    const result = [];
    for (const item of first) {
        const { recipientJid, message } = forRecipient(item);
        if (!recipientJid || !recipients.delete(recipientJid))
            continue;
        // A socket hook may spread the same nested payload into several entries.
        const patched = await sendPatch(proto.Message.fromObject(structuredClone(message)), [recipientJid]);
        const selected = Array.isArray(patched) ? patched.find(entry => entry.recipientJid === recipientJid) : patched;
        if (selected)
            result.push({ ...selected, recipientJid });
    }
    return result;
};
// Apply last, after relay has filled in channel, status, addon and retry metadata.
export const applySendOverrides = (stanza, { additionalAttributes, additionalNodes }) => {
    if (additionalAttributes)
        stanza.attrs = { ...stanza.attrs, ...additionalAttributes };
    if (!additionalNodes?.length)
        return;
    const nodes = getAllBinaryNodeChildren(stanza);
    for (const node of additionalNodes) {
        if (node.tag === 'meta') {
            const metas = nodes.filter(child => child.tag === 'meta');
            const children = [...metas, node].flatMap(child => getAllBinaryNodeChildren(child));
            const merged = {
                tag: 'meta',
                attrs: Object.assign({}, ...metas.map(child => child.attrs), node.attrs)
            };
            if (children.length)
                merged.content = children;
            const index = nodes.findIndex(child => child.tag === 'meta');
            for (const child of metas)
                nodes.splice(nodes.indexOf(child), 1);
            nodes.splice(index < 0 ? nodes.length : index, 0, merged);
        }
        else {
            const replaces = node.tag === 'biz' || node.tag === 'bot';
            const index = replaces ? nodes.findIndex(child => child.tag === node.tag) : -1;
            if (index < 0)
                nodes.push(node);
            else
                nodes[index] = node;
        }
    }
    stanza.content = nodes;
};
