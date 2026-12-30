/** WhatsApp's server, which most requests are sent to. */
export const S_WHATSAPP_NET = '@s.whatsapp.net';
/** WhatsApp's own business account. */
export const OFFICIAL_BIZ_JID = '16505361212@c.us';
/** The old address of the server. */
export const SERVER_JID = 'server@c.us';
/** The chat where WhatsApp posts its own announcements. */
export const PSA_WID = '0@c.us';
/** The chat that statuses are sent to and come from. */
export const STORIES_JID = 'status@broadcast';
/** Meta AI, by phone number. */
export const META_AI_JID = '13135550002@c.us';
/** Meta AI, by bot ID. */
export const META_AI_BOT_JID = '867051314767696@bot';
/** What kind of address a device has, as a number in the binary format. */
export var WAJIDDomains;
(function (WAJIDDomains) {
    /** A phone number. */
    WAJIDDomains[WAJIDDomains["WHATSAPP"] = 0] = "WHATSAPP";
    /** A LID. */
    WAJIDDomains[WAJIDDomains["LID"] = 1] = "LID";
    /** A phone number of a business hosted by Meta. */
    WAJIDDomains[WAJIDDomains["HOSTED"] = 128] = "HOSTED";
    /** A LID of a business hosted by Meta. */
    WAJIDDomains[WAJIDDomains["HOSTED_LID"] = 129] = "HOSTED_LID";
})(WAJIDDomains || (WAJIDDomains = {}));
/** The device numbers with a fixed meaning. Compare them with `msg.key.device` or the `device` of a decoded JID. */
export var WADeviceId;
(function (WADeviceId) {
    /** The main device of the account, which is the phone. */
    WADeviceId[WADeviceId["PRIMARY"] = 0] = "PRIMARY";
    /** The WhatsApp Business Platform, for a business that uses it together with the WhatsApp Business app. */
    WADeviceId[WADeviceId["COEXISTENCE"] = 99] = "COEXISTENCE";
})(WADeviceId || (WADeviceId = {}));
/**
 * Finds the server that goes with a kind of address.
 *
 * @param initialServer - the server to use for a phone number
 * @param domainType - the kind of address
 * @returns the server
 */
export const getServerFromDomainType = (initialServer, domainType) => {
    switch (domainType) {
        case WAJIDDomains.LID:
            return 'lid';
        case WAJIDDomains.HOSTED:
            return 'hosted';
        case WAJIDDomains.HOSTED_LID:
            return 'hosted.lid';
        case WAJIDDomains.WHATSAPP:
        default:
            return initialServer;
    }
};
/**
 * Puts a JID together.
 *
 * @param user - the phone number, LID or group ID
 * @param server - what kind of JID it is
 * @param device - the device's number
 * @param agent - the kind of address, in the old format
 * @returns the JID, for example `15551234567@s.whatsapp.net`
 */
export const jidEncode = (user, server, device, agent) => {
    return `${user || ''}${!!agent ? `_${agent}` : ''}${!!device ? `:${device}` : ''}@${server}`;
};
/** Like split(separator)[1], including when a malformed JID repeats the separator. */
const nextPart = (text, separator, index) => {
    const end = text.indexOf(separator, index + 1);
    return text.slice(index + 1, end < 0 ? undefined : end);
};
/**
 * Takes a JID apart.
 *
 * @param jid - the JID
 * @returns its parts, or `undefined` if it isn't a JID
 */
export const jidDecode = (jid) => {
    // todo: investigate how to implement hosted ids in this case
    const sepIdx = typeof jid === 'string' ? jid.indexOf('@') : -1;
    if (sepIdx < 0) {
        return undefined;
    }
    const server = jid.slice(sepIdx + 1);
    const local = jid.slice(0, sepIdx);
    const colon = local.indexOf(':');
    const userAgent = colon < 0 ? local : local.slice(0, colon);
    const underscore = userAgent.indexOf('_');
    const user = underscore < 0 ? userAgent : userAgent.slice(0, underscore);
    const device = colon < 0 ? undefined : nextPart(local, ':', colon);
    let domainType = WAJIDDomains.WHATSAPP;
    if (server === 'lid') {
        domainType = WAJIDDomains.LID;
    }
    else if (server === 'hosted') {
        domainType = WAJIDDomains.HOSTED;
    }
    else if (server === 'hosted.lid') {
        domainType = WAJIDDomains.HOSTED_LID;
    }
    else if (underscore >= 0) {
        const agent = nextPart(userAgent, '_', underscore);
        if (agent)
            domainType = parseInt(agent);
    }
    return {
        server: server,
        user,
        domainType,
        device: device ? +device : undefined
    };
};
/**
 * Tells whether two JIDs are the same user, on any device. It compares the part before the `@` only, so it doesn't know
 * that a phone number and a LID belong to the same person.
 *
 * @param jid1 - one JID
 * @param jid2 - the other JID
 * @returns whether the part before the `@` is the same
 */
export const areJidsSameUser = (jid1, jid2) => jidDecode(jid1)?.user === jidDecode(jid2)?.user;
/**
 * Tells whether a JID is a bot, such as Meta AI.
 *
 * @param jid - the JID
 * @returns whether it ends in `@bot`
 */
export const isJidMetaAI = (jid) => jid?.endsWith('@bot');
/**
 * Tells whether a JID is a person by phone number.
 *
 * @param jid - the JID
 * @returns whether it ends in `@s.whatsapp.net`
 */
export const isPnUser = (jid) => jid?.endsWith('@s.whatsapp.net');
/**
 * Tells whether a JID is a person by LID, the ID that hides the phone number.
 *
 * @param jid - the JID
 * @returns whether it ends in `@lid`
 */
export const isLidUser = (jid) => jid?.endsWith('@lid');
/**
 * Tells whether a JID is a broadcast list or the status chat.
 *
 * @param jid - the JID
 * @returns whether it ends in `@broadcast`
 */
export const isJidBroadcast = (jid) => jid?.endsWith('@broadcast');
/**
 * Tells whether a JID is a group or community.
 *
 * @param jid - the JID
 * @returns whether it ends in `@g.us`
 */
export const isJidGroup = (jid) => jid?.endsWith('@g.us');
/**
 * Tells whether a JID is the status chat.
 *
 * @param jid - the JID
 * @returns whether it is `status@broadcast`
 */
export const isJidStatusBroadcast = (jid) => jid === 'status@broadcast';
/**
 * Tells whether a JID is a channel.
 *
 * @param jid - the JID
 * @returns whether it ends in `@newsletter`
 */
export const isJidNewsletter = (jid) => jid?.endsWith('@newsletter');
/**
 * Tells whether a JID is a business hosted by Meta, by phone number.
 *
 * @param jid - the JID
 * @returns whether it ends in `@hosted`
 */
export const isHostedPnUser = (jid) => jid?.endsWith('@hosted');
/**
 * Tells whether a JID is a business hosted by Meta, by LID.
 *
 * @param jid - the JID
 * @returns whether it ends in `@hosted.lid`
 */
export const isHostedLidUser = (jid) => jid?.endsWith('@hosted.lid');
const botRegexp = /^(?:1313555\d{4}|131655500\d{2})@/;
/**
 * Tells whether a JID is one of the phone numbers WhatsApp uses for bots.
 *
 * @param jid - the JID, ending in `@c.us`
 * @returns whether it is
 */
export const isJidBot = (jid) => jid && jid.endsWith('@c.us') && botRegexp.test(jid);
/**
 * Removes the device from a JID, and turns `@c.us` into `@s.whatsapp.net`.
 *
 * @param jid - the JID
 * @returns the JID, or an empty string if it isn't one
 */
export const jidNormalizedUser = (jid) => {
    if (typeof jid !== 'string')
        return '';
    const at = jid.indexOf('@');
    if (at < 0)
        return '';
    const suffix = jid.search(/[:_]/);
    const end = suffix < 0 || suffix > at ? at : suffix;
    if (jid.length === at + 5 && jid.endsWith('@c.us'))
        return jid.slice(0, end) + S_WHATSAPP_NET;
    return end === at ? jid : jid.slice(0, end) + jid.slice(at);
};
/**
 * Puts the device of one JID on another.
 *
 * @param fromJid - the JID with the device
 * @param toJid - the JID to put it on
 * @returns the second JID, with the device of the first
 */
export const transferDevice = (fromJid, toJid) => {
    const fromDecoded = jidDecode(fromJid);
    const deviceId = fromDecoded?.device || 0;
    const { server, user } = jidDecode(toJid);
    return jidEncode(user, server, deviceId);
};
