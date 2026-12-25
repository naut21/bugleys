import { getBinaryNodeChild, getBinaryNodeChildren, jidDecode, jidEncode } from '../WABinary/index.js';
// Hosted devices share their account's roster. A phone number and a LID
// with the same digits belong to separate namespaces.
export const deviceCacheKey = ({ user, server }) => jidEncode(user, server === 'hosted.lid' ? 'lid' : server === 'hosted' || server === 'c.us' ? 's.whatsapp.net' : server);
export const matchesDeviceRoster = (key, devices) => Array.isArray(devices) && devices.every(device => device && deviceCacheKey(device) === key);
/** An IQ-wide 406 identifies removed devices only for an all-companion request (WAWebManageE2ESessionsJob). */
export function refusedCompanionRosters(wireJids, mapped, response) {
    const refused = new Set();
    if (response) {
        for (const user of getBinaryNodeChildren(getBinaryNodeChild(response, 'list'), 'user')) {
            if (user.attrs.jid && getBinaryNodeChild(user, 'error')?.attrs.code === '406')
                refused.add(user.attrs.jid);
        }
    }
    const keys = new Set();
    for (const jid of wireJids) {
        if (response && !refused.has(jid))
            continue;
        const device = jidDecode(jid);
        if (!device?.device || device.device < 0) {
            if (!response)
                return [];
            continue;
        }
        keys.add(deviceCacheKey(device));
        if (!response)
            refused.add(jid);
    }
    // The roster may be cached by phone number even though we requested the keys by LID.
    for (const { pn, lid } of mapped) {
        const device = jidDecode(pn);
        if (device?.device && refused.has(lid))
            keys.add(deviceCacheKey(device));
    }
    return [...keys];
}
