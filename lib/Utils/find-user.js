import { Boom } from '@hapi/boom';
import { OnDemandLRU } from './bounded-lru.js';
import { isHostedLidUser, isHostedPnUser, isLidUser, isPnUser, jidNormalizedUser } from '../WABinary/index.js';

const USER_CACHE = new OnDemandLRU(10000);
const NOT_FOUND = 'id-not-found';

const invalidInput = () => new Boom('Invalid id input to find user', { statusCode: 400 });

const normalizeInput = (id) => {
    const raw = typeof id === 'number' ? String(id) : id;
    if (typeof raw !== 'string') {
        throw invalidInput();
    }
    const value = raw.trim();
    if (!value) {
        throw invalidInput();
    }
    if (!value.includes('@')) {
        const user = value.replace(/\D/g, '');
        if (!user) {
            throw invalidInput();
        }
        return { id: `${user}@s.whatsapp.net`, type: 'pn' };
    }
    const normalized = jidNormalizedUser(value);
    const at = normalized.indexOf('@');
    if (at <= 0) {
        throw invalidInput();
    }
    const user = normalized.slice(0, at).replace(/\D/g, '');
    if (!user) {
        throw invalidInput();
    }
    const jid = `${user}${normalized.slice(at)}`;
    if (isPnUser(jid) || isHostedPnUser(jid)) {
        return { id: jid, type: 'pn' };
    }
    if (isLidUser(jid) || isHostedLidUser(jid)) {
        return { id: jid, type: 'lid' };
    }
    throw invalidInput();
};

const toPn = (id) => {
    const normalized = typeof id === 'string' ? jidNormalizedUser(id) : '';
    return isPnUser(normalized) || isHostedPnUser(normalized) ? normalized : undefined;
};

const toLid = (id) => {
    const normalized = typeof id === 'string' ? jidNormalizedUser(id) : '';
    return isLidUser(normalized) || isHostedLidUser(normalized) ? normalized : undefined;
};

const fromWhatsApp = async (onWhatsApp, id) => {
    if (!onWhatsApp) {
        return undefined;
    }
    try {
        const list = await onWhatsApp(id);
        if (!Array.isArray(list)) {
            return undefined;
        }
        return list.find(item => item?.exists !== false);
    }
    catch {
        return undefined;
    }
};

const resolveLid = async (lidMapping, jid) => {
    for (const options of [{ useUSync: false }, undefined]) {
        try {
            const pairs = await lidMapping.getLIDsForPNs([jid], options);
            const lid = toLid(pairs?.[0]?.lid);
            if (lid) {
                return lid;
            }
        }
        catch {}
    }
    return undefined;
};

const resolvePn = async (lidMapping, lid) => {
    try {
        const pairs = await lidMapping.getPNsForLIDs([lid]);
        return toPn(pairs?.[0]?.pn);
    }
    catch {
        return undefined;
    }
};

const buildResult = (jid, lid) => {
    if (!jid || !lid) {
        return { jid: jid ?? NOT_FOUND, lid: lid ?? NOT_FOUND };
    }
    const result = { jid, lid };
    USER_CACHE.set(jid, result);
    USER_CACHE.set(lid, result);
    return { ...result };
};

export const makeFindUser = ({ lidMapping, onWhatsApp } = {}) => {
    return async (id) => {
        const input = normalizeInput(id);
        const cached = USER_CACHE.get(input.id);
        if (cached) {
            return { ...cached };
        }
        if (input.type === 'pn') {
            const jid = input.id;
            let lid = await resolveLid(lidMapping, jid);
            if (!lid) {
                const info = await fromWhatsApp(onWhatsApp, jid);
                lid = toLid(info?.lid) ?? toLid(info?.jid);
            }
            if (lid) {
                return buildResult(jid, lid);
            }
            return { jid, lid: NOT_FOUND };
        }
        const lid = input.id;
        let jid = await resolvePn(lidMapping, lid);
        if (!jid) {
            const info = await fromWhatsApp(onWhatsApp, lid);
            jid = toPn(info?.jid) ?? toPn(info?.lid);
        }
        if (jid) {
            return buildResult(jid, lid);
        }
        return { jid: NOT_FOUND, lid };
    };
};
