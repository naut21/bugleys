const caches = new WeakMap();
export const getGroupSendCache = groupMetadata => caches.get(groupMetadata);

// Cache only deterministic JID parsing. The caller must supply a fresh roster for every send.
export const makeGroupSendCache = (sock, fetchMetadata, ttl, now = () => performance.now()) => {
    const entries = new Map();
    const active = new Set();
    const invalidate = jid => {
        const all = !jid || jid === '@g.us';
        if (all) entries.clear();
        else entries.delete(jid);
        for (const send of active) {
            if (all || send.jid === jid) send.changed = true;
        }
    };
    const clear = () => invalidate();
    const notification = ({ attrs }) => {
        if (attrs?.type === 'w:g2' || attrs?.from?.endsWith('@g.us'))
            invalidate(attrs?.from);
    };
    const participants = ({ id }) => invalidate(id);
    const groups = updates => updates.forEach(participants);
    sock.ws.on('CB:notification', notification);
    sock.ws.on('CB:ib,,dirty', clear);
    sock.ev.on('group-participants.update', participants);
    sock.ev.on('groups.update', groups);
    sock.ev.on('groups.upsert', groups);
    sock.registerConnectionEndHandler(clear);
    sock.registerSocketEndHandler(() => {
        clear();
        sock.ws.off('CB:notification', notification);
        sock.ws.off('CB:ib,,dirty', clear);
        sock.ev.off('group-participants.update', participants);
        sock.ev.off('groups.update', groups);
        sock.ev.off('groups.upsert', groups);
    });
    const cache = {
        invalidate,
        watch(jid) {
            const send = { jid, changed: false, done: () => active.delete(send) };
            active.add(send);
            return send;
        },
        refresh: jid => fetchMetadata(jid),
        prepare(jid, ids, parse) {
            if (!ttl || !ids.length) return parse(ids);
            const entry = entries.get(jid);
            if (entry && now() < entry.expires && entry.ids.length === ids.length &&
                ids.every((id, i) => id === entry.ids[i])) {
                return entry.parsed;
            }
            entries.delete(jid);
            const parsed = parse(ids);
            if (entries.size >= 64)
                entries.delete(entries.keys().next().value);
            entries.set(jid, { ids: ids.slice(), parsed, expires: now() + ttl });
            return parsed;
        }
    };
    caches.set(cache.refresh, cache);
    return cache;
};
