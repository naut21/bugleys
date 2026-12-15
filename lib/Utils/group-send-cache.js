const caches = new WeakMap();
export const getGroupSendCache = groupMetadata => caches.get(groupMetadata);

// Short-lived snapshots for ordinary sends only. Public metadata queries stay fresh.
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
        get(jid) {
            const entry = entries.get(jid);
            if (entry && now() < entry.expires)
                return entry.data;
            entries.delete(jid);
        },
        async refresh(jid) {
            if (!ttl) return fetchMetadata(jid);
            // Invalidations and newer queries must win over a late IQ response.
            const entry = { expires: now() + ttl };
            entries.delete(jid);
            if (entries.size >= 64)
                entries.delete(entries.keys().next().value);
            entries.set(jid, entry);
            try {
                const data = await fetchMetadata(jid);
                if (entries.get(jid) === entry && data.id === jid && now() < entry.expires && data.participants?.length) {
                    entry.data = {
                        id: jid,
                        addressingMode: data.addressingMode,
                        ephemeralDuration: data.ephemeralDuration,
                        participants: data.participants.map(({ id }) => ({ id }))
                    };
                }
                return data;
            }
            finally {
                if (!entry.data && entries.get(jid) === entry)
                    entries.delete(jid);
            }
        }
    };
    caches.set(cache.refresh, cache);
    return cache;
};
