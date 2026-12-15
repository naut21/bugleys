// node --experimental-test-module-mocks --test test/group-send.test.js
import { test, mock } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { setImmediate as tick } from 'node:timers/promises';
import { makeGroupSendCache } from '../lib/Utils/group-send-cache.js';

mock.module('../lib/Socket/chats.js', { exports: { makeChatsSocket: config => config.transport } });
const { DEFAULT_CONNECTION_CONFIG } = await import('../lib/Defaults/index.js');
const { makeMessagesSocket } = await import('../lib/Socket/messages-send.js');
const a = '123@g.us', b = '456@g.us';
const snapshot = (id, user = '1') => ({ id, participants: [{ id: user + '@lid' }] });
function transport() {
    const ev = new EventEmitter(), ws = new EventEmitter();
    ev.createBufferedFunction = fn => fn;
    return {
        ev, ws, cleanDirtyBits() {}, registerSocketEndHandler: fn => ev.on('end', fn),
        registerConnectionEndHandler: fn => ev.on('disconnect', fn),
        signalRepository: { lidMapping: { getLIDForPN() {} } },
        messageSecretStore: { remember() {} },
        authState: { creds: { me: { id: '555@s.whatsapp.net' } }, keys: { get: async () => ({}) } }
    };
}
function setup(opts = {}) {
    const t = transport(), queries = [], devices = [], sent = [];
    t.sendNode = async node => { sent.push(node); };
    let user = '1', fail = false;
    t.query = async ({ attrs }) => {
        queries.push(attrs.to);
        if (fail) { fail = false; throw Error('timeout'); }
        const jid = user + '@lid';
        await tick();
        return { content: [{ tag: 'group', attrs: { id: attrs.to, addressing_mode: 'lid' },
            content: [{ tag: 'participant', attrs: { jid } }] }] };
    };
    const sock = makeMessagesSocket({ ...DEFAULT_CONNECTION_CONFIG, transport: t,
        userDevicesCache: { mget(users) { devices.push(users); throw Error('stop before encryption'); } },
        ...opts });
    const send = (jid = a, options = {}) =>
        assert.rejects(sock.sendMessage(jid, { text: 'ping' }, options), /stop before encryption/);
    return { t, sock, queries, devices, send, sent, failNext: () => fail = true, change: value => user = value };
}
test('missing notification: default sends must still see departures', async () => {
    const s = setup();
    await s.send();
    s.change('2');
    await s.send();
    assert.deepEqual(s.devices, [['1'], ['2']]);
});
test('opt-in: reuse public query but never share mutable objects or cache permission reads', async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    const data = await s.sock.groupMetadata(a);
    data.participants[0].id = '7@lid';
    await s.send();
    s.change('2');
    assert.equal((await s.sock.groupMetadata(a)).participants[0].id, '2@lid');
    await s.send();
    assert.deepEqual(s.devices, [['1'], ['2']]);
    assert.equal(s.queries.length, 2);
});
for (const [event, payload] of [
    ['group-participants.update', { id: a, action: 'remove' }],
    ['group-participants.update', { id: a, action: 'add' }],
    ['group-participants.update', { id: a, action: 'demote' }],
    ['groups.update', [{ id: a }]], ['groups.upsert', [{ id: a }]],
    ['CB:notification', { attrs: { from: a, type: 'w:g2' } }],
    ['CB:ib,,dirty', { content: [{ tag: 'dirty', attrs: { type: 'groups' } }] }], ['disconnect', {}]
]) test('invalidate on ' + event + ' ' + (payload.action || ''), async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    await s.send();
    s.change('2');
    (event.startsWith('CB:') ? s.t.ws : s.t.ev).emit(event, payload);
    await s.send();
    assert.deepEqual(s.devices, [['1'], ['2']]);
});
test('force fresh bypasses recent data', async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    await s.send();
    s.change('2');
    await s.send(a, { useCachedGroupMetadata: false });
    assert.deepEqual(s.devices, [['1'], ['2']]);
});
test('custom cache remains authoritative', async () => {
    const s = setup({ groupSendCacheMs: 2000, cachedGroupMetadata: async id => snapshot(id, '9') });
    await s.send();
    assert.deepEqual(s.devices, [['9']]);
    assert.equal(s.queries.length, 0);
});
test('simultaneous sends serialize per group and release on error', async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    await Promise.all([s.send(), s.send(), s.send(b), s.send()]);
    assert.deepEqual(s.queries.sort(), [a,b]);
    assert.equal(s.devices.length, 4);
});
test('late results after removal are not cached', async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    const pending = s.sock.groupMetadata(a);
    s.t.ev.emit('group-participants.update', { id: a, action: 'remove' });
    s.change('2');
    await pending;
    await s.send();
    assert.deepEqual(s.devices, [['2']]);
});
test('deadline is not extended by reads', async () => {
    let now = 0;
    const c = makeGroupSendCache(transport(), id => snapshot(id), 2000, () => now);
    await c.refresh(a);
    now = 1999;
    assert.ok(c.get(a));
    now = 2000;
    assert.equal(c.get(a), undefined);
});
test('departure while reading sender keys drops cached recipient', async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    await s.send();
    s.t.authState.keys.get = async () => {
        s.change('2');
        s.t.ev.emit('group-participants.update', { id: a, action: 'remove' });
        return {};
    };
    await s.send();
    assert.deepEqual(s.devices, [['1'], ['2']]);
});
test('out-of-order replies never restore the older list', async () => {
    const p = Promise.withResolvers();
    let n = 0;
    const c = makeGroupSendCache(transport(), id => ++n === 1 ? p.promise : snapshot(id,'2'), 2000);
    const first = c.refresh(a);
    await c.refresh(a);
    p.resolve(snapshot(a));
    await first;
    assert.deepEqual(c.get(a).participants, snapshot(a,'2').participants);
});
test('failed refresh removes previously valid result and allows recovery', async () => {
    let failed = false;
    const c = makeGroupSendCache(transport(), id => {
        if (failed) throw Error('timeout');
        return snapshot(id);
    }, 2000);
    await c.refresh(a);
    failed = true;
    await assert.rejects(c.refresh(a), /timeout/);
    assert.equal(c.get(a), undefined);
    failed = false;
    await c.refresh(a);
    assert.ok(c.get(a));
});
test('wrong group or empty response never fills the cache', async () => {
    for (const data of [snapshot(b), { id:a, participants:[] }]) {
        const c = makeGroupSendCache(transport(), () => data, 2000);
        await c.refresh(a);
        assert.equal(c.get(a), undefined);
    }
});
test('isolation across sockets and groups, eviction and cleanup', async () => {
    const t = transport();
    const c = makeGroupSendCache(t, id => snapshot(id), 2000);
    const other = makeGroupSendCache(transport(), id => snapshot(id), 2000);
    await other.refresh(a);
    for (let i = 0; i < 65; i++) await c.refresh(i+'@g.us');
    assert.equal(c.get('0@g.us'), undefined);
    assert.ok(c.get('1@g.us'));
    await c.refresh(a);
    await c.refresh(b);
    t.ev.emit('group-participants.update', { id:a });
    assert.ok(other.get(a));
    assert.ok(c.get(b));
    assert.equal(c.get(a), undefined);
    t.ev.emit('end');
    assert.equal(c.get(b), undefined);
    assert.equal(t.ws.listenerCount('CB:notification'), 0);
    assert.equal(t.ev.listenerCount('groups.update'), 0);
});
test('slow group does not block other groups', async () => {
    const s = setup();
    const gate = Promise.withResolvers();
    s.t.authState.keys.get = async (_, [jid]) => jid === a ? gate.promise : {};
    const first = s.send(a);
    await s.send(b);
    assert.equal(s.devices.length, 1);
    gate.resolve({});
    await first;
    assert.equal(s.devices.length, 2);
});
test('local group mutation invalidates immediately', async () => {
    const s = setup({ groupSendCacheMs: 2000 });
    await s.send();
    await s.sock.groupUpdateSubject(a, 'new');
    s.change('2');
    await s.send();
    assert.deepEqual(s.devices, [['1'], ['2']]);
});
test('1000 participants, cold and warm sends', async () => {
    const data = { id: a, participants: Array.from({length:1000}, (_, i) => ({id:i+'@lid'})) };
    const c = makeGroupSendCache(transport(), () => data, 2000);
    await c.refresh(a);
    assert.deepEqual(c.get(a).participants, data.participants);
    c.invalidate(a);
    assert.equal(c.get(a), undefined);
});
function simulated(opts = {}) {
    const s = setup({
        emitOwnEvents: false, enableRecentMessageCache: false,
        userDevicesCache: { mget: users => Object.fromEntries(users.map(user => [user, [{ user, device: 0, server: 'lid' }]])) },
        ...opts
    });
    s.t.authState.keys.get = async (_, [jid]) => ({ [jid]: { '1@lid':true, '2@lid':true } });
    s.t.signalRepository.encryptGroupMessage = async () => ({ ciphertext: Buffer.from('mock') });
    return s;
}
test('successful burst reaches transport in order', async () => {
    const s = simulated({ groupSendCacheMs: 2000 });
    await Promise.all(Array.from({length:20}, (_,i) => s.sock.sendMessage(a, { text:'ping' }, {messageId: 'm'+i})));
    assert.deepEqual(s.sent.map(n => n.attrs.id), Array.from({length:20}, (_,i) => 'm'+i));
    assert.equal(s.queries.length, 1);
    s.t.ev.emit('end');
});
for (const warm of [null, false, true]) test('membership changes during encryption, warm=' + warm, async () => {
    const s = simulated({ groupSendCacheMs: warm === null ? 0 : 2000 });
    if (warm) await s.sock.groupMetadata(a);
    s.t.signalRepository.encryptGroupMessage = async () => {
        s.t.ws.emit('CB:notification', {attrs:{ from:a, type:'w:g2' }});
        return { ciphertext: Buffer.from('mock') };
    };
    await assert.rejects(s.sock.sendMessage(a, { text:'ping' }), e => e.output?.statusCode === 409);
    assert.equal(s.sent.length, 0);
});
test('default burst never reuses a participant list', async () => {
    const s = simulated();
    for (let i = 0; i < 20; i++) await s.sock.sendMessage(a, { text:'ping' });
    assert.equal(s.sent.length, 20);
    assert.equal(s.queries.length, 20);
    s.t.ev.emit('end');
});
test('no send after key read error', async () => {
    const s = setup({ groupSendCacheMs:2000 });
    await s.send();
    s.t.ev.emit('group-participants.update', { id:a });
    s.t.authState.keys.get = async () => { throw Error('key read failed'); };
    await assert.rejects(s.sock.sendMessage(a, { text:'ping' }), /key read failed/);
    assert.equal(s.sent.length, 0);
});
test('lost notification with opt-in: bounded staleness and mandatory refresh at expiry', async () => {
    let now = 0, user = '1';
    const c = makeGroupSendCache(transport(), id => snapshot(id, user), 2000, () => now);
    await c.refresh(a);
    user = '2';
    now = 1999;
    assert.equal(c.get(a).participants[0].id, '1@lid');
    now++;
    assert.equal(c.get(a), undefined);
    await c.refresh(a);
    assert.equal(c.get(a).participants[0].id, '2@lid');
});
test('failed metadata query does not deliver, next send recovers', async () => {
    const s = simulated({ groupSendCacheMs: 2000 });
    await s.sock.groupMetadata(a);
    s.t.ev.emit('group-participants.update', {id:a});
    s.failNext();
    await assert.rejects(s.sock.sendMessage(a, {text:'hi'}), /timeout/);
    assert.equal(s.sent.length, 0);
    await s.sock.sendMessage(a, {text:'ok'});
    assert.equal(s.sent.length, 1);
    s.t.ev.emit('end');
});
test('unrelated group change leaves valid sends alone', async () => {
    const s = simulated({ groupSendCacheMs: 2000 });
    s.t.signalRepository.encryptGroupMessage = async () => {
        s.t.ev.emit('group-participants.update', {id:b});
        return { ciphertext: Buffer.from('mock') };
    };
    await s.sock.sendMessage(a, {text:'hi'});
    assert.equal(s.sent.length, 1);
    s.t.ev.emit('end');
});
