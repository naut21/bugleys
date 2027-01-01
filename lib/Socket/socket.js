import { Boom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { proto } from 'protococktail';
import { URL } from 'url';
import { DEF_CALLBACK_PREFIX, DEF_TAG_PREFIX, INITIAL_PREKEY_COUNT, MIN_PREKEY_COUNT, NOISE_WA_HEADER, OFFLINE_BATCH_DEBOUNCE_MS, OFFLINE_BATCH_SIZE, PROCESSABLE_HISTORY_TYPES, TimeMs, UPLOAD_TIMEOUT } from '../Defaults/index.js';
import { makeLibSignalRepository } from '../Signal/libsignal.js';
import { storesMemberPairs } from '../Signal/lid-mapping.js';
import { QueryIds, ReachoutTimelockEnforcementType } from '../Types/index.js';
import { DisconnectReason, XWAPaths } from '../Types/index.js';
import { addTransactionCapability, aesEncryptCTR, buildPairingQRData, bytesToCrockford, configureSuccessfulPairing, Curve, DEF_MEDIA_HOST, defaultReconnectPolicy, derivePairingCodeKey, generateLoginNode, generateMdTagPrefix, generateRegistrationNode, getCodeFromWSError, getErrorCodeFromStreamError, getNextPreKeysNode, getPairingCodePlatform, getPreKeys, makeEventBuffer, makeNoiseHandler, promiseTimeout, signedKeyPair, unixTimestampSeconds, xmppSignedPreKey } from '../Utils/index.js';
import { afterTransaction, captureContext, outsideTransactions, sealedTransaction, sharedTxStorage } from '../Utils/async-context.js';
import { describeError } from '../Utils/describe-error.js';
import { makeEventBufferWith } from '../Utils/event-buffer.js';
import { flushEvents } from '../Utils/flush-events.js';
import { receiverFor, waitForDelivery } from '../Utils/inbound-decryption.js';
import { LiveMap } from '../Utils/live-map.js';
import { parseLoginFailure } from '../Utils/login-failure.js';
import { makeMutex } from '../Utils/make-mutex.js';
import { onRollback, watchSessions } from '../Utils/member-pairs.js';
import { drainNoiseFrames, releaseNoiseSession } from '../Utils/noise-session-cleanup.js';
import { preKeyAllocation } from '../Utils/pre-key-manager.js';
import { getPreKeyUploadWait, makePreKeyDigestCheck, MIN_PREKEY_UPLOAD_PAUSE_SECONDS, reserveRepairPreKeyIds } from '../Utils/prekey-digest.js';
import { makeServerProps } from '../Utils/server-props.js';
import { readTcTokens } from '../Utils/tc-token-utils.js';
import { areJidsSameUser, assertNodeErrorFree, binaryNodeToString, encodeBinaryNode, getAllBinaryNodeChildren, getBinaryNodeChild, getBinaryNodeChildren, isHostedLidUser, isHostedPnUser, isLidUser, isPnUser, jidDecode, jidEncode, jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { BinaryInfo } from '../WAM/BinaryInfo.js';
import { USyncQuery, USyncUser } from '../WAUSync/index.js';
import { getWatchedAttributes, isEveryNameWatched } from './Client/types.js';
import { WebSocketClient } from './Client/index.js';
import { executeWMexQuery } from './mex.js';
import { hasPausedSince, watchPauses } from './pause-watch.js';
const SILENT_SECONDS_AFTER_PAUSE = 10;
const LOGIN_MEDIA_CONN_TIMEOUT_MS = 10000;
const LOGIN_STEP_TIMEOUT_MS = 60000;
const newlyPairedDevices = new WeakSet();
const abortPendingWaiters = (waiters, error) => {
    for (const abort of [...waiters.keys()])
        abort(error);
};
const LATE_CALL_WAIT_MS = 10000;
const runHandlers = async (handlers, error, logger, run = (call) => call()) => {
    for (const handler of handlers) {
        try {
            await run(() => handler(error));
        }
        catch (err) {
            logger.error({ err }, 'error in socket end handler');
        }
    }
};
const reportClose = (ev, logger, error, initiatedBy) => {
    try {
        ev.emit('connection.update', {
            connection: 'close',
            lastDisconnect: { error, date: new Date(), ...(initiatedBy && { initiatedBy }) }
        });
    }
    catch (err) {
        logger.error({ err }, 'a listener failed on close');
    }
};
export const makeSocket = (config) => {
    const { waWebSocketUrl, connectTimeoutMs, logger, keepAliveIntervalMs, browser, auth: authState, printQRInTerminal, defaultQueryTimeoutMs, transactionOpts, qrTimeout, markOnlineOnConnect, makeSignalRepository } = config;
    const publicWAMBuffer = new BinaryInfo();
    let serverTimeOffsetMs = 0;
    const uqTagId = generateMdTagPrefix();
    const generateMessageTag = () => `${uqTagId}${epoch++}`;
    if (printQRInTerminal) {
        logger.warn({}, '⚠️ The printQRInTerminal option has been deprecated. You will no longer receive QR codes in the terminal automatically. Please listen to the connection.update event yourself and handle the QR your way. You can remove this message by removing this opttion. This message will be removed in a future version.');
    }
    if (browser[1].toLocaleLowerCase().includes('android')) {
        logger.warn('⚠️ Using the Android browser is experimental and may lead to unexpected behavior. Use at your own risk.');
    }
    const syncDisabled = PROCESSABLE_HISTORY_TYPES.map(syncType => config.shouldSyncHistoryMessage({ syncType })).filter(x => x === false)
        .length === PROCESSABLE_HISTORY_TYPES.length;
    if (syncDisabled) {
        logger.warn('⚠️ DANGER: DISABLING ALL SYNC BY shouldSyncHistoryMsg PREVENTS BAILEYS FROM ACCESSING INITIAL LID MAPPINGS, LEADING TO INSTABILIY AND SESSION ERRORS');
    }
    const url = new URL(waWebSocketUrl);
    if (config.mobile || url.protocol === 'tcp:') {
        throw new Boom('Mobile API is not supported anymore', { statusCode: DisconnectReason.loggedOut });
    }
    const route = authState?.creds?.routingInfo;
    if (url.href === 'wss://web.whatsapp.com/ws/chat' && Buffer.isBuffer(route) && route.length) {
        url.searchParams.set('ED', route.toString('base64url'));
    }
    const autoConnect = config.autoConnect !== false;
    const reconnectPolicy = config.reconnect === false
        ? undefined
        : typeof config.reconnect === 'function'
            ? config.reconnect
            : defaultReconnectPolicy;
    if (autoConnect && config.reconnect !== undefined) {
        logger.warn('the reconnect option only applies to sockets created with autoConnect: false; ignoring it');
    }
    const makeConnectionNoise = () => {
        const keyPair = Curve.generateKeyPair();
        const handler = makeNoiseHandler({
            keyPair,
            NOISE_HEADER: NOISE_WA_HEADER,
            logger,
            routingInfo: authState?.creds?.routingInfo,
            certificateRoot: config.noiseCertificateRoot
        });
        return { publicKey: keyPair.public, handler };
    };
    const ws = new WebSocketClient(url, config);
    const { emit: ownEmit } = ws;
    let { publicKey: ephemeralPublicKey, handler: noise } = makeConnectionNoise();
    let handshakeNoise;
    const sendRawMessage = (data) => handshakeNoise === noise && !noise.isReady
        ? Promise.reject(new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed }))
        : sendFrame(data);
    const sendFrame = async (data) => {
        if (!ws.isOpen) {
            throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
        }
        const bytes = noise.encodeFrame(data);
        let timer;
        try {
            const written = await new Promise((resolve, reject) => {
                if (connectTimeoutMs) {
                    timer = setTimeout(() => resolve(false), connectTimeoutMs);
                }
                ws.send(bytes, err => (err ? reject(err) : resolve(true)));
            });
            if (!written) {
                throw new Boom('Timed Out', {
                    statusCode: DisconnectReason.timedOut,
                    data: { stack: new Error('the write did not finish in time').stack }
                });
            }
        }
        finally {
            clearTimeout(timer);
        }
    };
    const sendNode = (frame) => {
        if (logger.level === 'trace') {
            logger.trace({ xml: binaryNodeToString(frame), msg: 'xml send' });
        }
        const buff = encodeBinaryNode(frame);
        return sendRawMessage(buff);
    };
    const inFlightQueryTags = new LiveMap();
    const pendingWaiterAborts = new LiveMap();
    const waitForMessageInternal = async (msgId, timeoutMs = defaultQueryTimeoutMs, signal) => {
        if (destroying) {
            throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
        }
        if (signal?.aborted) {
            throw new Boom('Query Cancelled', { statusCode: DisconnectReason.connectionClosed });
        }
        if (inFlightQueryTags.has(msgId)) {
            throw new Boom('duplicate in-flight query tag', {
                statusCode: 409,
                data: { msgId }
            });
        }
        inFlightQueryTags.set(msgId, true);
        let onRecv;
        let onErr;
        let onAbort;
        let resolvedOnce = false;
        let connectionError;
        try {
            const result = await promiseTimeout(timeoutMs, (resolve, reject) => {
                onRecv = data => {
                    if (resolvedOnce) {
                        logger?.warn?.({ msgId }, 'duplicate response for in-flight query tag (later response dropped)');
                        return;
                    }
                    resolvedOnce = true;
                    resolve(data);
                };
                onErr = err => {
                    connectionError ?? (connectionError = (typeof err !== 'number' && err) ||
                        new Boom('Connection Closed', {
                            statusCode: DisconnectReason.connectionClosed
                        }));
                    reject(connectionError);
                };
                onAbort = () => {
                    reject(new Boom('Query Cancelled', { statusCode: DisconnectReason.connectionClosed }));
                };
                pendingWaiterAborts.set(onErr, true);
                signal?.addEventListener('abort', onAbort, { once: true });
                ws.on(`TAG:${msgId}`, onRecv);
                ws.on('close', onErr);
                ws.on('error', onErr);
            });
            return result;
        }
        catch (error) {
            if (error !== connectionError &&
                error instanceof Boom &&
                error.output?.statusCode === DisconnectReason.timedOut) {
                logger?.warn?.({ msgId }, 'timed out waiting for message');
                throw new Boom(`Timed out waiting for response to query ${msgId}`, {
                    statusCode: DisconnectReason.timedOut,
                    data: { msgId, timeoutMs }
                });
            }
            throw error;
        }
        finally {
            inFlightQueryTags.delete(msgId);
            if (onRecv)
                ws.off(`TAG:${msgId}`, onRecv);
            if (onErr) {
                pendingWaiterAborts.delete(onErr);
                ws.off('close', onErr);
                ws.off('error', onErr);
            }
            if (onAbort) {
                signal?.removeEventListener('abort', onAbort);
            }
        }
    };
    const waitForMessage = (msgId, timeoutMs = defaultQueryTimeoutMs) => waitForMessageInternal(msgId, timeoutMs);
    const query = async (node, timeoutMs) => {
        if (!node.attrs.id) {
            node.attrs.id = generateMessageTag();
        }
        const msgId = node.attrs.id;
        const controller = new AbortController();
        const wait = waitForMessageInternal(msgId, timeoutMs, controller.signal);
        wait.catch(() => { });
        let result;
        try {
            const sent = sendNode(node);
            node = undefined;
            [result] = await Promise.all([wait, sent]);
        }
        catch (err) {
            controller.abort();
            await wait.catch(() => { });
            throw err;
        }
        if (result && 'tag' in result) {
            assertNodeErrorFree(result);
        }
        return result;
    };
    let mediaConn;
    let mediaHost = DEF_MEDIA_HOST;
    const mediaConnMutex = makeMutex();
    const safeAwaitMediaConn = async () => {
        if (!mediaConn)
            return undefined;
        try {
            return await mediaConn;
        }
        catch (err) {
            logger.warn?.({ err }, 'previous media_conn fetch failed, will retry');
            mediaConn = undefined;
            return undefined;
        }
    };
    const fetchMediaConn = async (forceGet, timeoutMs) => {
        const cached = await safeAwaitMediaConn();
        if (cached && !forceGet && new Date().getTime() - cached.fetchDate.getTime() <= cached.ttl * 1000) {
            return cached;
        }
        return mediaConnMutex.mutex(async () => {
            const after = await safeAwaitMediaConn();
            if (after && !forceGet && new Date().getTime() - after.fetchDate.getTime() <= after.ttl * 1000) {
                return after;
            }
            mediaConn = (async () => {
                const result = await query({
                    tag: 'iq',
                    attrs: {
                        type: 'set',
                        xmlns: 'w:m',
                        to: S_WHATSAPP_NET
                    },
                    content: [{ tag: 'media_conn', attrs: {} }]
                }, timeoutMs);
                const mediaConnNode = getBinaryNodeChild(result, 'media_conn');
                const node = {
                    hosts: getBinaryNodeChildren(mediaConnNode, 'host').map(({ attrs }) => ({
                        hostname: attrs.hostname,
                        maxContentLengthBytes: +attrs.maxContentLengthBytes
                    })),
                    auth: mediaConnNode.attrs.auth,
                    ttl: +mediaConnNode.attrs.ttl,
                    fetchDate: new Date()
                };
                logger.debug('fetched media conn');
                if (node.hosts[0]) {
                    mediaHost = node.hosts[0].hostname;
                }
                return node;
            })();
            return mediaConn;
        });
    };
    const refreshMediaConn = (forceGet = false) => fetchMediaConn(forceGet);
    const getMediaHost = () => mediaHost;
    const rotateSignedPreKey = async () => {
        const newId = (creds.signedPreKey.keyId || 0) + 1;
        const skey = await signedKeyPair(creds.signedIdentityKey, newId);
        await query({
            tag: 'iq',
            attrs: { to: S_WHATSAPP_NET, type: 'set', xmlns: 'encrypt' },
            content: [
                {
                    tag: 'rotate',
                    attrs: {},
                    content: [xmppSignedPreKey(skey)]
                }
            ]
        });
        ev.emit('creds.update', { signedPreKey: skey });
    };
    const executeUSyncQuery = async (usyncQuery) => {
        if (usyncQuery.protocols.length === 0) {
            throw new Boom('USyncQuery must have at least one protocol');
        }
        const validUsers = usyncQuery.users;
        const userNodes = validUsers.map(user => {
            return {
                tag: 'user',
                attrs: {
                    jid: !user.phone ? user.id : undefined
                },
                content: [
                    ...(user.tcToken ? [{ tag: 'tctoken', attrs: {}, content: user.tcToken }] : []),
                    ...usyncQuery.protocols.map(a => a.getUserElement(user)).filter(a => a !== null)
                ]
            };
        });
        const listNode = {
            tag: 'list',
            attrs: {},
            content: userNodes
        };
        const queryNode = {
            tag: 'query',
            attrs: {},
            content: usyncQuery.protocols.map(a => a.getQueryElement())
        };
        const iq = {
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'get',
                xmlns: 'usync'
            },
            content: [
                {
                    tag: 'usync',
                    attrs: {
                        context: usyncQuery.context,
                        mode: usyncQuery.mode,
                        sid: generateMessageTag(),
                        last: 'true',
                        index: '0'
                    },
                    content: [queryNode, listNode]
                }
            ]
        };
        const result = await query(iq);
        const parsed = usyncQuery.parseUSyncQueryResult(result);
        if (parsed?.errors) {
            logger.warn({ errors: parsed.errors, context: usyncQuery.context }, 'server refused part of a USync query');
        }
        return parsed;
    };
    const moveSessions = async (newPairs, confirmDevices = true) => {
        const { lidMapping } = signalRepository;
        let moved = false;
        const newPns = newPairs.map(({ pn }) => pn);
        const toMigrate = new Set(newPns.length ? ((await signalRepository.pnsWithSession?.(newPns, { confirmDevices })) ?? newPns) : []);
        for (const pair of newPairs) {
            const { lid, pn } = pair;
            if (!toMigrate.has(pn))
                continue;
            if (sealedTransaction(keys))
                break;
            const { migrated } = await signalRepository.migrateSession(pn, lid);
            if (migrated) {
                moved = true;
                await lidMapping.storeLIDPNMappings([{ lid, pn }]).catch(err => {
                    logger.warn({ err: describeError(err) }, 'failed to store the LID mapping of a migrated session');
                });
            }
            if (moved && sealedTransaction(keys)) {
                await learnLIDMappings([pair]);
                if (newPairs.length > 1)
                    await learnLIDMappings(newPairs.filter(other => other !== pair));
                break;
            }
        }
        return moved;
    };
    const saveAndMove = async (pairs) => {
        const { lidMapping } = signalRepository;
        const [first, second] = pairs;
        const overlapping = first && second && areJidsSameUser(first.pn, second.pn) !== areJidsSameUser(first.lid, second.lid);
        if ((pairs.length > 2 || overlapping) && storesMemberPairs(lidMapping)) {
            const fresh = makeSignalRepository === makeLibSignalRepository &&
                signalRepository.pnsWithSession === preflight &&
                signalRepository.migrateSession === migrate;
            return lidMapping.storeLIDPNMappings(pairs, { moveSessions, fresh });
        }
        const known = await lidMapping.getLIDsForPNs(pairs.map(({ pn }) => pn), { useUSync: false });
        const lidUsers = new Map(known?.map(({ pn, lid }) => [jidDecode(pn)?.user, jidDecode(lid)?.user]));
        const newPairs = pairs.filter(({ lid, pn }) => lidUsers.get(jidDecode(pn)?.user) !== jidDecode(lid)?.user);
        await moveSessions(newPairs, false);
        await lidMapping.storeLIDPNMappings(pairs);
    };
    const unmoved = new Set();
    const savePairsNow = async (pairs) => {
        const changed = await watchSessions(keys, () => saveAndMove(pairs));
        if (!changed.size && !unmoved.size)
            return;
        const pns = new Set(pairs.map(({ pn }) => pn));
        for (const pn of pns)
            if (changed.has(jidDecode(pn)?.user ?? ''))
                unmoved.add(pn);
        const finishMove = async (pn) => {
            const lid = await signalRepository.lidMapping.getLIDForPN(pn, { useUSync: false });
            if (lid)
                await signalRepository.migrateSession(pn, lid);
            if (sealedTransaction(keys))
                return afterTransaction(keys, finishMove)(pn);
            unmoved.delete(pn);
            onRollback(keys, () => unmoved.add(pn));
        };
        const moves = [...pns].filter(pn => unmoved.has(pn)).map(finishMove);
        for (const move of await Promise.allSettled(moves))
            if (move.status === 'rejected')
                throw move.reason;
    };
    let savingPairs;
    const savePairs = async (pairs) => {
        if (!pairs.length)
            return;
        if (keys.isInTransaction())
            return savePairsNow(pairs);
        const save = () => savePairsNow(pairs);
        const pending = savingPairs ? savingPairs.then(save, save) : save();
        savingPairs = pending;
        try {
            await pending;
        }
        finally {
            if (savingPairs === pending)
                savingPairs = undefined;
        }
    };
    const onWhatsApp = async (...phoneNumber) => {
        const phoneQuery = new USyncQuery();
        const lidQuery = new USyncQuery();
        let contactEnabled = false;
        let lidQueryEnabled = false;
        const userJid = (jid) => (jid.includes('@') ? jid : `${jid.replace(/\D/g, '')}@s.whatsapp.net`);
        const tokens = serverProps.privacyTokenOnLookup
            ? await readTcTokens({ authState: { keys }, signalRepository, serverProps }, phoneNumber.map(userJid), logger)
            : undefined;
        for (const jid of phoneNumber) {
            const tcToken = tokens?.get(userJid(jid));
            if (isLidUser(jid) || isHostedLidUser(jid)) {
                if (!lidQueryEnabled) {
                    lidQueryEnabled = true;
                    lidQuery.withLIDProtocol();
                }
                lidQuery.withUser(Object.assign(new USyncUser().withId(jidNormalizedUser(jid)), { tcToken }));
            }
            else {
                if (!contactEnabled) {
                    contactEnabled = true;
                    phoneQuery.withContactProtocol().withLIDProtocol();
                }
                const phone = `+${jid.replace('+', '').split('@')[0]?.split(':')[0]}`;
                phoneQuery.withUser(Object.assign(new USyncUser().withPhone(phone), { tcToken }));
            }
        }
        if (phoneQuery.users.length === 0 && lidQuery.users.length === 0) {
            return [];
        }
        const [phoneResults, lidResults] = await Promise.all([
            phoneQuery.users.length > 0 ? executeUSyncQuery(phoneQuery) : undefined,
            lidQuery.users.length > 0
                ? executeUSyncQuery(lidQuery).catch(err => {
                    if (!phoneQuery.users.length)
                        throw err;
                    logger.warn({ err: describeError(err) }, 'LID lookup failed, returning only the phone number results');
                    return undefined;
                })
                : undefined
        ]);
        if (phoneQuery.users.length > 0 && !phoneResults && lidQuery.users.length === 0) {
            return undefined;
        }
        if (lidQuery.users.length > 0 && !lidResults && phoneQuery.users.length === 0) {
            return undefined;
        }
        const output = [];
        const mappingsToStore = [];
        if (phoneResults) {
            for (const item of phoneResults.list) {
                if (!item.contact) {
                    continue;
                }
                const isIdLid = Boolean(isLidUser(item.id) || isHostedLidUser(item.id));
                const lid = isIdLid
                    ? item.id
                    : typeof item.lid === 'string' && (isLidUser(item.lid) || isHostedLidUser(item.lid))
                        ? item.lid
                        : undefined;
                const pn = isIdLid ? item.pn : item.id;
                if (lid && pn && (isPnUser(pn) || isHostedPnUser(pn))) {
                    mappingsToStore.push({ lid, pn });
                }
                output.push({
                    jid: pn || item.id,
                    exists: item.contact,
                    ...(lid ? { lid } : {})
                });
            }
        }
        if (lidResults) {
            for (const item of lidResults.list) {
                if (!item.lid && !item.pn) {
                    continue;
                }
                const lid = isLidUser(item.id) || isHostedLidUser(item.id) ? item.id : typeof item.lid === 'string' ? item.lid : undefined;
                const replyPn = [item.pn, item.id].find(jid => isPnUser(jid) || isHostedPnUser(jid));
                let pn = replyPn && jidNormalizedUser(replyPn);
                if (lid && pn) {
                    mappingsToStore.push({ lid, pn });
                }
                else if (lid && !pn) {
                    const learnedPn = mappingsToStore.find(mapping => mapping.lid === lid)?.pn;
                    const storedPn = learnedPn ||
                        (await signalRepository.lidMapping.getPNForLID(lid).catch(err => {
                            logger.warn({ err: describeError(err) }, 'failed to read the phone number of a LID, returning the LID');
                            return null;
                        }));
                    if (storedPn) {
                        pn = jidNormalizedUser(storedPn);
                    }
                }
                output.push({
                    jid: pn || item.id,
                    exists: true,
                    ...(lid ? { lid } : {})
                });
            }
        }
        if (mappingsToStore.length > 0) {
            try {
                await learnLIDMappings(mappingsToStore);
            }
            catch (err) {
                logger.warn({ err: describeError(err), count: mappingsToStore.length }, 'failed to store LID mappings from onWhatsApp');
            }
        }
        return output;
    };
    let lidLookupsPausedUntil = 0;
    const pnFromLIDUSync = async (jids) => {
        if (Date.now() < lidLookupsPausedUntil) {
            logger.debug({ until: lidLookupsPausedUntil }, 'server asked to back off, skipping the LID lookup');
            return;
        }
        const usyncQuery = new USyncQuery().withLIDProtocol().withContext('background');
        for (const jid of jids) {
            if (isLidUser(jid)) {
                logger?.warn('LID user found in LID fetch call');
                continue;
            }
            else {
                usyncQuery.withUser(new USyncUser().withId(jid));
            }
        }
        if (usyncQuery.users.length === 0) {
            return [];
        }
        const results = await executeUSyncQuery(usyncQuery);
        const backoff = results?.errors?.lid?.backoff;
        if (backoff) {
            lidLookupsPausedUntil = Math.max(lidLookupsPausedUntil, Date.now() + backoff * 1000);
        }
        if (results) {
            const pairs = results.list.filter(a => !!a.lid).map(({ lid, id }) => ({ pn: id, lid: lid }));
            // no answer is not the same as an answer without LIDs
            return pairs.length || !results.errors?.lid ? pairs : undefined;
        }
    };
    const ev = authState.keys.lidLayout
        ? makeEventBufferWith(logger, run => outsideTransactions(keys, run))
        : makeEventBuffer(logger);
    const { creds } = authState;
    const serverProps = makeServerProps(creds);
    const ownKeys = authState.keys.claim?.(error => queueMicrotask(() => void end(error))) ?? authState.keys;
    const keys = addTransactionCapability(ownKeys, logger, transactionOpts);
    const learnLIDMappings = afterTransaction(keys, savePairs);
    const savedLidMappings = new WeakSet();
    const onLidMappingUpdate = (mapping) => {
        savedLidMappings.add(mapping);
        ev.emit('lid-mapping.update', mapping);
    };
    const signalRepository = makeSignalRepository({ creds, keys }, logger, pnFromLIDUSync, onLidMappingUpdate);
    const { pnsWithSession: preflight, migrateSession: migrate } = signalRepository;
    const storeExternalMapping = async (lid, pn) => {
        try {
            await signalRepository.lidMapping.storeLIDPNMappings([{ lid, pn }], { emit: false });
        }
        catch (err) {
            logger.warn({ err: describeError(err) }, 'Failed to store LID-PN mapping');
        }
    };
    ev.on('lid-mapping.update', mapping => {
        if (savedLidMappings.delete(mapping))
            return;
        void storeExternalMapping(mapping.lid, mapping.pn);
    });
    let lastDateRecv;
    let epoch = 1;
    let keepAliveReq;
    let keepAliveGeneration = 0;
    let stopWatchingPauses;
    let arrivals = 0;
    let connectionGeneration = 0;
    let qrTimer;
    let refreshPairingQR;
    let offlineCatchUpActive = false;
    let offlineStanzasSinceRequest = 0;
    let offlineBatchTimer;
    let closed = !autoConnect;
    let status = 'idle';
    let stopReconnecting = false;
    let reconnectAttempt = 0;
    let openedAt;
    let reconnectTimer;
    let pendingConnect;
    let closingPromise;
    let handlerRun;
    const endHandlerKey = {};
    let handlerClose;
    let destroying = false;
    let cancelDeliveryWait;
    const connectionEndHandlers = [];
    const socketEndHandlers = [];
    connectionEndHandlers.push(() => {
        mediaConn = undefined;
    });
    const onUnexpectedError = (err, msg) => {
        logger.error({ err: describeError(err) }, `unexpected error in '${msg}'`);
    };
    const awaitNextMessage = async (sendMsg) => {
        if (!ws.isOpen) {
            throw new Boom('Connection Closed', {
                statusCode: DisconnectReason.connectionClosed
            });
        }
        let onOpen;
        let onClose;
        let onAbort;
        const result = promiseTimeout(connectTimeoutMs, (resolve, reject) => {
            onOpen = resolve;
            onClose = mapWebSocketError(reject);
            onAbort = err => reject(err ||
                new Boom('Connection Closed', {
                    statusCode: DisconnectReason.connectionClosed
                }));
            pendingWaiterAborts.set(onAbort, true);
            ws.on('frame', onOpen);
            ws.on('close', onClose);
            ws.on('error', onClose);
        }).finally(() => {
            pendingWaiterAborts.delete(onAbort);
            ws.off('frame', onOpen);
            ws.off('close', onClose);
            ws.off('error', onClose);
        });
        if (sendMsg) {
            sendFrame(sendMsg).catch(onClose);
        }
        return result;
    };
    const validateConnection = async () => {
        const ownNoise = noise;
        handshakeNoise = ownNoise;
        let helloMsg = {
            clientHello: { ephemeral: ephemeralPublicKey }
        };
        helloMsg = proto.HandshakeMessage.fromObject(helloMsg);
        logger.info({ browser }, 'connected to WA');
        const init = proto.HandshakeMessage.encode(helloMsg).finish();
        const result = await awaitNextMessage(init);
        const handshake = proto.HandshakeMessage.decode(result);
        logger.trace({ hasServerHello: !!handshake.serverHello }, 'handshake recv from WA');
        const keyEnc = noise.processHandshake(handshake, creds.noiseKey);
        const pendingPairing = creds.pairingCode && !creds.account && !creds.signalIdentities?.length;
        let node;
        if (!creds.me || pendingPairing) {
            node = generateRegistrationNode(creds, config);
            logger.info('not logged in, attempting registration...');
        }
        else {
            node = generateLoginNode(creds.me.id, config);
            logger.info('logging in...');
        }
        const payloadEnc = noise.encrypt(proto.ClientPayload.encode(node).finish());
        await sendFrame(proto.HandshakeMessage.encode({
            clientFinish: {
                static: keyEnc,
                payload: payloadEnc
            }
        }).finish());
        await noise.finishInit();
        if (handshakeNoise === ownNoise)
            handshakeNoise = undefined;
    };
    const getAvailablePreKeysOnServer = async () => {
        const result = await query({
            tag: 'iq',
            attrs: {
                id: generateMessageTag(),
                xmlns: 'encrypt',
                type: 'get',
                to: S_WHATSAPP_NET
            },
            content: [{ tag: 'count', attrs: {} }]
        });
        const countChild = getBinaryNodeChild(result, 'count');
        return +countChild.attrs.value;
    };
    const currentConnection = () => (closed || destroying ? undefined : connectionGeneration);
    let preKeyCheckTimer;
    const checkPreKeysLater = () => {
        if (currentConnection() === undefined)
            return;
        const wait = getPreKeyUploadWait(creds) || MIN_PREKEY_UPLOAD_PAUSE_SECONDS;
        clearTimeout(preKeyCheckTimer);
        preKeyCheckTimer = setTimeout(() => {
            uploadPreKeysToServerIfRequired()
                .then(digestKeyBundle)
                .catch((err) => logger.warn({ err: describeError(err) }, 'failed to check the pre-keys again'));
        }, wait * 1000);
    };
    let preKeyUpload;
    const joinablePreKeyUpload = () => preKeyUpload?.connection === currentConnection() && !preKeyUpload?.timedOut ? preKeyUpload : undefined;
    const uploadPreKeys = async (count = INITIAL_PREKEY_COUNT) => {
        await (joinablePreKeyUpload()?.promise ?? startPreKeyUpload(count));
    };
    const startPreKeyUpload = async (count, isRepair = false) => {
        if (destroying)
            throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
        if (!creds.pendingPreKeyUpload) {
            ev.emit('creds.update', {
                pendingPreKeyUpload: {},
                firstUnuploadedPreKeyId: creds.nextPreKeyId
            });
        }
        const connection = currentConnection();
        const upload = { connection, promise: Promise.resolve(), timedOut: false };
        preKeyUpload = upload;
        const isCurrent = () => preKeyUpload === upload && connection !== undefined && connection === currentConnection();
        const assertCurrent = () => {
            if (!isCurrent()) {
                throw new Boom('connection changed or another pre-key upload started', {
                    statusCode: DisconnectReason.connectionClosed
                });
            }
        };
        const runOutside = captureContext();
        const reportCreds = (update) => runOutside(() => ev.emit('creds.update', update));
        const makeNode = (onTaken) => keys.transaction(preKeyAllocation({
            assertNeeded: assertCurrent,
            onTaken: () => {
                onTaken();
                reportCreds({ firstUnuploadedPreKeyId: creds.nextPreKeyId });
            }
        }, async () => {
            logger.debug({ requestedCount: count }, 'generating pre-keys with requested count');
            assertCurrent();
            if (isRepair) {
                const { nextPreKeyId, firstUnuploadedPreKeyId: first } = creds;
                const waiting = nextPreKeyId - first >= count ? await getPreKeys(keys, first, first + count) : {};
                assertCurrent();
                const firstUnuploadedPreKeyId = Object.keys(waiting).length === count ? first : nextPreKeyId;
                reportCreds(reserveRepairPreKeyIds({ ...creds, firstUnuploadedPreKeyId }, count));
            }
            const generated = await getNextPreKeysNode({ creds, keys }, count);
            assertCurrent();
            reportCreds(generated.allocUpdate);
            return generated;
        }), creds?.me?.id || 'upload-pre-keys');
        const makeAndSend = async () => {
            for (let retryCount = 0;; retryCount++) {
                assertCurrent();
                let isTaken = false;
                let prepared;
                try {
                    prepared = await makeNode(() => {
                        isTaken = true;
                    });
                }
                catch (err) {
                    if (!isTaken || retryCount >= 3 || upload.timedOut)
                        throw err;
                    continue;
                }
                if (!ws.isOpen) {
                    throw new Boom('socket closed mid-upload, deferring to reconnect', {
                        statusCode: DisconnectReason.connectionClosed
                    });
                }
                assertCurrent();
                logger.info({ count, retryCount }, 'uploading pre-keys');
                const { signedPreKey, firstUnuploadedPreKeyId, pendingPreKeyUpload } = creds;
                const isSentKeyCurrent = () => isCurrent() && creds.signedPreKey === signedPreKey;
                const sentAt = unixTimestampSeconds();
                const sentUpdate = {
                    firstUnuploadedPreKeyId: Math.max(firstUnuploadedPreKeyId, prepared.commitUpdate.firstUnuploadedPreKeyId),
                    pendingPreKeyUpload: { since: (pendingPreKeyUpload && pendingPreKeyUpload.since) || sentAt, sentAt }
                };
                ev.emit('creds.update', sentUpdate);
                try {
                    const uploadPending = query({
                        ...prepared.node,
                        content: prepared.node.content.map(child => child.tag === 'skey' ? xmppSignedPreKey(signedPreKey) : child)
                    });
                    prepared = undefined;
                    await uploadPending;
                    logger.info({ count }, 'uploaded pre-keys successfully');
                    if (preKeyUpload === upload) {
                        clearTimeout(preKeyCheckTimer);
                        ev.emit('creds.update', {
                            pendingPreKeyUpload: false,
                            ...(isRepair && isSentKeyCurrent() && { lastPreKeyRepairTimestamp: unixTimestampSeconds() })
                        });
                    }
                    return;
                }
                catch (uploadError) {
                    logger.error({ uploadError: uploadError.toString(), count }, 'Failed to upload pre-keys to server');
                    const code = uploadError.data;
                    if ((code !== 429 && code !== 503) || !isCurrent())
                        throw uploadError;
                    if (creds.firstUnuploadedPreKeyId === sentUpdate.firstUnuploadedPreKeyId) {
                        ev.emit('creds.update', {
                            firstUnuploadedPreKeyId,
                            pendingPreKeyUpload: pendingPreKeyUpload && { ...pendingPreKeyUpload }
                        });
                    }
                    if (retryCount >= 3 || upload.timedOut)
                        throw uploadError;
                    const backoffDelay = 1000 * Math.pow(2, retryCount);
                    logger.info(`Retrying pre-key upload in ${backoffDelay}ms`);
                    await new Promise(resolve => {
                        const finish = () => {
                            clearTimeout(timer);
                            pendingWaiterAborts.delete(finish);
                            resolve();
                        };
                        const timer = setTimeout(finish, backoffDelay);
                        pendingWaiterAborts.set(finish, true);
                    });
                    if (upload.timedOut || (isRepair && !isSentKeyCurrent()))
                        throw uploadError;
                }
            }
        };
        let uploadTimer;
        const work = makeAndSend()
            .catch((err) => {
            if (isCurrent())
                checkPreKeysLater();
            throw err;
        })
            .finally(() => {
            clearTimeout(uploadTimer);
            if (preKeyUpload === upload)
                preKeyUpload = undefined;
        });
        const timeout = new Promise((_, reject) => {
            uploadTimer = setTimeout(() => {
                upload.timedOut = true;
                reject(new Boom('Pre-key upload timeout', { statusCode: 408 }));
            }, UPLOAD_TIMEOUT);
        });
        upload.promise = Promise.race([work, timeout]);
        await upload.promise;
    };
    const repairPreKeys = async (isStillNeeded) => {
        for (let running; (running = joinablePreKeyUpload());)
            await running.promise.catch(() => { });
        if (!isStillNeeded())
            return;
        if (getPreKeyUploadWait(creds))
            checkPreKeysLater();
        else
            await startPreKeyUpload(INITIAL_PREKEY_COUNT, true);
    };
    const digestKeyBundle = makePreKeyDigestCheck({
        creds,
        saveCreds: update => ev.emit('creds.update', update),
        keys,
        logger,
        query,
        repairPreKeys,
        getConnection: currentConnection
    });
    const verifyCurrentPreKeyExists = async () => {
        const currentPreKeyId = creds.nextPreKeyId - 1;
        if (currentPreKeyId <= 0) {
            return { exists: false, currentPreKeyId: 0 };
        }
        const preKeys = await keys.get('pre-key', [currentPreKeyId.toString()]);
        const exists = !!preKeys[currentPreKeyId.toString()];
        return { exists, currentPreKeyId };
    };
    const uploadPreKeysToServerIfRequired = async () => {
        const generation = connectionGeneration;
        if (getPreKeyUploadWait(creds))
            checkPreKeysLater();
        try {
            const firstUpload = creds.account &&
                newlyPairedDevices.delete(creds.account) &&
                creds.nextPreKeyId === 1 &&
                creds.firstUnuploadedPreKeyId === 1 &&
                creds.pendingPreKeyUpload === undefined;
            const preKeyCount = firstUpload ? 0 : await getAvailablePreKeysOnServer();
            const lowServerCount = preKeyCount <= MIN_PREKEY_COUNT;
            const isUploadMissing = creds.pendingPreKeyUpload && preKeyCount < INITIAL_PREKEY_COUNT / 2;
            if (!lowServerCount && !isUploadMissing) {
                const { exists, currentPreKeyId } = await verifyCurrentPreKeyExists();
                if (exists || currentPreKeyId === 0) {
                    logger.info({ preKeyCount, currentPreKeyId }, 'pre-key validation passed');
                    return;
                }
                logger.info({ currentPreKeyId }, 'current pre-key missing from storage');
            }
            if (generation !== connectionGeneration)
                return;
            if (getPreKeyUploadWait(creds)) {
                logger.info({ preKeyCount }, 'the last pre-key upload got no confirmation, waiting before the next one');
                return;
            }
            logger.info({ preKeyCount }, 'uploading pre-keys after login check');
            await uploadPreKeys(INITIAL_PREKEY_COUNT);
        }
        catch (error) {
            logger.error({ error: describeError(error) }, 'Failed to check/upload pre-keys during initialization');
        }
    };
    const logListenerError = (err, event) => {
        logger.error({ err: describeError(err), event: String(event) }, 'error in handling received frame');
    };
    ws.onListenerError = logListenerError;
    const emitFrameEvent = (event, frame) => {
        try {
            return ws.emit(event, frame);
        }
        catch (err) {
            logListenerError(err, event);
            return true;
        }
    };
    const handleFrame = (frame) => {
        lastDateRecv = Date.now();
        if (!(frame instanceof Uint8Array)) {
            noteOfflineStanza(frame);
        }
        let anyTriggered = false;
        anyTriggered = emitFrameEvent('frame', frame);
        if (!(frame instanceof Uint8Array)) {
            const msgId = frame.attrs.id;
            if (logger.level === 'trace') {
                logger.trace({ xml: binaryNodeToString(frame), msg: 'recv xml' });
            }
            anyTriggered = emitFrameEvent(`${DEF_TAG_PREFIX}${msgId}`, frame) || anyTriggered;
            const l0 = frame.tag;
            const l1 = frame.attrs || {};
            const l2 = Array.isArray(frame.content) ? frame.content[0]?.tag : '';
            let watched = ws.emit === ownEmit ? getWatchedAttributes(l0) : undefined;
            for (const key of watched?.size === 0 ? [] : Object.keys(l1)) {
                if (watched && !watched.has(key) && !key.includes(':') && !key.includes(','))
                    continue;
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]},${l2}`, frame) || anyTriggered;
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]}`, frame) || anyTriggered;
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}`, frame) || anyTriggered;
                if (ws.emit !== ownEmit || isEveryNameWatched)
                    watched = undefined;
            }
            if (!watched || watched.has('')) {
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},,${l2}`, frame) || anyTriggered;
            }
            anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0}`, frame) || anyTriggered;
            if (!anyTriggered && logger.level === 'debug') {
                logger.debug({ unhandled: true, msgId, fromMe: false, frame }, 'communication recv');
            }
        }
    };
    const onMessageReceived = async (data) => {
        arrivals++;
        const generation = connectionGeneration;
        try {
            await noise.decodeFrame(data, frame => {
                try {
                    handleFrame(frame);
                }
                catch (err) {
                    logger.error({ err, tag: frame instanceof Uint8Array ? undefined : frame.tag }, 'error in handling received frame');
                }
            });
        }
        catch (err) {
            logger.error({ err }, 'error in decoding frame');
            if (generation === connectionGeneration)
                void onConnectionEnd(err, 'transport');
        }
    };
    const releaseBufferedEvents = () => {
        didStartBuffer = false;
        try {
            ev.flush();
        }
        catch (err) {
            logger.error({ err }, 'error in releasing buffered events');
        }
    };
    const settleConnect = (error) => {
        const pending = pendingConnect;
        pendingConnect = undefined;
        if (!pending)
            return;
        if (error)
            pending.reject(error);
        else
            pending.resolve();
    };
    const startConnection = () => {
        if (!closed && status !== 'idle') {
            return;
        }
        if (status !== 'idle') {
            ;
            ({ publicKey: ephemeralPublicKey, handler: noise } = makeConnectionNoise());
        }
        closed = false;
        reportedOfflineEnd = false;
        status = 'connecting';
        lastDateRecv = undefined;
        openedAt = undefined;
        const generation = ++connectionGeneration;
        mediaHost = DEF_MEDIA_HOST;
        const openTransport = () => {
            ws.connect();
            process.nextTick(() => {
                if (closed || generation !== connectionGeneration)
                    return;
                if (creds.me?.id) {
                    ev.buffer();
                    didStartBuffer = true;
                }
                try {
                    ev.emit('connection.update', { connection: 'connecting', receivedPendingNotifications: false, qr: undefined });
                }
                catch (error) {
                    logger.error({ error: describeError(error) }, 'a listener failed on connecting update');
                }
            });
        };
        cancelDeliveryWait = waitForDelivery(creds, ev, () => {
            cancelDeliveryWait = undefined;
            if (currentConnection() !== generation)
                return;
            try {
                openTransport();
            }
            catch (err) {
                void onConnectionEnd(err, 'transport');
            }
        });
        if (!cancelDeliveryWait)
            openTransport();
    };
    const closeConnection = async (error, initiatedBy) => {
        if (closed) {
            logger.trace({ trace: error?.stack }, 'connection already closed');
            return false;
        }
        const closingNoise = noise;
        closed = true;
        cancelDeliveryWait?.();
        cancelDeliveryWait = undefined;
        status = 'closing';
        logger.info({ trace: error?.stack, initiatedBy }, error ? 'connection errored' : 'connection closed');
        let finishClosing;
        closingPromise = new Promise(resolve => (finishClosing = resolve));
        try {
            connectionGeneration += 1;
            stopKeepAlive();
            clearTimeout(qrTimer);
            clearTimeout(preKeyCheckTimer);
            refreshPairingQR = undefined;
            stopOfflineCatchUp();
            abortPendingWaiters(pendingWaiterAborts, error);
            try {
                await ws.close();
            }
            catch { }
            await drainNoiseFrames(closingNoise);
            const run = (handlerRun = {});
            await runHandlers(connectionEndHandlers, error, logger, call => {
                run.current = {};
                return sharedTxStorage.run(new Map(sharedTxStorage.getStore()).set(endHandlerKey, run.current), call);
            });
            handlerRun = undefined;
            const pending = destroying && receiverFor(creds, ev)?.finish();
            if (pending)
                await pending;
            releaseBufferedEvents();
            const writable = ws.isOpen;
            if (!destroying && !writable)
                await releaseNoiseSession(closingNoise);
            status = 'closed';
            reportClose(ev, logger, error, initiatedBy);
            if (!destroying && writable)
                await releaseNoiseSession(closingNoise);
        }
        finally {
            closingPromise = undefined;
            finishClosing();
        }
        return true;
    };
    const afterConnectionEnded = (error, initiatedBy, openForMs) => {
        if (!closed || destroying) {
            return;
        }
        const statusCode = error?.output?.statusCode;
        let delay = false;
        if (!stopReconnecting && reconnectPolicy) {
            try {
                delay = reconnectPolicy({
                    error,
                    statusCode,
                    initiatedBy,
                    attempt: reconnectAttempt + 1,
                    isLoggedIn: !!authState.creds.me?.id,
                    openForMs
                });
            }
            catch (err) {
                logger.error({ err }, 'reconnect policy threw; not reconnecting');
            }
        }
        if (!closed)
            return;
        if (delay === false || stopReconnecting || status === 'destroyed') {
            reconnectAttempt = 0;
            settleConnect(error ?? new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed }));
            return;
        }
        reconnectAttempt += 1;
        status = 'reconnecting';
        logger.info({ attempt: reconnectAttempt, delayMs: delay, statusCode }, 'reconnecting');
        reconnectTimer = setTimeout(() => {
            reconnectTimer = undefined;
            if (status === 'reconnecting' && !stopReconnecting) {
                startConnection();
            }
        }, delay);
    };
    const onConnectionEnd = async (error, initiatedBy) => {
        if (autoConnect) {
            return end(error);
        }
        const openForMs = openedAt === undefined ? undefined : performance.now() - openedAt;
        if (await closeConnection(error, initiatedBy)) {
            afterConnectionEnded(error, initiatedBy, openForMs);
        }
    };
    const cancelReconnect = () => {
        stopReconnecting = true;
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = undefined;
        }
        if (status === 'reconnecting') {
            status = 'closed';
        }
    };
    const connect = async () => {
        if (destroying) {
            throw new Boom('The socket was destroyed', { statusCode: DisconnectReason.connectionClosed });
        }
        stopReconnecting = false;
        if (status === 'open') {
            return;
        }
        if (!pendingConnect) {
            let resolve;
            let reject;
            const promise = new Promise((res, rej) => {
                resolve = res;
                reject = rej;
            });
            pendingConnect = { promise, resolve, reject };
        }
        const { promise } = pendingConnect;
        if (status === 'connecting') {
            return promise;
        }
        if (closingPromise) {
            await closingPromise;
            if (destroying || stopReconnecting)
                return promise;
        }
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = undefined;
        }
        reconnectAttempt = 0;
        startConnection();
        return promise;
    };
    const disconnect = async (error) => {
        cancelReconnect();
        if (destroying) {
            return;
        }
        const reason = error ?? new Boom('Disconnected', { statusCode: DisconnectReason.connectionClosed });
        abortPendingWaiters(pendingWaiterAborts, reason);
        const didClose = await closeConnection(reason, 'local');
        if (!didClose && closingPromise)
            await closingPromise;
        settleConnect(reason);
        if (didClose)
            await handlerClose;
    };
    const destroy = async (error) => {
        if (destroying)
            return receiverFor(creds, ev)?.saving;
        destroying = true;
        receiverFor(creds, ev)?.beginDestroy(releaseBufferedEvents);
        cancelReconnect();
        const reason = error ?? new Boom('Socket destroyed', { statusCode: DisconnectReason.connectionClosed });
        abortPendingWaiters(pendingWaiterAborts, reason);
        if (!(await closeConnection(reason, 'local')) && closingPromise) {
            await closingPromise;
        }
        const pending = receiverFor(creds, ev)?.finish();
        if (pending)
            await pending;
        status = 'destroyed';
        settleConnect(reason);
        ws.removeAllListeners('close');
        ws.removeAllListeners('open');
        ws.removeAllListeners('message');
        signalRepository.close?.();
        await runHandlers(socketEndHandlers, reason, logger);
        socketEndHandlers.length = 0;
        connectionEndHandlers.length = 0;
        await releaseNoiseSession(noise);
        ev.removeAllListeners('connection.update');
        ev.destroy();
    };
    const end = async (error) => {
        if (destroying) {
            logger.trace({ trace: error?.stack }, 'connection already closed');
            return receiverFor(creds, ev)?.saving;
        }
        destroying = true;
        receiverFor(creds, ev)?.beginDestroy(releaseBufferedEvents);
        if (closingPromise) {
            await closingPromise;
        }
        const hadConnection = !closed;
        closed = true;
        cancelDeliveryWait?.();
        cancelDeliveryWait = undefined;
        cancelReconnect();
        status = 'closing';
        logger.info({ trace: error?.stack }, error ? 'connection errored' : 'connection closed');
        connectionGeneration += 1;
        stopKeepAlive();
        clearTimeout(qrTimer);
        clearTimeout(preKeyCheckTimer);
        refreshPairingQR = undefined;
        stopOfflineCatchUp();
        abortPendingWaiters(pendingWaiterAborts, error);
        ws.removeAllListeners('close');
        ws.removeAllListeners('open');
        ws.removeAllListeners('message');
        signalRepository.close?.();
        if (!ws.isClosed && !ws.isClosing) {
            try {
                await ws.close();
            }
            catch { }
        }
        if (hadConnection) {
            await drainNoiseFrames(noise);
            await runHandlers(connectionEndHandlers, error, logger);
        }
        const pending = receiverFor(creds, ev)?.finish();
        if (pending)
            await pending;
        await runHandlers(socketEndHandlers, error, logger);
        socketEndHandlers.length = 0;
        connectionEndHandlers.length = 0;
        releaseBufferedEvents();
        const writable = ws.isOpen;
        if (!writable)
            await releaseNoiseSession(noise);
        status = 'destroyed';
        settleConnect(error ?? new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed }));
        if (hadConnection)
            reportClose(ev, logger, error);
        if (writable)
            await releaseNoiseSession(noise);
        ev.removeAllListeners('connection.update');
        ev.destroy();
    };
    const callableFromHandler = (close) => (error) => {
        const closing = close(error);
        const handler = sharedTxStorage.getStore()?.get(endHandlerKey);
        if (!handler)
            return closing;
        const closed = closing.catch(err => onUnexpectedError(err, 'closing from a connection end handler'));
        if (handlerRun) {
            const earlier = handlerClose;
            handlerClose = closed.then(() => earlier);
        }
        if (handler === handlerRun?.current)
            return Promise.resolve(receiverFor(creds, ev)?.saving);
        return new Promise(resolve => {
            const timer = setTimeout(resolve, LATE_CALL_WAIT_MS);
            void closed.then(() => {
                clearTimeout(timer);
                resolve();
            });
        });
    };
    const waitForSocketOpen = async () => {
        if (ws.isOpen) {
            return;
        }
        if ((ws.isClosed || ws.isClosing) && !cancelDeliveryWait) {
            throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
        }
        let onOpen;
        let onClose;
        let onAbort;
        await new Promise((resolve, reject) => {
            onOpen = () => resolve(undefined);
            onClose = mapWebSocketError(reject);
            onAbort = err => reject(err ||
                new Boom('Connection Closed', {
                    statusCode: DisconnectReason.connectionClosed
                }));
            pendingWaiterAborts.set(onAbort, true);
            ws.on('open', onOpen);
            ws.on('close', onClose);
            ws.on('error', onClose);
        }).finally(() => {
            pendingWaiterAborts.delete(onAbort);
            ws.off('open', onOpen);
            ws.off('close', onClose);
            ws.off('error', onClose);
        });
    };
    const stopKeepAlive = () => {
        keepAliveGeneration += 1;
        clearInterval(keepAliveReq);
        stopWatchingPauses?.();
        stopWatchingPauses = undefined;
    };
    const endLostConnection = () => void onConnectionEnd(new Boom('Connection was lost', { statusCode: DisconnectReason.connectionLost }), 'transport');
    const sendPing = (timeoutMs, signal) => {
        const id = generateMessageTag();
        const answer = waitForMessageInternal(id, timeoutMs, signal);
        const send = async () => sendNode({
            tag: 'iq',
            attrs: { id, to: S_WHATSAPP_NET, type: 'get', xmlns: 'w:p' },
            content: [{ tag: 'ping', attrs: {} }]
        });
        return { answer, written: send() };
    };
    const isTimeout = (err) => err instanceof Boom && err.output.statusCode === DisconnectReason.timedOut;
    const checkAfterPause = () => {
        clearInterval(keepAliveReq);
        const generation = ++keepAliveGeneration;
        const isCurrent = () => generation === keepAliveGeneration && !closed;
        keepAliveReq = setTimeout(() => {
            const arrivalsBefore = arrivals;
            let seconds = 0;
            const isLost = () => {
                const isSilent = arrivals === arrivalsBefore;
                return seconds >= SILENT_SECONDS_AFTER_PAUSE + (isSilent ? 0 : keepAliveIntervalMs / 1000);
            };
            keepAliveReq = setInterval(() => {
                seconds++;
                if (!isLost())
                    return;
                setImmediate(() => setTimeout(() => {
                    if (isCurrent() && isLost())
                        endLostConnection();
                }, 1));
            }, 1000);
            const { answer, written } = sendPing(0);
            answer.then(() => {
                if (isCurrent())
                    startKeepAliveRequest();
            }, () => { });
            written.catch(err => {
                if (!isTimeout(err) && isCurrent())
                    endLostConnection();
            });
        }, Math.random() * 1000);
    };
    const startKeepAliveRequest = () => {
        clearInterval(keepAliveReq);
        const generation = ++keepAliveGeneration;
        stopWatchingPauses ?? (stopWatchingPauses = watchPauses());
        keepAliveReq = setInterval(() => {
            if (!lastDateRecv) {
                lastDateRecv = Date.now();
            }
            const diff = Date.now() - lastDateRecv;
            if (diff > keepAliveIntervalMs + 5000) {
                if (hasPausedSince(lastDateRecv))
                    checkAfterPause();
                else
                    endLostConnection();
            }
            else if (ws.isOpen) {
                const sentAt = Date.now();
                const controller = new AbortController();
                const { answer, written } = sendPing(keepAliveIntervalMs + 5000, controller.signal);
                Promise.all([answer, written]).catch(err => {
                    controller.abort();
                    if (generation !== keepAliveGeneration || closed)
                        return;
                    if (isTimeout(err) && hasPausedSince(sentAt))
                        return checkAfterPause();
                    logger.error({ trace: err.stack }, 'error in sending keep alive');
                    endLostConnection();
                });
            }
            else {
                logger.warn('keep alive called when WS not open');
            }
        }, keepAliveIntervalMs);
    };
    const atMost = (ms) => Math.min(defaultQueryTimeoutMs || Infinity, ms);
    const sendPassiveIq = (tag) => query({
        tag: 'iq',
        attrs: {
            to: S_WHATSAPP_NET,
            xmlns: 'passive',
            type: 'set'
        },
        content: [{ tag, attrs: {} }]
    }, atMost(LOGIN_STEP_TIMEOUT_MS));
    const logout = async (msg) => {
        const jid = authState.creds.me?.id;
        if (jid) {
            await sendNode({
                tag: 'iq',
                attrs: {
                    to: S_WHATSAPP_NET,
                    type: 'set',
                    id: generateMessageTag(),
                    xmlns: 'md'
                },
                content: [
                    {
                        tag: 'remove-companion-device',
                        attrs: {
                            jid,
                            reason: 'user_initiated'
                        }
                    }
                ]
            });
        }
        void onConnectionEnd(new Boom(msg || 'Intentional Logout', { statusCode: DisconnectReason.loggedOut }), 'local');
    };
    const requestPairingCode = async (phoneNumber, customPairingCode) => {
        const pairingCode = customPairingCode ?? 'BUGLEYSS';
        if (pairingCode.length !== 8) {
            throw new Error('Custom pairing code must be exactly 8 chars');
        }
        const previous = { me: authState.creds.me, pairingCode: authState.creds.pairingCode };
        const me = {
            id: jidEncode(phoneNumber, 's.whatsapp.net'),
            name: '~'
        };
        authState.creds.pairingCode = pairingCode;
        authState.creds.me = me;
        ev.emit('creds.update', authState.creds);
        try {
            await sendCompanionHello(me.id, pairingCode);
        }
        catch (error) {
            if (authState.creds.pairingCode === pairingCode && authState.creds.me === me) {
                authState.creds.pairingCode = previous.pairingCode;
                authState.creds.me = previous.me;
                ev.emit('creds.update', authState.creds);
            }
            throw error;
        }
        return pairingCode;
    };
    const sendCompanionHello = async (jid, pairingCode) => {
        const platform = getPairingCodePlatform(browser);
        return query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'set',
                id: generateMessageTag(),
                xmlns: 'md'
            },
            content: [
                {
                    tag: 'link_code_companion_reg',
                    attrs: {
                        jid,
                        stage: 'companion_hello',
                        should_show_push_notification: 'true'
                    },
                    content: [
                        {
                            tag: 'link_code_pairing_wrapped_companion_ephemeral_pub',
                            attrs: {},
                            content: await generatePairingKey(pairingCode)
                        },
                        {
                            tag: 'companion_server_auth_key_pub',
                            attrs: {},
                            content: authState.creds.noiseKey.public
                        },
                        {
                            tag: 'companion_platform_id',
                            attrs: {},
                            content: platform.id
                        },
                        {
                            tag: 'companion_platform_display',
                            attrs: {},
                            content: platform.display
                        },
                        {
                            tag: 'link_code_pairing_nonce',
                            attrs: {},
                            content: Buffer.alloc(1)
                        }
                    ]
                }
            ]
        });
    };
    async function generatePairingKey(pairingCode) {
        const salt = randomBytes(32);
        const randomIv = randomBytes(16);
        const key = await derivePairingCodeKey(pairingCode, salt);
        const ciphered = aesEncryptCTR(authState.creds.pairingEphemeralKeyPair.public, key, randomIv);
        return Buffer.concat([salt, randomIv, ciphered]);
    }
    const sendWAMBuffer = (wamBuffer) => {
        return query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                id: generateMessageTag(),
                xmlns: 'w:stats'
            },
            content: [
                {
                    tag: 'add',
                    attrs: { t: Math.round(Date.now() / 1000) + '' },
                    content: wamBuffer
                }
            ]
        });
    };
    ws.on('message', onMessageReceived);
    ws.on('open', async () => {
        const generation = connectionGeneration;
        try {
            await validateConnection();
            if (generation === connectionGeneration && !closed)
                startKeepAliveRequest();
        }
        catch (err) {
            logger.error({ err }, 'error in validating connection');
            if (generation === connectionGeneration && !closed) {
                void onConnectionEnd(err, 'transport');
            }
        }
    });
    ws.on('error', mapWebSocketError(err => void onConnectionEnd(err, 'transport')));
    ws.on('close', () => void onConnectionEnd(new Boom('Connection Terminated', { statusCode: DisconnectReason.connectionClosed }), 'transport'));
    ws.on('CB:xmlstreamend', () => void onConnectionEnd(new Boom('Connection Terminated by Server', { statusCode: DisconnectReason.connectionClosed }), 'server'));
    ws.on('CB:iq,xmlns:urn:xmpp:ping', async (stanza) => {
        if (stanza.attrs.type !== 'get') {
            return;
        }
        await sendNode({
            tag: 'iq',
            attrs: {
                to: stanza.attrs.from || S_WHATSAPP_NET,
                type: 'result',
                id: stanza.attrs.id || generateMessageTag()
            }
        }).catch(err => {
            logger.warn({ err, id: stanza.attrs.id }, 'failed to reply to server ping');
        });
    });
    ws.on('CB:iq,type:set,pair-device', async (stanza) => {
        const generation = currentConnection();
        const isSameConnection = () => generation === undefined ? !destroying && currentConnection() === undefined : currentConnection() === generation;
        const iq = {
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'result',
                id: stanza.attrs.id
            }
        };
        await sendNode(iq);
        if (!isSameConnection())
            return;
        const pairDeviceNode = getBinaryNodeChild(stanza, 'pair-device');
        const refNodes = getBinaryNodeChildren(pairDeviceNode, 'ref');
        const noiseKeyB64 = Buffer.from(creds.noiseKey.public).toString('base64');
        const identityKeyB64 = Buffer.from(creds.signedIdentityKey.public).toString('base64');
        let currentRef;
        const renderQR = (ref) => {
            const qr = buildPairingQRData(ref, noiseKeyB64, identityKeyB64, creds.advSecretKey, browser);
            try {
                ev.emit('connection.update', { qr });
            }
            catch (error) {
                logger.error({ error: describeError(error) }, 'a listener failed on QR update');
            }
        };
        refreshPairingQR = () => {
            if (currentRef && ws.isOpen && isSameConnection()) {
                renderQR(currentRef);
            }
        };
        let qrMs = qrTimeout || 60000;
        const genPairQR = () => {
            if (!ws.isOpen || !isSameConnection()) {
                return;
            }
            const refNode = refNodes.shift();
            if (!refNode) {
                void onConnectionEnd(new Boom('QR refs attempts ended', { statusCode: DisconnectReason.timedOut }), 'local');
                return;
            }
            currentRef = refNode.content.toString('utf-8');
            qrTimer = setTimeout(genPairQR, qrMs);
            qrMs = qrTimeout || 20000;
            renderQR(currentRef);
        };
        genPairQR();
    });
    ws.on('CB:notification,type:companion_reg_refresh', (node) => {
        if (!getBinaryNodeChild(node, 'companion_reg_refresh') && !getBinaryNodeChild(node, 'pair-device-rotate-qr')) {
            logger.warn({ id: node.attrs.id, type: node.attrs.type }, 'companion_reg_refresh without an expected child, ignoring');
            return;
        }
        if (creds.me) {
            logger.debug('ignoring companion_reg_refresh: pairing already completed or in progress');
            return;
        }
        creds.advSecretKey = randomBytes(32).toString('base64');
        ev.emit('creds.update', { advSecretKey: creds.advSecretKey });
        logger.info('rotated adv secret on companion_reg_refresh');
        refreshPairingQR?.();
    });
    ws.on('CB:iq,,pair-success', async (stanza) => {
        logger.debug('pair success recv');
        try {
            updateServerTimeOffset(stanza);
            const { reply, creds: updatedCreds } = configureSuccessfulPairing(stanza, creds);
            logger.info({ platform: updatedCreds.platform }, 'pairing configured successfully, expect to restart the connection...');
            if (updatedCreds.account)
                newlyPairedDevices.add(updatedCreds.account);
            ev.emit('creds.update', updatedCreds);
            ev.emit('connection.update', { isNewLogin: true, qr: undefined });
            await sendNode(reply);
            void sendUnifiedSession();
        }
        catch (error) {
            logger.info({ trace: error.stack }, 'error in pairing');
            void onConnectionEnd(error, 'local');
        }
    });
    ws.on('CB:success', async (node) => {
        const generation = connectionGeneration;
        const onLoginStepFailed = (err) => logger.warn({ err }, 'failed to send initial passive iq');
        let activeSettled = Promise.resolve();
        try {
            updateServerTimeOffset(node);
            void fetchMediaConn(false, atMost(LOGIN_MEDIA_CONN_TIMEOUT_MS)).catch((err) => logger.warn({ err }, 'failed to pre-fetch media_conn after login'));
            await promiseTimeout(LOGIN_STEP_TIMEOUT_MS, (resolve, reject) => {
                uploadPreKeysToServerIfRequired().then(resolve, reject);
            }).catch((err) => logger.warn({ err }, 'pre-key check is still running, opening without it'));
            if (generation !== connectionGeneration)
                return;
            activeSettled = sendPassiveIq('active').catch(onLoginStepFailed);
        }
        catch (err) {
            onLoginStepFailed(err);
        }
        logger.info('opened connection to WA');
        clearTimeout(qrTimer);
        if (destroying || closed || generation !== connectionGeneration) {
            return;
        }
        openedAt = performance.now();
        if (node.attrs.lid !== authState.creds.me?.lid) {
            try {
                ev.emit('creds.update', { me: { ...authState.creds.me, lid: node.attrs.lid } });
            }
            catch (error) {
                logger.error({ error: describeError(error) }, 'a listener failed on creds update during login');
            }
        }
        if (currentConnection() !== generation)
            return;
        status = 'open';
        void activeSettled.then(() => {
            if (currentConnection() === generation)
                reconnectAttempt = 0;
        });
        void sendUnifiedSession();
        try {
            ev.emit('connection.update', { connection: 'open' });
        }
        catch (error) {
            logger.error({ error: describeError(error) }, 'a listener failed on open update');
        }
        if (currentConnection() !== generation)
            return;
        settleConnect();
        digestKeyBundle().catch(e => {
            logger.warn({ e: describeError(e) }, 'failed to run digest after login');
        });
        if (node.attrs.lid && authState.creds.me?.id) {
            const myLID = node.attrs.lid;
            process.nextTick(async () => {
                if (currentConnection() !== generation)
                    return;
                try {
                    const myPN = authState.creds.me.id;
                    await signalRepository.lidMapping.storeLIDPNMappings([{ lid: myLID, pn: myPN }]);
                    if (currentConnection() !== generation)
                        return;
                    await signalRepository.migrateSession(myPN, myLID);
                    logger.info('Own LID session created successfully');
                }
                catch (error) {
                    logger.error({ error: describeError(error) }, 'Failed to create own LID session');
                }
            });
        }
    });
    ws.on('CB:stream:error', (node) => {
        const [reasonNode] = getAllBinaryNodeChildren(node);
        const { reason, statusCode } = getErrorCodeFromStreamError(node);
        logger.error({ reason, code: node.attrs.code ?? reasonNode?.attrs.code, type: reasonNode?.attrs.type, statusCode }, 'stream errored out');
        void onConnectionEnd(new Boom(`Stream Errored (${reason})`, { statusCode, data: reasonNode || node }), 'server');
    });
    ws.on('CB:failure', (node) => {
        const reason = +(node.attrs.reason || 500);
        try {
            ev.emit('connection.update', { loginFailure: parseLoginFailure(node) });
        }
        finally {
            void onConnectionEnd(new Boom('Connection Failure', { statusCode: reason, data: node.attrs }), 'server');
        }
    });
    ws.on('CB:ib,,downgrade_webclient', () => {
        void onConnectionEnd(new Boom('Multi-device beta not joined', { statusCode: DisconnectReason.multideviceMismatch }), 'server');
    });
    const requestOfflineBatch = async () => {
        offlineStanzasSinceRequest = 0;
        try {
            await sendNode({
                tag: 'ib',
                attrs: {},
                content: [{ tag: 'offline_batch', attrs: { count: OFFLINE_BATCH_SIZE.toString() } }]
            });
        }
        catch (error) {
            logger.warn({ error }, 'failed to request offline batch');
            if (offlineCatchUpActive && !closed && ws.isOpen) {
                clearTimeout(offlineBatchTimer);
                offlineBatchTimer = setTimeout(() => {
                    offlineBatchTimer = undefined;
                    if (offlineCatchUpActive && !closed) {
                        void requestOfflineBatch();
                    }
                }, OFFLINE_BATCH_DEBOUNCE_MS);
            }
        }
    };
    const stopOfflineCatchUp = () => {
        offlineCatchUpActive = false;
        offlineStanzasSinceRequest = 0;
        clearTimeout(offlineBatchTimer);
        offlineBatchTimer = undefined;
    };
    const noteOfflineStanza = (frame) => {
        if (!offlineCatchUpActive || frame.attrs?.offline === undefined) {
            return;
        }
        offlineStanzasSinceRequest += 1;
        clearTimeout(offlineBatchTimer);
        offlineBatchTimer = setTimeout(() => {
            offlineBatchTimer = undefined;
            if (closed || !offlineCatchUpActive || !offlineStanzasSinceRequest) {
                return;
            }
            logger.debug({ received: offlineStanzasSinceRequest }, 'requesting next offline batch');
            void requestOfflineBatch();
        }, OFFLINE_BATCH_DEBOUNCE_MS);
    };
    ws.on('CB:ib,,offline_preview', async (node) => {
        logger.info({ attrs: getBinaryNodeChild(node, 'offline_preview')?.attrs }, 'offline preview received');
        stopOfflineCatchUp();
        offlineCatchUpActive = true;
        await requestOfflineBatch();
    });
    ws.on('CB:ib,,edge_routing', (node) => {
        const edgeRoutingNode = getBinaryNodeChild(node, 'edge_routing');
        const routingInfo = getBinaryNodeChild(edgeRoutingNode, 'routing_info');
        if (routingInfo?.content) {
            authState.creds.routingInfo = Buffer.from(routingInfo?.content);
            ev.emit('creds.update', authState.creds);
        }
    });
    let didStartBuffer = false;
    let reportedOfflineEnd = false;
    if (autoConnect) {
        startConnection();
    }
    ws.on('CB:ib,,offline', (node) => {
        stopOfflineCatchUp();
        const child = getBinaryNodeChild(node, 'offline');
        const offlineNotifs = +(child?.attrs.count || 0);
        logger.info(`handled ${offlineNotifs} offline messages/notifications`);
        if (didStartBuffer) {
            didStartBuffer = false;
            flushEvents(ev, logger);
            logger.trace('flushed events for initial buffer');
        }
        if (closed || reportedOfflineEnd)
            return;
        reportedOfflineEnd = true;
        const generation = connectionGeneration;
        const report = () => {
            if (closed || generation !== connectionGeneration)
                return;
            ev.emit('connection.update', { receivedPendingNotifications: true });
        };
        if (!creds.accountSyncCounter || !ws.emit('offline-end', report))
            report();
    });
    let isOnline = markOnlineOnConnect;
    ev.on('connection.update', update => {
        isOnline = update.isOnline ?? isOnline;
    });
    ev.on('creds.update', update => {
        const name = update.me?.name;
        if (name && creds.me?.name !== name) {
            logger.debug('updated pushName');
            sendNode({
                tag: 'presence',
                attrs: { type: isOnline ? 'available' : 'unavailable', name: name.replace(/@/g, '') }
            }).catch(err => {
                logger.warn({ trace: err.stack }, 'error in sending presence update on name change');
            });
        }
        const { accountSettings } = creds;
        Object.assign(creds, update);
        if (update.accountSettings)
            creds.accountSettings = { ...accountSettings, ...update.accountSettings };
    });
    const updateServerTimeOffset = ({ attrs }) => {
        const tValue = attrs?.t;
        if (!tValue) {
            return;
        }
        const parsed = Number(tValue);
        if (Number.isNaN(parsed) || parsed <= 0) {
            return;
        }
        const localMs = Date.now();
        serverTimeOffsetMs = parsed * 1000 - localMs;
        logger.debug({ offset: serverTimeOffsetMs }, 'calculated server time offset');
    };
    const getUnifiedSessionId = () => {
        const offsetMs = 3 * TimeMs.Day;
        const now = Date.now() + serverTimeOffsetMs;
        const id = (now + offsetMs) % TimeMs.Week;
        return id.toString();
    };
    const sendUnifiedSession = async () => {
        if (!ws.isOpen) {
            return;
        }
        const node = {
            tag: 'ib',
            attrs: {},
            content: [
                {
                    tag: 'unified_session',
                    attrs: {
                        id: getUnifiedSessionId()
                    }
                }
            ]
        };
        try {
            await sendNode(node);
        }
        catch (error) {
            logger.debug({ error }, 'failed to send unified_session telemetry');
        }
    };
    const registerSocketEndHandler = (handler) => {
        socketEndHandlers.push(handler);
    };
    const registerConnectionEndHandler = (handler) => {
        connectionEndHandlers.push(handler);
    };
    const fetchAccountReachoutTimelock = async () => {
        const queryResult = await executeWMexQuery({}, QueryIds.REACHOUT_TIMELOCK, XWAPaths.xwa2_fetch_account_reachout_timelock, query, generateMessageTag);
        const result = {
            isActive: !!queryResult?.is_active,
            timeEnforcementEnds: queryResult?.time_enforcement_ends && queryResult?.time_enforcement_ends !== '0'
                ? new Date(parseInt(queryResult.time_enforcement_ends, 10) * 1000)
                : undefined,
            enforcementType: queryResult?.enforcement_type ?? ReachoutTimelockEnforcementType.DEFAULT
        };
        if (queryResult) {
            ev.emit('connection.update', { reachoutTimeLock: result });
        }
        return result;
    };
    const fetchNewChatMessageCap = async () => {
        return executeWMexQuery({ input: { type: 'INDIVIDUAL_NEW_CHAT_MSG' } }, QueryIds.MESSAGE_CAPPING_INFO, XWAPaths.xwa2_message_capping_info, query, generateMessageTag);
    };
    const fetchNewChatThreadCap = async () => {
        const cap = await executeWMexQuery({ input: { type: 'INDIVIDUAL_NEW_CHAT_THREAD' } }, QueryIds.THREAD_CAPPING_INFO, XWAPaths.xwa2_message_capping_info, query, generateMessageTag);
        if (!cap)
            throw new Boom('WhatsApp gave no limit of new chats', { statusCode: 502 });
        return Object.fromEntries(Object.entries(cap).filter(([, value]) => value !== null));
    };
    const waitForConnectionUpdate = (check, timeoutMs) => {
        let onAbort;
        let onUpdate;
        const waiting = promiseTimeout(timeoutMs, (resolve, reject) => {
            onAbort = reason => reject(reason ?? new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed }));
            if (destroying)
                return onAbort();
            onUpdate = async (update) => {
                if (update.connection === 'close')
                    return onAbort(update.lastDisconnect?.error);
                try {
                    if (await check(update))
                        resolve();
                }
                catch (err) {
                    reject(err);
                }
            };
            pendingWaiterAborts.set(onAbort, true);
            ev.on('connection.update', onUpdate);
        }).finally(() => {
            pendingWaiterAborts.delete(onAbort);
            if (onUpdate)
                ev.off('connection.update', onUpdate);
        });
        waiting.catch(() => { });
        return waiting;
    };
    return {
        type: 'md',
        ws,
        ev,
        authState: { creds, keys },
        signalRepository,
        serverProps,
        get user() {
            return authState.creds.me;
        },
        generateMessageTag,
        query,
        waitForMessage,
        waitForSocketOpen,
        sendRawMessage,
        sendNode,
        logout,
        end: callableFromHandler(end),
        connect,
        disconnect: callableFromHandler(disconnect),
        destroy: callableFromHandler(destroy),
        getStatus: () => status,
        registerSocketEndHandler,
        registerConnectionEndHandler,
        onUnexpectedError,
        uploadPreKeys,
        uploadPreKeysToServerIfRequired,
        digestKeyBundle,
        rotateSignedPreKey,
        refreshMediaConn,
        getMediaHost,
        requestPairingCode,
        updateServerTimeOffset,
        sendUnifiedSession,
        wamBuffer: publicWAMBuffer,
        waitForConnectionUpdate,
        sendWAMBuffer,
        executeUSyncQuery,
        onWhatsApp,
        learnLIDMappings,
        fetchAccountReachoutTimelock,
        fetchNewChatMessageCap,
        fetchNewChatThreadCap
    };
};
function mapWebSocketError(handler) {
    return (error) => {
        handler(new Boom(`WebSocket Error (${error?.message})`, { statusCode: getCodeFromWSError(error), data: error }));
    };
}
