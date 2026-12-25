import { Boom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { proto } from 'protococktail';
import { URL } from 'url';
import { DEF_CALLBACK_PREFIX, DEF_TAG_PREFIX, INITIAL_PREKEY_COUNT, MIN_PREKEY_COUNT, NOISE_WA_HEADER, OFFLINE_BATCH_DEBOUNCE_MS, OFFLINE_BATCH_SIZE, PROCESSABLE_HISTORY_TYPES, TimeMs, UPLOAD_TIMEOUT } from '../Defaults/index.js';
import { QueryIds, ReachoutTimelockEnforcementType } from '../Types/index.js';
import { DisconnectReason, XWAPaths } from '../Types/index.js';
import { addTransactionCapability, aesEncryptCTR, bindWaitForConnectionUpdate, buildPairingQRData, bytesToCrockford, configureSuccessfulPairing, Curve, DEF_MEDIA_HOST, defaultReconnectPolicy, derivePairingCodeKey, generateLoginNode, generateMdTagPrefix, generateRegistrationNode, getCodeFromWSError, getErrorCodeFromStreamError, getNextPreKeysNode, getPairingCodePlatform, getPreKeys, makeEventBuffer, makeNoiseHandler, promiseTimeout, signedKeyPair, unixTimestampSeconds, xmppSignedPreKey } from '../Utils/index.js';
import { LiveMap } from '../Utils/live-map.js';
import { parseLoginFailure } from '../Utils/login-failure.js';
import { makeMutex } from '../Utils/make-mutex.js';
import { makePreKeyDigestCheck, reserveRepairPreKeyIds } from '../Utils/prekey-digest.js';
import { assertNodeErrorFree, binaryNodeToString, encodeBinaryNode, getAllBinaryNodeChildren, getBinaryNodeChild, getBinaryNodeChildren, isHostedLidUser, isHostedPnUser, isLidUser, isPnUser, jidDecode, jidEncode, jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { BinaryInfo } from '../WAM/BinaryInfo.js';
import { USyncQuery, USyncUser } from '../WAUSync/index.js';
import { WebSocketClient } from './Client/index.js';
import { executeWMexQuery } from './mex.js';
import { hasPausedSince, watchPauses } from './pause-watch.js';
const SILENT_SECONDS_AFTER_PAUSE = 10;
export const makeSocket = (config) => {
    const { waWebSocketUrl, connectTimeoutMs, logger, keepAliveIntervalMs, browser, auth: authState, printQRInTerminal, defaultQueryTimeoutMs, transactionOpts, qrTimeout, makeSignalRepository } = config;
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
        return { keyPair, handler };
    };
    let { keyPair: ephemeralKeyPair, handler: noise } = makeConnectionNoise();
    const ws = new WebSocketClient(url, config);
    const sendRawMessage = (data) => {
        if (!ws.isOpen) {
            return Promise.reject(new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed }));
        }
        let bytes;
        try {
            bytes = noise.encodeFrame(data);
        }
        catch (err) {
            return Promise.reject(err);
        }
        const origin = new Error();
        return new Promise((resolve, reject) => {
            let settled = false;
            let timer;
            const finish = (err) => {
                if (settled) {
                    return;
                }
                settled = true;
                if (timer !== undefined) {
                    clearTimeout(timer);
                }
                if (err) {
                    reject(err);
                }
                else {
                    resolve();
                }
            };
            if (connectTimeoutMs) {
                timer = setTimeout(() => {
                    finish(new Boom('Timed Out', {
                        statusCode: DisconnectReason.timedOut,
                        data: {
                            stack: origin.stack
                        }
                    }));
                }, connectTimeoutMs);
            }
            try {
                ws.send(bytes, finish);
            }
            catch (err) {
                finish(err);
            }
        });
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
    const abortPendingWaiters = (error) => {
        for (const abort of [...pendingWaiterAborts.keys()]) {
            abort(error);
        }
    };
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
                    connectionError ?? (connectionError = err ||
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
            ;
            [result] = await Promise.all([wait, sendNode(node)]);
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
    const refreshMediaConn = async (forceGet = false) => {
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
                });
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
                content: usyncQuery.protocols.map(a => a.getUserElement(user)).filter(a => a !== null)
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
    const learnLIDMappings = async (pairs) => {
        if (!pairs.length)
            return;
        const { lidMapping } = signalRepository;
        const known = await lidMapping.getLIDsForPNs(pairs.map(({ pn }) => pn), { useUSync: false });
        const lidUsers = new Map(known?.map(({ pn, lid }) => [jidDecode(pn)?.user, jidDecode(lid)?.user]));
        const newPairs = pairs.filter(({ lid, pn }) => lidUsers.get(jidDecode(pn)?.user) !== jidDecode(lid)?.user);
        const newPns = newPairs.map(({ pn }) => pn);
        const toMigrate = new Set(newPns.length ? ((await signalRepository.pnsWithSession?.(newPns)) ?? newPns) : []);
        for (const { lid, pn } of newPairs) {
            if (!toMigrate.has(pn))
                continue;
            const { migrated } = await signalRepository.migrateSession(pn, lid);
            if (migrated) {
                await lidMapping.storeLIDPNMappings([{ lid, pn }]).catch(err => {
                    logger.warn({ err, lid, pn }, 'failed to store the LID mapping of a migrated session');
                });
            }
        }
        await lidMapping.storeLIDPNMappings(pairs);
    };
    const onWhatsApp = async (...phoneNumber) => {
        const phoneQuery = new USyncQuery();
        const lidQuery = new USyncQuery();
        let contactEnabled = false;
        let lidQueryEnabled = false;
        for (const jid of phoneNumber) {
            if (isLidUser(jid) || isHostedLidUser(jid)) {
                if (!lidQueryEnabled) {
                    lidQueryEnabled = true;
                    lidQuery.withLIDProtocol();
                }
                lidQuery.withUser(new USyncUser().withId(jidNormalizedUser(jid)));
            }
            else {
                if (!contactEnabled) {
                    contactEnabled = true;
                    phoneQuery.withContactProtocol().withLIDProtocol();
                }
                const phone = `+${jid.replace('+', '').split('@')[0]?.split(':')[0]}`;
                phoneQuery.withUser(new USyncUser().withPhone(phone));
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
                    logger.warn({ err }, 'LID lookup failed, returning only the phone number results');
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
                            logger.warn({ err, lid }, 'failed to read the phone number of a LID, returning the LID');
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
                logger.warn({ err, count: mappingsToStore.length }, 'failed to store LID mappings from onWhatsApp');
            }
        }
        return output;
    };
    let lidLookupsPausedUntil = 0;
    const pnFromLIDUSync = async (jids) => {
        if (Date.now() < lidLookupsPausedUntil) {
            logger.debug({ until: lidLookupsPausedUntil }, 'server asked to back off, skipping the LID lookup');
            return [];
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
            return results.list.filter(a => !!a.lid).map(({ lid, id }) => ({ pn: id, lid: lid }));
        }
        return [];
    };
    const ev = makeEventBuffer(logger);
    const { creds } = authState;
    const keys = addTransactionCapability(authState.keys, logger, transactionOpts);
    const savedLidMappings = new WeakSet();
    const onLidMappingUpdate = (mapping) => {
        savedLidMappings.add(mapping);
        ev.emit('lid-mapping.update', mapping);
    };
    const signalRepository = makeSignalRepository({ creds, keys }, logger, pnFromLIDUSync, onLidMappingUpdate);
    ev.on('lid-mapping.update', async (mapping) => {
        if (savedLidMappings.delete(mapping))
            return;
        const { lid, pn } = mapping;
        try {
            await signalRepository.lidMapping.storeLIDPNMappings([{ lid, pn }], { emit: false });
        }
        catch (err) {
            logger.warn({ lid, pn, err }, 'Failed to store LID-PN mapping');
        }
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
    let reconnectTimer;
    let pendingConnect;
    let closingPromise;
    let destroying = false;
    const connectionEndHandlers = [];
    const socketEndHandlers = [];
    connectionEndHandlers.push(() => {
        mediaConn = undefined;
    });
    const onUnexpectedError = (err, msg) => {
        logger.error({ err }, `unexpected error in '${msg}'`);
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
            sendRawMessage(sendMsg).catch(onClose);
        }
        return result;
    };
    const validateConnection = async () => {
        let helloMsg = {
            clientHello: { ephemeral: ephemeralKeyPair.public }
        };
        helloMsg = proto.HandshakeMessage.fromObject(helloMsg);
        logger.info({ browser, helloMsg }, 'connected to WA');
        const init = proto.HandshakeMessage.encode(helloMsg).finish();
        const result = await awaitNextMessage(init);
        const handshake = proto.HandshakeMessage.decode(result);
        logger.trace({ handshake }, 'handshake recv from WA');
        const keyEnc = noise.processHandshake(handshake, creds.noiseKey);
        const pendingPairing = creds.pairingCode && !creds.account && !creds.signalIdentities?.length;
        let node;
        if (!creds.me || pendingPairing) {
            node = generateRegistrationNode(creds, config);
            logger.info({ node }, 'not logged in, attempting registration...');
        }
        else {
            node = generateLoginNode(creds.me.id, config);
            logger.info({ node }, 'logging in...');
        }
        const payloadEnc = noise.encrypt(proto.ClientPayload.encode(node).finish());
        await sendRawMessage(proto.HandshakeMessage.encode({
            clientFinish: {
                static: keyEnc,
                payload: payloadEnc
            }
        }).finish());
        await noise.finishInit();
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
    let uploadPreKeysPromise = null;
    const uploadPreKeys = async (count = INITIAL_PREKEY_COUNT) => {
        if (uploadPreKeysPromise) {
            logger.debug('Pre-key upload already in progress, waiting for completion');
            await uploadPreKeysPromise;
            return;
        }
        await startPreKeyUpload(count);
    };
    const startPreKeyUpload = async (count, isRepair = false) => {
        const connection = connectionGeneration;
        let pendingNode;
        let pendingCommit;
        const uploadLogic = async (retryCount) => {
            logger.info({ count, retryCount }, 'uploading pre-keys');
            if (!pendingNode) {
                const generated = await keys.transaction(async () => {
                    logger.debug({ requestedCount: count }, 'generating pre-keys with requested count');
                    if (isRepair) {
                        const { nextPreKeyId, firstUnuploadedPreKeyId: first } = creds;
                        const waiting = nextPreKeyId - first >= count ? await getPreKeys(keys, first, first + count) : {};
                        const firstUnuploadedPreKeyId = Object.keys(waiting).length === count ? first : nextPreKeyId;
                        ev.emit('creds.update', reserveRepairPreKeyIds({ ...creds, firstUnuploadedPreKeyId }, count));
                    }
                    const { allocUpdate, commitUpdate, node } = await getNextPreKeysNode({ creds, keys }, count);
                    ev.emit('creds.update', allocUpdate);
                    return { node, commitUpdate };
                }, creds?.me?.id || 'upload-pre-keys');
                pendingNode = generated.node;
                pendingCommit = generated.commitUpdate;
            }
            if (!ws.isOpen) {
                throw new Boom('socket closed mid-upload, deferring to reconnect', {
                    statusCode: DisconnectReason.connectionClosed
                });
            }
            if (isRepair && connection !== connectionGeneration) {
                throw new Boom('connection changed before the repair was sent', {
                    statusCode: DisconnectReason.connectionClosed
                });
            }
            const { signedPreKey } = creds;
            const isSentKeyCurrent = () => connection === connectionGeneration && creds.signedPreKey === signedPreKey;
            try {
                const content = pendingNode.content.map(child => child.tag === 'skey' ? xmppSignedPreKey(signedPreKey) : child);
                await query({ ...pendingNode, content });
                logger.info({ count }, 'uploaded pre-keys successfully');
                const firstUnuploadedPreKeyId = Math.max(creds.firstUnuploadedPreKeyId, pendingCommit?.firstUnuploadedPreKeyId ?? 0);
                ev.emit('creds.update', {
                    firstUnuploadedPreKeyId,
                    ...(isRepair && isSentKeyCurrent() && { lastPreKeyRepairTimestamp: unixTimestampSeconds() })
                });
            }
            catch (uploadError) {
                logger.error({ uploadError: uploadError.toString(), count }, 'Failed to upload pre-keys to server');
                if (retryCount < 3) {
                    const backoffDelay = Math.min(1000 * Math.pow(2, retryCount), 10000);
                    logger.info(`Retrying pre-key upload in ${backoffDelay}ms`);
                    await new Promise(resolve => setTimeout(resolve, backoffDelay));
                    if (!isRepair || isSentKeyCurrent())
                        return uploadLogic(retryCount + 1);
                }
                throw uploadError;
            }
        };
        let uploadTimer;
        uploadPreKeysPromise = Promise.race([
            uploadLogic(0),
            new Promise((_, reject) => {
                uploadTimer = setTimeout(() => reject(new Boom('Pre-key upload timeout', { statusCode: 408 })), UPLOAD_TIMEOUT);
            })
        ]);
        try {
            await uploadPreKeysPromise;
        }
        finally {
            clearTimeout(uploadTimer);
            uploadPreKeysPromise = null;
        }
    };
    const repairPreKeys = async (isStillNeeded) => {
        while (uploadPreKeysPromise)
            await uploadPreKeysPromise.catch(() => { });
        if (isStillNeeded())
            await startPreKeyUpload(INITIAL_PREKEY_COUNT, true);
    };
    const digestKeyBundle = makePreKeyDigestCheck({
        creds,
        keys,
        logger,
        query,
        repairPreKeys,
        getConnection: () => (closed || destroying ? undefined : connectionGeneration)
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
        try {
            const preKeyCount = await getAvailablePreKeysOnServer();
            const { exists: currentPreKeyExists, currentPreKeyId } = await verifyCurrentPreKeyExists();
            logger.info(`${preKeyCount} pre-keys found on server`);
            logger.info(`Current prekey ID: ${currentPreKeyId}, exists in storage: ${currentPreKeyExists}`);
            const lowServerCount = preKeyCount <= MIN_PREKEY_COUNT;
            const missingCurrentPreKey = !currentPreKeyExists && currentPreKeyId > 0;
            const shouldUpload = lowServerCount || missingCurrentPreKey;
            if (shouldUpload) {
                const reasons = [];
                if (lowServerCount)
                    reasons.push(`server count low (${preKeyCount})`);
                if (missingCurrentPreKey)
                    reasons.push(`current prekey ${currentPreKeyId} missing from storage`);
                logger.info(`Uploading PreKeys due to: ${reasons.join(', ')}`);
                await uploadPreKeys(INITIAL_PREKEY_COUNT);
            }
            else {
                logger.info(`PreKey validation passed - Server: ${preKeyCount}, Current prekey ${currentPreKeyId} exists`);
            }
        }
        catch (error) {
            logger.error({ error }, 'Failed to check/upload pre-keys during initialization');
        }
    };
    const logListenerError = (err, event) => {
        logger.error({ err, event: String(event) }, 'error in handling received frame');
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
        lastDateRecv = new Date();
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
            for (const key of Object.keys(l1)) {
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]},${l2}`, frame) || anyTriggered;
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}:${l1[key]}`, frame) || anyTriggered;
                anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},${key}`, frame) || anyTriggered;
            }
            anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0},,${l2}`, frame) || anyTriggered;
            anyTriggered = emitFrameEvent(`${DEF_CALLBACK_PREFIX}${l0}`, frame) || anyTriggered;
            if (!anyTriggered && logger.level === 'debug') {
                logger.debug({ unhandled: true, msgId, fromMe: false, frame }, 'communication recv');
            }
        }
    };
    const onMessageReceived = async (data) => {
        arrivals++;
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
    const runHandlers = async (handlers, error) => {
        for (const handler of handlers) {
            try {
                await handler(error);
            }
            catch (err) {
                logger.error({ err }, 'error in socket end handler');
            }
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
            ({ keyPair: ephemeralKeyPair, handler: noise } = makeConnectionNoise());
        }
        closed = false;
        status = 'connecting';
        lastDateRecv = undefined;
        const generation = ++connectionGeneration;
        ws.connect();
        process.nextTick(() => {
            if (closed || generation !== connectionGeneration)
                return;
            if (creds.me?.id) {
                ev.buffer();
                didStartBuffer = true;
            }
            ev.emit('connection.update', { connection: 'connecting', receivedPendingNotifications: false, qr: undefined });
        });
    };
    const closeConnection = async (error, initiatedBy) => {
        if (closed) {
            logger.trace({ trace: error?.stack }, 'connection already closed');
            return false;
        }
        closed = true;
        status = 'closing';
        logger.info({ trace: error?.stack, initiatedBy }, error ? 'connection errored' : 'connection closed');
        let finishClosing;
        closingPromise = new Promise(resolve => (finishClosing = resolve));
        try {
            connectionGeneration += 1;
            stopKeepAlive();
            clearTimeout(qrTimer);
            refreshPairingQR = undefined;
            stopOfflineCatchUp();
            abortPendingWaiters(error);
            try {
                await ws.close();
            }
            catch { }
            await runHandlers(connectionEndHandlers, error);
            releaseBufferedEvents();
            status = 'closed';
            ev.emit('connection.update', {
                connection: 'close',
                lastDisconnect: {
                    error,
                    date: new Date(),
                    initiatedBy
                }
            });
        }
        finally {
            closingPromise = undefined;
            finishClosing();
        }
        return true;
    };
    const afterConnectionEnded = (error, initiatedBy) => {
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
                    isLoggedIn: !!authState.creds.me?.id
                });
            }
            catch (err) {
                logger.error({ err }, 'reconnect policy threw; not reconnecting');
            }
        }
        if (delay === false || status === 'destroyed') {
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
        if (await closeConnection(error, initiatedBy)) {
            afterConnectionEnded(error, initiatedBy);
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
        if (!(await closeConnection(reason, 'local'))) {
            if (closingPromise)
                await closingPromise;
        }
        settleConnect(reason);
    };
    const destroy = async (error) => {
        if (destroying) {
            return;
        }
        destroying = true;
        cancelReconnect();
        const reason = error ?? new Boom('Socket destroyed', { statusCode: DisconnectReason.connectionClosed });
        if (!(await closeConnection(reason, 'local')) && closingPromise) {
            await closingPromise;
        }
        status = 'destroyed';
        settleConnect(reason);
        signalRepository.close?.();
        await runHandlers(socketEndHandlers, reason);
        ev.removeAllListeners('connection.update');
        ev.destroy();
    };
    const end = async (error) => {
        if (destroying) {
            logger.trace({ trace: error?.stack }, 'connection already closed');
            return;
        }
        destroying = true;
        if (closingPromise) {
            await closingPromise;
        }
        const hadConnection = !closed;
        closed = true;
        cancelReconnect();
        status = 'closing';
        logger.info({ trace: error?.stack }, error ? 'connection errored' : 'connection closed');
        connectionGeneration += 1;
        stopKeepAlive();
        clearTimeout(qrTimer);
        refreshPairingQR = undefined;
        stopOfflineCatchUp();
        abortPendingWaiters(error);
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
            await runHandlers(connectionEndHandlers, error);
        }
        await runHandlers(socketEndHandlers, error);
        releaseBufferedEvents();
        status = 'destroyed';
        settleConnect(error ?? new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed }));
        if (hadConnection) {
            ev.emit('connection.update', {
                connection: 'close',
                lastDisconnect: {
                    error,
                    date: new Date()
                }
            });
        }
        ev.removeAllListeners('connection.update');
        ev.destroy();
    };
    const waitForSocketOpen = async () => {
        if (ws.isOpen) {
            return;
        }
        if (ws.isClosed || ws.isClosing) {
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
                lastDateRecv = new Date();
            }
            const diff = Date.now() - lastDateRecv.getTime();
            if (diff > keepAliveIntervalMs + 5000) {
                if (hasPausedSince(lastDateRecv.getTime()))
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
    const sendPassiveIq = (tag) => query({
        tag: 'iq',
        attrs: {
            to: S_WHATSAPP_NET,
            xmlns: 'passive',
            type: 'set'
        },
        content: [{ tag, attrs: {} }]
    });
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
        const iq = {
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'result',
                id: stanza.attrs.id
            }
        };
        await sendNode(iq);
        const pairDeviceNode = getBinaryNodeChild(stanza, 'pair-device');
        const refNodes = getBinaryNodeChildren(pairDeviceNode, 'ref');
        const noiseKeyB64 = Buffer.from(creds.noiseKey.public).toString('base64');
        const identityKeyB64 = Buffer.from(creds.signedIdentityKey.public).toString('base64');
        let currentRef;
        const renderQR = (ref) => {
            const qr = buildPairingQRData(ref, noiseKeyB64, identityKeyB64, creds.advSecretKey, browser);
            ev.emit('connection.update', { qr });
        };
        refreshPairingQR = () => {
            if (currentRef && ws.isOpen) {
                renderQR(currentRef);
            }
        };
        let qrMs = qrTimeout || 60000;
        const genPairQR = () => {
            if (!ws.isOpen) {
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
            logger.warn({ attrs: node.attrs }, 'companion_reg_refresh without an expected child, ignoring');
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
            logger.info({ me: updatedCreds.me, platform: updatedCreds.platform }, 'pairing configured successfully, expect to restart the connection...');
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
        try {
            updateServerTimeOffset(node);
            await uploadPreKeysToServerIfRequired();
            await sendPassiveIq('active');
            try {
                await refreshMediaConn();
            }
            catch (err) {
                logger.warn({ err }, 'failed to pre-fetch media_conn on socket open');
            }
        }
        catch (err) {
            logger.warn({ err }, 'failed to send initial passive iq');
        }
        logger.info('opened connection to WA');
        clearTimeout(qrTimer);
        if (destroying || closed || generation !== connectionGeneration) {
            return;
        }
        ev.emit('creds.update', { me: { ...authState.creds.me, lid: node.attrs.lid } });
        status = 'open';
        reconnectAttempt = 0;
        ev.emit('connection.update', { connection: 'open' });
        settleConnect();
        void sendUnifiedSession();
        digestKeyBundle().catch(e => {
            logger.warn({ e }, 'failed to run digest after login');
        });
        if (node.attrs.lid && authState.creds.me?.id) {
            const myLID = node.attrs.lid;
            process.nextTick(async () => {
                try {
                    const myPN = authState.creds.me.id;
                    await signalRepository.lidMapping.storeLIDPNMappings([{ lid: myLID, pn: myPN }]);
                    await signalRepository.migrateSession(myPN, myLID);
                    logger.info({ myPN, myLID }, 'Own LID session created successfully');
                }
                catch (error) {
                    logger.error({ error, lid: myLID }, 'Failed to create own LID session');
                }
            });
        }
    });
    ws.on('CB:stream:error', (node) => {
        const [reasonNode] = getAllBinaryNodeChildren(node);
        logger.error({ reasonNode, fullErrorNode: node }, 'stream errored out');
        const { reason, statusCode } = getErrorCodeFromStreamError(node);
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
            ev.flush();
            logger.trace('flushed events for initial buffer');
        }
        ev.emit('connection.update', { receivedPendingNotifications: true });
    });
    ev.on('creds.update', update => {
        const name = update.me?.name;
        if (name && creds.me?.name !== name) {
            logger.debug({ name }, 'updated pushName');
            sendNode({
                tag: 'presence',
                attrs: { name }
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
    return {
        type: 'md',
        ws,
        ev,
        authState: { creds, keys },
        signalRepository,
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
        end,
        connect,
        disconnect,
        destroy,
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
        waitForConnectionUpdate: bindWaitForConnectionUpdate(ev),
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
