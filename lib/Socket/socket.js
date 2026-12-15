import { Boom } from '@hapi/boom';
import { randomBytes } from 'crypto';
import { proto } from 'protococktail';
import { URL } from 'url';
import { promisify } from 'util';
import { DEF_CALLBACK_PREFIX, DEF_TAG_PREFIX, INITIAL_PREKEY_COUNT, MIN_PREKEY_COUNT, NOISE_WA_HEADER, OFFLINE_BATCH_DEBOUNCE_MS, OFFLINE_BATCH_SIZE, PROCESSABLE_HISTORY_TYPES, TimeMs, UPLOAD_TIMEOUT } from '../Defaults/index.js';
import { QueryIds, ReachoutTimelockEnforcementType } from '../Types/index.js';
import { DisconnectReason, XWAPaths } from '../Types/index.js';
import { addTransactionCapability, aesEncryptCTR, bindWaitForConnectionUpdate, buildPairingQRData, configureSuccessfulPairing, Curve, DEF_MEDIA_HOST, defaultReconnectPolicy, derivePairingCodeKey, generateLoginNode, generateMdTagPrefix, generateRegistrationNode, getCodeFromWSError, getErrorCodeFromStreamError, getNextPreKeysNode, getPairingCodePlatform, makeEventBuffer, makeNoiseHandler, promiseTimeout, signedKeyPair, xmppSignedPreKey } from '../Utils/index.js';
import { makeMutex } from '../Utils/make-mutex.js';
import { assertNodeErrorFree, binaryNodeToString, encodeBinaryNode, getAllBinaryNodeChildren, getBinaryNodeChild, getBinaryNodeChildren, isLidUser, jidDecode, jidEncode, S_WHATSAPP_NET } from '../WABinary/index.js';
import { BinaryInfo } from '../WAM/BinaryInfo.js';
import { USyncQuery, USyncUser } from '../WAUSync/index.js';
import { WebSocketClient } from './Client/index.js';
import { executeWMexQuery } from './mex.js';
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
    // Only the default endpoint should inherit account routing data. Leave custom URLs untouched.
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
    const sendPromise = promisify(ws.send);
    const sendRawMessage = async (data) => {
        if (!ws.isOpen) {
            throw new Boom('Connection Closed', { statusCode: DisconnectReason.connectionClosed });
        }
        const bytes = noise.encodeFrame(data);
        await promiseTimeout(connectTimeoutMs, async (resolve, reject) => {
            try {
                await sendPromise.call(ws, bytes);
                resolve();
            }
            catch (error) {
                reject(error);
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
    const inFlightQueryTags = new Set();
    const waitForMessage = async (msgId, timeoutMs = defaultQueryTimeoutMs) => {
        if (inFlightQueryTags.has(msgId)) {
            throw new Boom('duplicate in-flight query tag', {
                statusCode: 409,
                data: { msgId }
            });
        }
        inFlightQueryTags.add(msgId);
        let onRecv;
        let onErr;
        let resolvedOnce = false;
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
                    reject(err ||
                        new Boom('Connection Closed', {
                            statusCode: DisconnectReason.connectionClosed
                        }));
                };
                ws.on(`TAG:${msgId}`, onRecv);
                ws.on('close', onErr);
                ws.on('error', onErr);
                return () => reject(new Boom('Query Cancelled'));
            });
            return result;
        }
        catch (error) {
            if (error instanceof Boom && error.output?.statusCode === DisconnectReason.timedOut) {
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
                ws.off('close', onErr);
                ws.off('error', onErr);
            }
        }
    };
    const query = async (node, timeoutMs) => {
        if (!node.attrs.id) {
            node.attrs.id = generateMessageTag();
        }
        const msgId = node.attrs.id;
        const result = await promiseTimeout(timeoutMs, async (resolve, reject) => {
            const result = waitForMessage(msgId, timeoutMs).catch(reject);
            sendNode(node)
                .then(async () => resolve(await result))
                .catch(reject);
        });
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
    const digestKeyBundle = async () => {
        const res = await query({
            tag: 'iq',
            attrs: { to: S_WHATSAPP_NET, type: 'get', xmlns: 'encrypt' },
            content: [{ tag: 'digest', attrs: {} }]
        });
        const digestNode = getBinaryNodeChild(res, 'digest');
        if (!digestNode) {
            await uploadPreKeys(INITIAL_PREKEY_COUNT);
            throw new Error('encrypt/get digest returned no digest node');
        }
    };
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
        return usyncQuery.parseUSyncQueryResult(result);
    };
    const onWhatsApp = async (...phoneNumber) => {
        let usyncQuery = new USyncQuery();
        let contactEnabled = false;
        for (const jid of phoneNumber) {
            if (isLidUser(jid)) {
                logger?.warn('LIDs are not supported with onWhatsApp');
                continue;
            }
            else {
                if (!contactEnabled) {
                    contactEnabled = true;
                    usyncQuery = usyncQuery.withContactProtocol();
                }
                const phone = `+${jid.replace('+', '').split('@')[0]?.split(':')[0]}`;
                usyncQuery.withUser(new USyncUser().withPhone(phone));
            }
        }
        if (usyncQuery.users.length === 0) {
            return [];
        }
        const results = await executeUSyncQuery(usyncQuery);
        if (results) {
            return results.list.filter(a => !!a.contact).map(({ contact, id }) => ({ jid: id, exists: contact }));
        }
    };
    const pnFromLIDUSync = async (jids) => {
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
        if (results) {
            return results.list.filter(a => !!a.lid).map(({ lid, id }) => ({ pn: id, lid: lid }));
        }
        return [];
    };
    const ev = makeEventBuffer(logger);
    const { creds } = authState;
    const keys = addTransactionCapability(authState.keys, logger, transactionOpts);
    const signalRepository = makeSignalRepository({ creds, keys }, logger, pnFromLIDUSync);
    let lastDateRecv;
    let epoch = 1;
    let keepAliveReq;
    let keepAliveGeneration = 0;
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
        const result = promiseTimeout(connectTimeoutMs, (resolve, reject) => {
            onOpen = resolve;
            onClose = mapWebSocketError(reject);
            ws.on('frame', onOpen);
            ws.on('close', onClose);
            ws.on('error', onClose);
        }).finally(() => {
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
        startKeepAliveRequest();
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
        let pendingNode;
        let pendingCommit;
        const uploadLogic = async (retryCount) => {
            logger.info({ count, retryCount }, 'uploading pre-keys');
            if (!pendingNode) {
                const generated = await keys.transaction(async () => {
                    logger.debug({ requestedCount: count }, 'generating pre-keys with requested count');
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
            try {
                await query(pendingNode);
                logger.info({ count }, 'uploaded pre-keys successfully');
                if (pendingCommit)
                    ev.emit('creds.update', pendingCommit);
            }
            catch (uploadError) {
                logger.error({ uploadError: uploadError.toString(), count }, 'Failed to upload pre-keys to server');
                if (retryCount < 3) {
                    const backoffDelay = Math.min(1000 * Math.pow(2, retryCount), 10000);
                    logger.info(`Retrying pre-key upload in ${backoffDelay}ms`);
                    await new Promise(resolve => setTimeout(resolve, backoffDelay));
                    return uploadLogic(retryCount + 1);
                }
                throw uploadError;
            }
        };
        uploadPreKeysPromise = Promise.race([
            uploadLogic(0),
            new Promise((_, reject) => setTimeout(() => reject(new Boom('Pre-key upload timeout', { statusCode: 408 })), UPLOAD_TIMEOUT))
        ]);
        try {
            await uploadPreKeysPromise;
        }
        finally {
            uploadPreKeysPromise = null;
        }
    };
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
        ws.connect();
        process.nextTick(() => {
            if (closed)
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
            keepAliveGeneration += 1;
            clearInterval(keepAliveReq);
            clearTimeout(qrTimer);
            refreshPairingQR = undefined;
            stopOfflineCatchUp();
            try {
                await ws.close();
            }
            catch { }
            await runHandlers(connectionEndHandlers, error);
            if (didStartBuffer && ev.isBuffering()) {
                ev.flush();
            }
            didStartBuffer = false;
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
        keepAliveGeneration += 1;
        clearInterval(keepAliveReq);
        clearTimeout(qrTimer);
        refreshPairingQR = undefined;
        stopOfflineCatchUp();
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
        await new Promise((resolve, reject) => {
            onOpen = () => resolve(undefined);
            onClose = mapWebSocketError(reject);
            ws.on('open', onOpen);
            ws.on('close', onClose);
            ws.on('error', onClose);
        }).finally(() => {
            ws.off('open', onOpen);
            ws.off('close', onClose);
            ws.off('error', onClose);
        });
    };
    const startKeepAliveRequest = () => {
        clearInterval(keepAliveReq);
        const generation = ++keepAliveGeneration;
        keepAliveReq = setInterval(() => {
            if (!lastDateRecv) {
                lastDateRecv = new Date();
            }
            const diff = Date.now() - lastDateRecv.getTime();
            /*
                check if it's been a suspicious amount of time since the server responded with our last seen
                it could be that the network is down
            */
            if (diff > keepAliveIntervalMs + 5000) {
                void onConnectionEnd(new Boom('Connection was lost', { statusCode: DisconnectReason.connectionLost }), 'transport');
            }
            else if (ws.isOpen) {
                // if its all good, send a keep alive request
                const id = generateMessageTag();
                const ping = {
                    tag: 'iq',
                    attrs: { id, to: S_WHATSAPP_NET, type: 'get', xmlns: 'w:p' },
                    content: [{ tag: 'ping', attrs: {} }]
                };
                // Any reply shows the connection works, even an error one, so this doesn't use query()
                Promise.all([waitForMessage(id, keepAliveIntervalMs + 5000), sendNode(ping)]).catch(err => {
                    logger.error({ trace: err.stack }, 'error in sending keep alive');
                    if (generation === keepAliveGeneration && !closed) {
                        void onConnectionEnd(new Boom('Connection was lost', { statusCode: DisconnectReason.connectionLost }), 'transport');
                    }
                });
            }
            else {
                logger.warn('keep alive called when WS not open');
            }
        }, keepAliveIntervalMs);
    };
    /** i have no idea why this exists. pls enlighten me */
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
        try {
            await validateConnection();
        }
        catch (err) {
            logger.error({ err }, 'error in validating connection');
            void onConnectionEnd(err, 'transport');
        }
    });
    ws.on('error', mapWebSocketError(err => void onConnectionEnd(err, 'transport')));
    ws.on('close', () => void onConnectionEnd(new Boom('Connection Terminated', { statusCode: DisconnectReason.connectionClosed }), 'transport'));
    ws.on('CB:xmlstreamend', () => void onConnectionEnd(new Boom('Connection Terminated by Server', { statusCode: DisconnectReason.connectionClosed }), 'server'));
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
            renderQR(currentRef);
            qrTimer = setTimeout(genPairQR, qrMs);
            qrMs = qrTimeout || 20000;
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
        try {
            updateServerTimeOffset(node);
            await uploadPreKeysToServerIfRequired();
            await sendPassiveIq('active');
            try {
                await digestKeyBundle();
            }
            catch (e) {
                logger.warn({ e }, 'failed to run digest after login');
            }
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
        if (!autoConnect && closed) {
            return;
        }
        ev.emit('creds.update', { me: { ...authState.creds.me, lid: node.attrs.lid } });
        status = 'open';
        reconnectAttempt = 0;
        ev.emit('connection.update', { connection: 'open' });
        settleConnect();
        void sendUnifiedSession();
        if (node.attrs.lid && authState.creds.me?.id) {
            const myLID = node.attrs.lid;
            process.nextTick(async () => {
                try {
                    const myPN = authState.creds.me.id;
                    await signalRepository.lidMapping.storeLIDPNMappings([{ lid: myLID, pn: myPN }]);
                    const { user, device } = jidDecode(myPN);
                    await authState.keys.set({
                        'device-list': {
                            [user]: [device?.toString() || '0']
                        }
                    });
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
        void onConnectionEnd(new Boom('Connection Failure', { statusCode: reason, data: node.attrs }), 'server');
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
        Object.assign(creds, update);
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
        ev.emit('connection.update', { reachoutTimeLock: result });
        return result;
    };
    const fetchNewChatMessageCap = async () => {
        return executeWMexQuery({ input: { type: 'INDIVIDUAL_NEW_CHAT_MSG' } }, QueryIds.MESSAGE_CAPPING_INFO, XWAPaths.xwa2_message_capping_info, query, generateMessageTag);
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
        fetchAccountReachoutTimelock,
        fetchNewChatMessageCap
    };
};
function mapWebSocketError(handler) {
    return (error) => {
        handler(new Boom(`WebSocket Error (${error?.message})`, { statusCode: getCodeFromWSError(error), data: error }));
    };
}
