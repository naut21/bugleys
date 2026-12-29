import { Boom } from '@hapi/boom';
import { Mutex } from 'async-mutex';
import { NoiseSession } from 'baileys-core';
import { proto } from 'protococktail';
import { WA_CERT_DETAILS } from '../Defaults/index.js';
import { decodeBinaryNode } from '../WABinary/index.js';
import { Curve } from './crypto.js';
import { asBytes, FrameCodec, NodeNoiseTransport, shouldUseNodeNoiseTransport } from './noise-transport.js';
const IV_LENGTH = 12;
/** Retained for consumers of the existing test helper export. */
export const __testOnly_ivForCounter = (counter) => {
    const iv = new Uint8Array(IV_LENGTH);
    new DataView(iv.buffer).setUint32(8, counter);
    return iv;
};
const invalidCertificate = (message) => new Boom(message, { statusCode: 400 });
const parseNoiseCertificate = (cert, name) => {
    if (!cert?.details?.length || !cert?.signature?.length) {
        throw invalidCertificate(`invalid noise ${name} certificate`);
    }
    let details;
    try {
        details = proto.CertChain.NoiseCertificate.Details.decode(cert.details);
    }
    catch {
        throw invalidCertificate(`invalid noise ${name} certificate details`);
    }
    const { serial, issuerSerial, key } = details;
    if (serial === null || serial === undefined) {
        throw invalidCertificate(`noise ${name} certificate is missing its serial`);
    }
    if (issuerSerial === null || issuerSerial === undefined) {
        throw invalidCertificate(`noise ${name} certificate is missing its issuer serial`);
    }
    if (!key?.length) {
        throw invalidCertificate(`noise ${name} certificate is missing its key`);
    }
    return { serial, issuerSerial, key, details: cert.details, signature: cert.signature };
};
/**
 * Verifies the certificate chain the server sends in its Noise hello, the same way
 * WhatsApp Web does (WAVerifyChainCertificateWA6):
 * - the intermediate is issued (issuer serial) and signed by the pinned WhatsApp root,
 * - the leaf is issued (issuer serial) and signed by the intermediate,
 * - the leaf key is the server static key from this handshake.
 * Without the last check a valid chain could be replayed next to any other static key.
 * Throws a Boom with status 400 when any check fails.
 */
export const verifyNoiseCertificateChain = (certChain, serverStaticKey, root = { publicKey: WA_CERT_DETAILS.PUBLIC_KEY, serial: WA_CERT_DETAILS.SERIAL }) => {
    let decoded;
    try {
        decoded = proto.CertChain.decode(certChain);
    }
    catch {
        throw invalidCertificate('invalid noise certificate chain');
    }
    const intermediate = parseNoiseCertificate(decoded.intermediate, 'intermediate');
    if (intermediate.issuerSerial !== (root.serial ?? 0)) {
        throw invalidCertificate('noise intermediate certificate was not issued by the root');
    }
    if (!Curve.verify(Buffer.from(root.publicKey), intermediate.details, intermediate.signature)) {
        throw invalidCertificate('noise intermediate certificate signature invalid');
    }
    const leaf = parseNoiseCertificate(decoded.leaf, 'leaf');
    if (leaf.issuerSerial !== intermediate.serial) {
        throw invalidCertificate('noise leaf certificate was not issued by the intermediate');
    }
    if (!Curve.verify(intermediate.key, leaf.details, leaf.signature)) {
        throw invalidCertificate('noise certificate signature invalid');
    }
    if (!Buffer.from(leaf.key).equals(Buffer.from(serverStaticKey))) {
        throw invalidCertificate('noise leaf certificate key does not match the server static key');
    }
};
const asBuffer = (data) => Buffer.from(data.buffer, data.byteOffset, data.byteLength);
const runNoise = (operation) => {
    try {
        return operation();
    }
    catch (error) {
        throw error instanceof Error ? error : new Error(String(error));
    }
};
export const makeNoiseHandler = ({ keyPair: { private: privateKey, public: publicKey }, NOISE_HEADER, logger, routingInfo, certificateRoot }) => {
    logger = logger.child({ class: 'ns' });
    // baileys-core up to 0.6.1 can't hand over the keys
    const session = runNoise(() => new NoiseSession(publicKey, NOISE_HEADER, routingInfo));
    /** splits the received bytes into frames when Node decrypts them; `undefined` when the core does both */
    const frameCodec = 'finishInitWithKeys' in session && shouldUseNodeNoiseTransport() ? new FrameCodec() : undefined;
    /** encrypts and decrypts after the handshake; `undefined` until then, and when the core does it */
    let transport;
    let isFinished = false;
    const decodeFrameMutex = new Mutex();
    let waitingForClientFinish = false;
    let pendingOnFrame;
    const authenticate = (data) => session.authenticate(data);
    const encrypt = (data) => transport ? transport.encrypt(data) : runNoise(() => session.encrypt(data));
    const decrypt = (data) => transport ? transport.decrypt(data) : runNoise(() => session.decrypt(data));
    const mixIntoKey = (data) => runNoise(() => session.mixIntoKey(data));
    const feedFrames = (data) => {
        if (frameCodec) {
            // during the handshake a frame can wait for the next call, when the caller may have used its buffer again
            frameCodec.feed(isFinished ? data : Buffer.from(asBytes(data)));
        }
        else {
            runNoise(() => session.feedFrames(data));
        }
    };
    /** Returns the next received frame. After the handshake it is decrypted. */
    const nextFrame = () => {
        if (!frameCodec) {
            return runNoise(() => session.nextFrameRaw());
        }
        const frame = frameCodec.nextFrame();
        if (!frame || !transport) {
            return frame && new Uint8Array(frame);
        }
        try {
            return transport.decrypt(frame);
        }
        finally {
            // the caller may use its buffer again while this frame is unpacked, or after an error
            frameCodec.detach();
        }
    };
    const drainFrames = async (onFrame) => {
        let rawFrame = nextFrame();
        while (rawFrame) {
            const frame = isFinished ? await decodeBinaryNode(asBuffer(rawFrame)) : rawFrame;
            if (logger.level === 'trace') {
                logger.trace({ msg: frame instanceof Uint8Array ? undefined : frame.attrs.id }, 'recv frame');
            }
            onFrame(frame);
            rawFrame = nextFrame();
        }
    };
    const startTransport = () => {
        if (frameCodec) {
            const state = runNoise(() => session.finishInitWithKeys());
            transport = new NodeNoiseTransport(state.subarray(0, 32), state.subarray(32, 64), state.subarray(64));
            state.fill(0);
        }
        else {
            runNoise(() => session.finishInit());
        }
        isFinished = true;
    };
    return {
        /** whether frames are encrypted now; `finishInit()` still delivers what came before that */
        get isReady() {
            return isFinished;
        },
        encrypt,
        decrypt,
        authenticate,
        mixIntoKey,
        finishInit: () => decodeFrameMutex.runExclusive(async () => {
            startTransport();
            waitingForClientFinish = false;
            logger.trace('Noise handler transitioned to Transport state');
            const onFrame = pendingOnFrame;
            pendingOnFrame = undefined;
            if (onFrame)
                await drainFrames(onFrame);
        }),
        processHandshake: ({ serverHello }, noiseKey) => {
            if (!serverHello?.ephemeral?.length || !serverHello.static?.length || !serverHello.payload?.length) {
                throw new Boom('invalid noise server hello', { statusCode: 400 });
            }
            authenticate(serverHello.ephemeral);
            mixIntoKey(Curve.sharedKey(privateKey, serverHello.ephemeral));
            const serverStaticKey = decrypt(serverHello.static);
            mixIntoKey(Curve.sharedKey(privateKey, serverStaticKey));
            const certificate = decrypt(serverHello.payload);
            verifyNoiseCertificateChain(certificate, serverStaticKey, certificateRoot);
            const encryptedKey = encrypt(noiseKey.public);
            mixIntoKey(Curve.sharedKey(noiseKey.private, serverHello.ephemeral));
            // The server can send transport data before the client-finish send callback runs.
            waitingForClientFinish = true;
            return encryptedKey;
        },
        encodeFrame: (data) => transport ? transport.encodeFrame(data) : runNoise(() => Buffer.from(session.encodeFrameRaw(data))),
        /**
         * @param onFrame - Callback with the signature `(frame: Uint8Array | BinaryNode) => void`.
         * It receives raw bytes during the handshake and a decoded {@link BinaryNode} in transport mode.
         */
        decodeFrame: (data, onFrame) => decodeFrameMutex.runExclusive(async () => {
            feedFrames(data);
            if (waitingForClientFinish) {
                pendingOnFrame = onFrame;
                return;
            }
            await drainFrames(onFrame);
        })
    };
};
