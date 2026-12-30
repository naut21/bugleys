import WebSocket from 'ws';
import { DEFAULT_ORIGIN } from '../../Defaults/index.js';
import { toHeaderRecord } from '../../Utils/headers.js';
import { AbstractSocketClient } from './types.js';
/** First Bun release whose built-in `ws` connects through the given agent */
const MIN_BUN_FOR_WS_AGENT = [1, 4, 4];
/**
 * Bun swaps the `ws` package for its own. Before 1.4.4 that one skipped the agent without an
 * error, so a SOCKS proxy was bypassed and the server saw the machine's own address.
 */
const assertAgentIsHonored = (bunVersion) => {
    if (!bunVersion) {
        return;
    }
    const version = bunVersion.split(/[.-]/).map(Number);
    for (const [i, min] of MIN_BUN_FOR_WS_AGENT.entries()) {
        const part = version[i] ?? 0;
        if (part > min)
            return;
        if (part < min) {
            throw new Error(`Bun ${bunVersion} ignores the WebSocket \`agent\`, so the connection would skip your proxy. Update to Bun ${MIN_BUN_FOR_WS_AGENT.join('.')} or later.`);
        }
    }
};
/**
 * Bun's `ws` also ignores how a plain agent was told to connect, but takes the same settings as
 * socket options. On Node they are the values the agent applies anyway.
 */
const getAgentConnectOptions = (agent) => {
    const { localAddress, lookup, family } = (agent?.options ?? {});
    return {
        ...(localAddress === undefined ? {} : { localAddress }),
        ...(lookup === undefined ? {} : { lookup }),
        ...(family === undefined ? {} : { family })
    };
};
const CLOSE_GRACE_MS = 2000;
export class WebSocketClient extends AbstractSocketClient {
    constructor(...args) {
        super(...args);
        this.socket = null;
        // refused here rather than in connect(), so that makeWASocket fails before it sets anything up
        if (this.config.agent) {
            assertAgentIsHonored(process.versions.bun);
        }
    }
    get isOpen() {
        return this.socket?.readyState === WebSocket.OPEN;
    }
    get isClosed() {
        return this.socket === null || this.socket?.readyState === WebSocket.CLOSED;
    }
    get isClosing() {
        return this.socket === null || this.socket?.readyState === WebSocket.CLOSING;
    }
    get isConnecting() {
        return this.socket?.readyState === WebSocket.CONNECTING;
    }
    connect() {
        if (this.socket && this.socket.readyState !== WebSocket.CLOSED) {
            return;
        }
        // a previous connection that already closed: stop forwarding its events
        this.socket?.removeAllListeners();
        this.socket = new WebSocket(this.url, {
            ...getAgentConnectOptions(this.config.agent),
            origin: DEFAULT_ORIGIN,
            headers: toHeaderRecord(this.config.options?.headers),
            handshakeTimeout: this.config.connectTimeoutMs,
            timeout: this.config.connectTimeoutMs,
            agent: this.config.agent
        });
        this.socket.setMaxListeners(0);
        // 'unexpected-response' is deliberately not forwarded: ws only aborts the handshake
        // (and emits 'error' + 'close') when nothing listens to it, so re-emitting it would
        // leave a non-101 upgrade stuck in CONNECTING forever
        const socket = this.socket;
        const events = ['error', 'upgrade', 'message', 'open', 'ping', 'pong'];
        for (const event of events) {
            socket.on(event, (...args) => this.emit(event, ...args));
        }
        // After the underlying WebSocket closes (remotely or locally), forward 'close' first
        // and then detach all forwarding listeners so the closed socket does not retain them.
        socket.on('close', (...args) => {
            this.emit('close', ...args);
            if (socket.readyState === WebSocket.CLOSED) {
                socket.removeAllListeners();
            }
        });
    }
    async close() {
        const socket = this.socket;
        if (!socket) {
            return;
        }
        if (socket.readyState === WebSocket.CLOSED) {
            socket.removeAllListeners();
            if (this.socket === socket) {
                this.socket = null;
            }
            return;
        }
        await new Promise((resolve, reject) => {
            const cleanup = () => {
                clearTimeout(graceTimer);
                socket.off('close', finish);
            };
            const finish = () => {
                cleanup();
                resolve();
            };
            const tryClose = (method) => {
                try {
                    socket[method]();
                }
                catch (err) {
                    cleanup();
                    reject(err);
                    // without this the connection stays open, and the next one can't start
                    if (method === 'close') {
                        try {
                            socket.terminate();
                        }
                        catch {
                            // the caller already gets the first error
                        }
                    }
                    return;
                }
                if (socket.readyState === WebSocket.CLOSED) {
                    finish();
                }
            };
            // ws waits 30s for a peer's close frame before force-closing; on a half-open
            // TCP connection that stalls end()/reconnect for 30s. Terminate after a short grace window.
            const graceTimer = setTimeout(() => tryClose('terminate'), CLOSE_GRACE_MS);
            graceTimer.unref?.();
            socket.once('close', finish);
            tryClose('close');
        });
        socket.removeAllListeners();
        if (this.socket === socket) {
            this.socket = null;
        }
    }
    send(str, cb) {
        if (!this.socket) {
            cb?.(new Error('WebSocket is not open'));
            return false;
        }
        this.socket.send(str, cb);
        return true;
    }
}
