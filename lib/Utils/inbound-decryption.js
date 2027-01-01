import { flushEvents } from './flush-events.js';
import { undatedIdentities } from './key-requests.js';
/** The decryption that the options of a `decryptMessage` or `decryptGroupMessage` call belong to. */
export const inboundDecryptions = new WeakMap();
/** Only the built-in migration accepts the message's lifetime. Keep calls to custom repositories unchanged. */
export const inboundMigrations = new WeakSet();
const MAX_OPEN_MESSAGE_WAIT_MS = 2000;
/** Total grace period for a message whose key has been consumed, including transport shutdown. */
const MAX_USED_MESSAGE_WAIT_MS = 60000;
const receivers = new WeakMap();
const receiverRefs = (creds) => {
    const group = receivers.get(creds);
    return group && (Array.isArray(group) ? group : [group]);
};
export const receiverFor = (creds, ev) => {
    const group = receiverRefs(creds);
    if (!group)
        return;
    for (const ref of group) {
        const receiver = ref.deref();
        if (receiver?.ev === ev)
            return receiver;
    }
};
/** The set of messages in progress also holds the state of a close, only while needed. */
export class InboundReceiver extends Set {
    constructor(creds, ev, logger) {
        super();
        this.creds = creds;
        this.ev = ev;
        this.logger = logger;
        this.isDestroyed = false;
        const group = receiverRefs(creds);
        const ref = new WeakRef(this);
        const live = group?.filter(other => other.deref());
        receivers.set(creds, live?.length ? [...live, ref] : ref);
    }
    hasMessages() {
        return !!(this.size || this.overdue?.size);
    }
    hasPending() {
        return this.hasMessages() || (this.deadline !== undefined && this.ev.isBuffering());
    }
    release(message) {
        if (!this.delete(message))
            this.overdue?.delete(message);
        else if (!this.size)
            this.onMessagesDone?.();
        if (!this.hasMessages())
            this.saved?.();
        this.checkDelivered();
    }
    /** Lets waiting sockets go on when nothing is left to deliver. Held events count too, so it is asked again after they are sent. */
    checkDelivered() {
        if (this.waiters && !this.hasPending())
            this.releaseReplacements();
    }
    /** how much longer a socket that is being destroyed may still deliver messages, and `otherwise` for any other */
    getTimeLeft(otherwise = 0) {
        return this.deadline === undefined ? otherwise : this.deadline - performance.now();
    }
    beginDestroy(releaseBufferedEvents) {
        this.deadline = performance.now() + MAX_USED_MESSAGE_WAIT_MS;
        if (!this.hasMessages())
            return;
        // Application end handlers can await end() while this close is still in progress. `finish` may only come after
        // them, so this must not depend on it.
        this.saving = new Promise(resolve => {
            this.saved = () => {
                clearTimeout(timer);
                this.saving = this.saved = undefined;
                releaseBufferedEvents();
                resolve();
            };
            const timer = setTimeout(this.saved, MAX_USED_MESSAGE_WAIT_MS);
        });
    }
    endConnection() {
        if (!this.size)
            return this.finish();
        const remaining = this.getTimeLeft(MAX_OPEN_MESSAGE_WAIT_MS);
        if (remaining <= 0)
            return this.finish();
        return this.waitForMessages(Math.min(remaining, MAX_OPEN_MESSAGE_WAIT_MS), this.finish);
    }
    waitForMessages(timeout, done) {
        return new Promise(resolve => {
            const finish = () => {
                clearTimeout(timer);
                this.onMessagesDone = undefined;
                resolve(done.call(this));
            };
            const timer = setTimeout(finish, timeout);
            this.onMessagesDone = finish;
        });
    }
    releaseReplacements() {
        const { waiters } = this;
        if (!waiters?.size)
            return;
        this.waiters = undefined;
        flushEvents(this.ev, this.logger);
        for (const done of waiters)
            done(this);
    }
    finishDelivery() {
        if (this.size) {
            this.logger.warn({ messages: this.size }, 'message keys were still being saved at socket destruction');
            this.clear();
        }
        this.saved?.();
        this.releaseReplacements();
        const others = receiverRefs(this.creds)?.filter(ref => ref.deref() !== this);
        if (others?.length)
            receivers.set(this.creds, others.length === 1 ? others[0] : others);
        else
            receivers.delete(this.creds);
    }
    finish() {
        if (this.size) {
            this.logger.warn({ messages: this.size }, 'messages took too long to finish before the connection closed');
        }
        // A disconnect can leave work on a reusable socket. Only destruction waits for it again.
        if (this.deadline === undefined) {
            if (!this.size)
                return;
            this.overdue ?? (this.overdue = new Set());
            for (const message of this)
                this.overdue.add(message);
            this.clear();
            return;
        }
        // Once the ordinary wait ends, only messages whose keys are being saved need this socket.
        this.isDestroyed = true;
        for (const message of this)
            if (!message.hasUsedKey)
                this.delete(message);
        if (this.overdue) {
            for (const message of this.overdue)
                if (message.hasUsedKey)
                    this.add(message);
            this.overdue = undefined;
        }
        const remaining = this.getTimeLeft();
        if (this.size && remaining > 0)
            return this.waitForMessages(remaining, this.finishDelivery);
        this.finishDelivery();
    }
}
/** Wait only for other sockets. A reconnect on the same socket keeps its own receive queue. */
export const waitForDelivery = (creds, ev, connect) => {
    const group = receiverRefs(creds);
    if (!group)
        return;
    const waiting = new Set();
    for (const ref of group) {
        const receiver = ref.deref();
        if (receiver && receiver.ev !== ev && receiver.hasPending())
            waiting.add(receiver);
    }
    if (!waiting.size)
        return;
    const cancel = () => {
        clearTimeout(timer);
        for (const receiver of waiting)
            receiver.waiters?.delete(done);
        waiting.clear();
    };
    const resume = () => {
        cancel();
        connect();
    };
    const done = (receiver) => {
        if (waiting.delete(receiver) && !waiting.size)
            resume();
    };
    // another socket may have begun its own wait for saved keys earlier or later than this one
    const getWait = (otherwise) => Math.ceil(Math.max(...Array.from(waiting, receiver => receiver.getTimeLeft(otherwise))));
    const expire = () => {
        const left = getWait();
        if (left > 0)
            timer = setTimeout(expire, left);
        else
            resume();
    };
    let timer = setTimeout(expire, getWait(MAX_USED_MESSAGE_WAIT_MS));
    for (const receiver of waiting) {
        receiver.waiters ?? (receiver.waiters = new Set());
        receiver.waiters.add(done);
    }
    return cancel;
};
const stop = () => new Error('The socket was destroyed before the message was decrypted');
/** Throws if the message is left to the next socket. */
export const stopIfLeft = (inbound) => {
    if (inbound.hasUsedKey)
        return;
    inbound.isStopped || (inbound.isStopped = inbound.isLeftToNextSocket());
    if (inbound.isStopped)
        throw stop();
};
class DestroyGuardedSignalStore {
    constructor(base, inbound) {
        this.base = base;
        this.inbound = inbound;
    }
    getLocalIdentity() {
        return this.base.getLocalIdentity();
    }
    async loadSession(id) {
        const session = await this.base.loadSession(id);
        stopIfLeft(this.inbound);
        return session;
    }
    loadIdentity(id) {
        return this.base.loadIdentity(id);
    }
    loadPreKey(id) {
        return this.base.loadPreKey(id);
    }
    loadSignedPreKey(id) {
        return this.base.loadSignedPreKey(id);
    }
    async loadSenderKey(id) {
        const key = await this.base.loadSenderKey(id);
        stopIfLeft(this.inbound);
        return key;
    }
    async transaction(records, work) {
        const { inbound } = this;
        const done = await this.base.transaction(records, async () => {
            try {
                return { result: await work() };
            }
            catch (error) {
                if (!inbound.isStopped)
                    throw error;
            }
        });
        if (!done)
            throw stop();
        return done.result;
    }
    commit(writes) {
        stopIfLeft(this.inbound);
        this.inbound.hasUsedKey = true;
        if (this.inbound.isOffline && writes.identities) {
            for (const id in writes.identities)
                undatedIdentities.add(writes.identities[id]);
        }
        return this.base.commit(writes);
    }
}
/**
 * The store for one received message, which stops its decryption when the socket is destroyed. A read may have waited
 * past that, so each one is followed by a check. Nothing else may use this store.
 */
export const stopWhenDestroyed = (store, inbound) => new DestroyGuardedSignalStore(store, inbound);
