/** Only while a request of these credentials is open: which identities were seen, and when */
const openRequests = new WeakMap();
/** Orders the requests and the messages. It is not a time, which the system can change. */
let order = 0;
/** The request that an answer, or the keys of one device in it, belongs to */
export const keyRequests = new WeakMap();
const nameOf = (identity) => Buffer.from(identity.subarray(-32)).toString('base64');
export const endKeyRequest = (answer, request = keyRequests.get(answer)) => {
    if (!request || !keyRequests.delete(answer))
        return;
    const open = openRequests.get(request.creds);
    if (!--open.count)
        openRequests.delete(request.creds);
};
/** Asks for keys. The request is open until `parseAndInjectE2ESessions` is done with the answer. */
export const askForKeys = async (creds, ask) => {
    const open = openRequests.get(creds) ?? { count: 0, seen: new Map() };
    open.count++;
    openRequests.set(creds, open);
    const request = { creds, order: ++order };
    // stands for the answer until there is one
    keyRequests.set(request, request);
    try {
        const answer = await ask();
        keyRequests.set(answer, request);
        keyRequests.delete(request);
        return answer;
    }
    catch (error) {
        endKeyRequest(request);
        throw error;
    }
};
/** Identities about to be saved that say nothing about now: from a message sent while we were offline, or an answer */
export const undatedIdentities = new WeakSet();
/** Notes that a device has this identity: it has just sent it, or `request` has given it. */
export const seeIdentity = (creds, identity, request) => {
    const seen = openRequests.get(creds)?.seen;
    if (!seen || (!request && undatedIdentities.has(identity)))
        return;
    const name = nameOf(identity);
    seen.set(name, Math.max(seen.get(name) ?? 0, request?.order ?? ++order));
};
/** Whether a device has sent this identity, or a later request has given it, since `request` */
export const isNewerThan = (request, identity) => (openRequests.get(request.creds)?.seen.get(nameOf(identity)) ?? 0) > request.order;
