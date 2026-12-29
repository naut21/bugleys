import { captureRejectionSymbol, EventEmitter } from 'events';
import { URL } from 'url';
/**
 * The attributes that `CB:` listeners look at, by stanza tag, with '' for the first child. Only names with these have to
 * be made for a frame. All sockets share it, as they listen to nearly the same, and nothing is taken out again: one too
 * many only means that a few names are made for nothing. So that it can't grow forever, it is given up when there are
 * more than any bot needs, and every name is made from then on.
 */
const watchedAttributes = new Map();
let watchedCount = 0;
const MAX_WATCHED = 1000;
/** True once there were more, so that a frame needs all its names */
export let isEveryNameWatched = false;
const NO_ATTRIBUTES = new Set();
const noteListener = (event) => {
    if (isEveryNameWatched || typeof event !== 'string' || !event.startsWith('CB:'))
        return;
    // CB:tag,attribute:value,child
    const tagEnd = event.indexOf(',');
    if (tagEnd < 0)
        return;
    const tag = event.slice(3, tagEnd);
    const name = /[^:,]*/.exec(event.slice(tagEnd + 1))[0];
    const attributes = watchedAttributes.get(tag) ?? new Set();
    if (attributes.has(name))
        return;
    watchedAttributes.set(tag, attributes.add(name));
    if (++watchedCount > MAX_WATCHED) {
        isEveryNameWatched = true;
        watchedAttributes.clear();
    }
};
/** The attributes of this stanza that a `CB:` listener may look at. `undefined` if it can be any. */
export const getWatchedAttributes = (tag) => {
    // a listener's name doesn't tell where a tag with a comma ends
    if (isEveryNameWatched || tag.includes(','))
        return undefined;
    return watchedAttributes.get(tag) ?? NO_ATTRIBUTES;
};
export class AbstractSocketClient extends EventEmitter {
    constructor(url, config) {
        super({ captureRejections: true });
        this.url = url;
        this.config = config;
        this.setMaxListeners(0);
    }
    // `once` and `prependOnceListener` go through these too
    on(event, listener) {
        noteListener(event);
        return super.on(event, listener);
    }
    addListener(event, listener) {
        noteListener(event);
        return super.addListener(event, listener);
    }
    prependListener(event, listener) {
        noteListener(event);
        return super.prependListener(event, listener);
    }
    [captureRejectionSymbol](err, event) {
        if (this.onListenerError) {
            this.onListenerError(err, event);
        }
        else {
            this.emit('error', err);
        }
    }
}
