import { expandAppStateKeys as coreExpandAppStateKeys } from 'baileys-core';
import { hkdfSync } from 'crypto';
import { hkdf } from './crypto.js';
import { LT_HASH_ANTI_TAMPERING } from './lt-hash.js';
const APP_STATE_KEY_INFO = { info: 'WhatsApp Mutation Keys' };
const LT_HASH_BYTES = 128;
const LT_HASH_INFO = 'WhatsApp Patch Integrity';
const expandWithCore = (keydata) => {
    const keys = coreExpandAppStateKeys(keydata);
    try {
        return {
            indexKey: keys.indexKey,
            valueEncryptionKey: keys.valueEncryptionKey,
            valueMacKey: keys.valueMacKey,
            snapshotMacKey: keys.snapshotMacKey,
            patchMacKey: keys.patchMacKey
        };
    }
    finally {
        keys.free();
    }
};
export const expandAppStateKeysWithHkdf = (keydata) => {
    const expanded = hkdf(keydata, 160, APP_STATE_KEY_INFO);
    // Slice into dedicated 32-byte plain Uint8Arrays to match baileys-core.
    return {
        indexKey: expanded.slice(0, 32),
        valueEncryptionKey: expanded.slice(32, 64),
        valueMacKey: expanded.slice(64, 96),
        snapshotMacKey: expanded.slice(96, 128),
        patchMacKey: expanded.slice(128, 160)
    };
};
export const expandAppStateMutationKeys = process.versions.bun
    ? expandAppStateKeysWithHkdf
    : expandWithCore;
export const expandAppStateValueMacKey = (bytes) => {
    if (process.versions.bun) {
        return Buffer.from(hkdf(bytes, 160, APP_STATE_KEY_INFO).subarray(64, 96));
    }
    const expanded = coreExpandAppStateKeys(bytes);
    try {
        return Buffer.from(expanded.valueMacKey);
    }
    finally {
        expanded.free();
    }
};
const applyLtHashItems = (out, items, sign) => {
    for (let k = 0; k < items.length; k++) {
        const item = items[k];
        if (!(item instanceof Uint8Array) || item.length === 0) {
            return false;
        }
        const expanded = new DataView(hkdfSync('sha256', item, '', LT_HASH_INFO, LT_HASH_BYTES));
        for (let i = 0; i < LT_HASH_BYTES; i += 2) {
            out.setUint16(i, (out.getUint16(i, true) + sign * expanded.getUint16(i, true)) & 0xffff, true);
        }
    }
    return true;
};
const bunLtHashSubtractThenAdd = (base, subtract, add) => {
    if (base instanceof Uint8Array && base.length === LT_HASH_BYTES && Array.isArray(subtract) && Array.isArray(add)) {
        try {
            const out = new Uint8Array(base);
            const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
            if (applyLtHashItems(view, subtract, -1) && applyLtHashItems(view, add, 1)) {
                return out;
            }
        }
        catch {
            // Fall back to the core on any runtime crypto failure.
        }
    }
    return LT_HASH_ANTI_TAMPERING.subtractThenAdd(base, subtract, add);
};
const coreLtHashSubtractThenAdd = (base, subtract, add) => LT_HASH_ANTI_TAMPERING.subtractThenAdd(base, subtract, add);
export const ltHashSubtractThenAdd = process.versions.bun && typeof hkdfSync === 'function' ? bunLtHashSubtractThenAdd : coreLtHashSubtractThenAdd;
