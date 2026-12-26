import * as constants from './constants.js';
import { jidDecode } from './jid-utils.js';
const AD_JID_SERVERS = new Set(['s.whatsapp.net', 'lid', 'hosted', 'hosted.lid']);
const AD_DEVICE_REGEX = /^(?:0|[1-9]\d{0,2})$/;
const getLosslessJid = (str) => {
    const decoded = jidDecode(str);
    if (!decoded) {
        return undefined;
    }
    const { user, server, device } = decoded;
    const sepIdx = str.indexOf('@');
    if (!server || str.indexOf('@', sepIdx + 1) !== -1) {
        return undefined;
    }
    if (device === undefined) {
        return `${user}@${server}` === str ? decoded : undefined;
    }
    if (!AD_JID_SERVERS.has(server)) {
        return undefined;
    }
    const userCombined = str.slice(0, sepIdx);
    const parts = userCombined.split(':');
    if (parts.length !== 2 || parts[0].includes('_') || !AD_DEVICE_REGEX.test(parts[1]) || device > 255) {
        return undefined;
    }
    return decoded;
};
const FIRST_SCRATCH_BYTES = 4 * 1024;
const MAX_KEPT_SCRATCH_BYTES = 64 * 1024;
let scratch;
const typedArrayLength = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(Uint8Array.prototype), 'length').get;
const countBytes = (bytes) => typedArrayLength.call(bytes);
const packNibble = (char) => {
    switch (char) {
        case '-':
            return 10;
        case '.':
            return 11;
        case '\0':
            return 15;
        default:
            if (char >= '0' && char <= '9') {
                return char.charCodeAt(0) - '0'.charCodeAt(0);
            }
            throw new Error(`invalid byte for nibble "${char}"`);
    }
};
const packHex = (char) => {
    if (char >= '0' && char <= '9') {
        return char.charCodeAt(0) - '0'.charCodeAt(0);
    }
    if (char >= 'A' && char <= 'F') {
        return 10 + char.charCodeAt(0) - 'A'.charCodeAt(0);
    }
    if (char >= 'a' && char <= 'f') {
        return 10 + char.charCodeAt(0) - 'a'.charCodeAt(0);
    }
    if (char === '\0') {
        return 15;
    }
    throw new Error(`Invalid hex char "${char}"`);
};
const isNibbleCode = (code) => (code >= 48 && code <= 57) || code === 45 || code === 46;
const isHexCode = (code) => (code >= 48 && code <= 57) || (code >= 65 && code <= 70);
const isPackable = (str, maxLength, test) => {
    if (str.length > maxLength) {
        return false;
    }
    for (let i = 0; i < str.length; i++) {
        if (!test(str.charCodeAt(i))) {
            return false;
        }
    }
    return true;
};
class NodeWriter {
    constructor(memory, tables) {
        this.memory = memory;
        this.tables = tables;
        this.length = 0;
    }
    get written() {
        return this.memory.subarray(0, this.length);
    }
    release() {
        if (this.memory.length <= MAX_KEPT_SCRATCH_BYTES) {
            scratch = this.memory;
        }
    }
    reserve(count) {
        const needed = this.length + count;
        if (needed > this.memory.length) {
            const larger = Buffer.allocUnsafeSlow(Math.max(needed, this.memory.length * 2));
            larger.set(this.written);
            this.memory = larger;
        }
    }
    pushByte(value) {
        if (this.length === this.memory.length) {
            this.reserve(1);
        }
        this.memory[this.length] = value;
        this.length++;
    }
    pushInt(value, bytes) {
        for (let i = bytes - 1; i >= 0; i--) {
            this.pushByte(value >> (i * 8));
        }
    }
    writeByteLength(length) {
        const { TAGS } = this.tables;
        if (length >= 4294967296) {
            throw new Error('string too large to encode: ' + length);
        }
        if (length >= 1 << 20) {
            this.pushByte(TAGS.BINARY_32);
            this.pushInt(length, 4);
        }
        else if (length >= 256) {
            this.pushByte(TAGS.BINARY_20);
            this.pushInt(length, 3);
        }
        else {
            this.pushByte(TAGS.BINARY_8);
            this.pushByte(length);
        }
    }
    writeBytes(bytes) {
        this.writeByteLength(countBytes(bytes));
        const count = countBytes(bytes);
        this.reserve(count);
        this.memory.set(bytes, this.length);
        this.length += count;
    }
    writeStringRaw(str) {
        this.writeBytes(Buffer.from(str, 'utf-8'));
    }
    writeJid({ domainType, device, user, server }) {
        const { TAGS } = this.tables;
        if (typeof device !== 'undefined') {
            this.pushByte(TAGS.AD_JID);
            this.pushByte(domainType || 0);
            this.pushByte(device || 0);
            this.writeString(user);
        }
        else {
            this.pushByte(TAGS.JID_PAIR);
            if (user.length) {
                this.writeString(user);
            }
            else {
                this.pushByte(TAGS.LIST_EMPTY);
            }
            this.writeString(server);
        }
    }
    writePackedBytes(str, tag, pack) {
        this.pushByte(tag);
        this.pushByte(Math.ceil(str.length / 2) | (str.length % 2 ? 128 : 0));
        for (let i = 0; i < str.length; i += 2) {
            this.pushByte((pack(str[i]) << 4) | pack(str[i + 1] ?? '\0'));
        }
    }
    writeString(str) {
        const { TAGS, TOKEN_MAP } = this.tables;
        if (str === undefined || str === null) {
            this.pushByte(TAGS.LIST_EMPTY);
            return;
        }
        if (str === '') {
            this.writeStringRaw(str);
            return;
        }
        const tokenIndex = Object.prototype.hasOwnProperty.call(TOKEN_MAP, str) ? TOKEN_MAP[str] : undefined;
        if (tokenIndex) {
            if (typeof tokenIndex.dict === 'number') {
                this.pushByte(TAGS.DICTIONARY_0 + tokenIndex.dict);
            }
            this.pushByte(tokenIndex.index);
        }
        else if (typeof str !== 'string') {
            throw new TypeError('Invalid node: tag must be a string');
        }
        else if (isPackable(str, TAGS.PACKED_MAX, isNibbleCode)) {
            this.writePackedBytes(str, TAGS.NIBBLE_8, packNibble);
        }
        else if (isPackable(str, TAGS.PACKED_MAX, isHexCode)) {
            this.writePackedBytes(str, TAGS.HEX_8, packHex);
        }
        else {
            const decodedJid = getLosslessJid(str);
            if (decodedJid) {
                this.writeJid(decodedJid);
            }
            else {
                this.writeStringRaw(str);
            }
        }
    }
    writeListStart(listSize) {
        const { TAGS } = this.tables;
        if (listSize === 0) {
            this.pushByte(TAGS.LIST_EMPTY);
        }
        else if (listSize < 256) {
            this.pushByte(TAGS.LIST_8);
            this.pushByte(listSize);
        }
        else {
            this.pushByte(TAGS.LIST_16);
            this.pushInt(listSize, 2);
        }
    }
    writeNode({ tag, attrs, content }) {
        if (!tag) {
            throw new Error('Invalid node: tag cannot be undefined');
        }
        const validAttributes = Object.keys(attrs || {}).filter(k => typeof attrs[k] !== 'undefined' && attrs[k] !== null);
        this.writeListStart(2 * validAttributes.length + 1 + (typeof content !== 'undefined' ? 1 : 0));
        this.writeString(tag);
        for (const key of validAttributes) {
            if (typeof attrs[key] === 'string') {
                this.writeString(key);
                this.writeString(attrs[key]);
            }
        }
        if (typeof content === 'string') {
            this.writeString(content);
        }
        else if (Buffer.isBuffer(content) || content instanceof Uint8Array) {
            this.writeBytes(content);
        }
        else if (Array.isArray(content)) {
            const validContent = content.filter(item => item && (item.tag || Buffer.isBuffer(item) || item instanceof Uint8Array || typeof item === 'string'));
            this.writeListStart(validContent.length);
            for (const item of validContent) {
                this.writeNode(item);
            }
        }
        else if (typeof content === 'undefined') {
        }
        else {
            throw new Error(`invalid children for header "${tag}": ${content} (${typeof content})`);
        }
    }
}
const startWriter = (tables) => {
    const memory = scratch ?? Buffer.allocUnsafeSlow(FIRST_SCRATCH_BYTES);
    scratch = undefined;
    return new NodeWriter(memory, tables);
};
const encodeInto = (node, tables, buffer) => {
    const writer = startWriter(tables);
    try {
        writer.writeNode(node);
    }
    finally {
        for (const byte of writer.written) {
            buffer.push(byte);
        }
        writer.release();
    }
    return Buffer.from(buffer);
};
export const encodeBinaryNode = (node, opts = constants, buffer) => {
    if (buffer !== undefined) {
        return encodeInto(node, opts, buffer);
    }
    const writer = startWriter(opts);
    writer.pushByte(0);
    writer.writeNode(node);
    const encoded = Buffer.from(writer.written);
    writer.release();
    return encoded;
};
