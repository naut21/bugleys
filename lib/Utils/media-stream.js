import { Boom } from '@hapi/boom';
import { addAbortSignal } from 'stream';
import { getStream } from './messages-media.js';
/** The bytes of a chunk. A stream of the caller can give strings or other byte views, not only Buffers */
export const chunkToBuffer = (chunk) => Buffer.isBuffer(chunk)
    ? chunk
    : ArrayBuffer.isView(chunk)
        ? Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
        : Buffer.from(chunk);
/**
 * Reads media in chunks, and stops when it is over `maxBytes`. A download is also held to `maxContentLength`,
 * as `encryptedStream` does. The signal ends the read even while the source gives nothing.
 */
export async function* readChunks(media, opts, maxBytes = Infinity) {
    const { stream, type } = await getStream(media, opts);
    if (opts?.signal) {
        addAbortSignal(opts.signal, stream);
    }
    const limit = Math.min(maxBytes, (type === 'remote' && opts?.maxContentLength) || Infinity);
    let length = 0;
    try {
        for await (const chunk of stream) {
            const data = chunkToBuffer(chunk);
            length += data.length;
            if (length > limit) {
                throw new Boom(`content length exceeded: the media is over ${limit} bytes`, { statusCode: 413 });
            }
            yield data;
        }
    }
    finally {
        stream.destroy();
    }
}
