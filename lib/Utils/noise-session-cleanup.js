/** Internal hook for socket cleanup, outside the public handler API. */
export const CLOSE_NOISE = Symbol('closeNoise');
export const drainNoiseFrames = (handler) => handler[CLOSE_NOISE]?.('drain');
export const releaseNoiseSession = (handler) => handler?.[CLOSE_NOISE]?.('release');
