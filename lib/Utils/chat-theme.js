import { Boom } from '@hapi/boom';
import { promises as fs } from 'fs';
import { proto } from 'protococktail';
import { isJidGroup, isJidNewsletter, isJidStatusBroadcast, isLidUser, isPnUser, jidNormalizedUser } from '../WABinary/index.js';
import { toNumber } from './generics.js';
import { normalizeMessageContent } from './messages.js';
import { encryptedStream } from './messages-media.js';
const CHAT_THEME_SETTING = proto.Message.ProtocolMessage.Type.CHAT_THEME_SETTING;
/** Android ignores a theme dated further ahead of its clock than this */
const MAX_FUTURE_MS = 5 * 60 * 1000;
const invalidTheme = (message, data) => new Boom(message, { statusCode: 400, data });
/** `#RRGGBB` or `#RRGGBBAA` to the ARGB number of the protobuf */
const toArgb = (color, opaque) => {
    const hex = typeof color === 'string' ? /^#([\da-f]{6})([\da-f]{2})?$/i.exec(color) : null;
    if (!hex) {
        throw invalidTheme('Chat theme colors must look like #RRGGBB or #RRGGBBAA', { color });
    }
    return parseInt((opaque ? 'ff' : (hex[2] ?? 'ff')) + hex[1], 16);
};
const toHex = (argb) => {
    const hex = (argb >>> 0).toString(16).padStart(8, '0');
    const alpha = hex.slice(0, 2);
    return `#${hex.slice(2)}${alpha === 'ff' ? '' : alpha}`;
};
const toPair = (color) => typeof color === 'object' && color ? color : { light: color, dark: color };
const checkDim = (dim) => {
    if (dim === undefined) {
        return {};
    }
    if (typeof dim !== 'number' || !(dim >= 0 && dim <= 1)) {
        throw invalidTheme('The dim level of a chat theme must be between 0 and 1', { dim });
    }
    return { dimLevel: dim };
};
const checkId = (id) => {
    if (typeof id !== 'string' || !id) {
        throw invalidTheme('A stock or animated wallpaper needs an id');
    }
    return id;
};
const uploadWallpaper = async (image, options) => {
    const { mediaKey, encFilePath, fileEncSha256, fileSha256 } = await encryptedStream(image, 'chat-wallpaper-image', {
        logger: options.logger,
        opts: options.options
    });
    try {
        const { directPath } = await options.upload(encFilePath, {
            fileEncSha256B64: fileEncSha256.toString('base64'),
            mediaType: 'chat-wallpaper-image',
            timeoutMs: options.mediaUploadTimeoutMs
        });
        // unlike other media, the message has no field for a URL
        if (!directPath) {
            throw new Boom('the wallpaper upload returned no directPath', { statusCode: 500 });
        }
        return { directPath, mediaKey, fileEncSha256, fileSha256 };
    }
    finally {
        await fs.unlink(encFilePath).catch(err => options.logger?.warn({ err }, 'failed to remove tmp file'));
    }
};
const buildWallpaper = async (wallpaper, options) => {
    switch (wallpaper.type) {
        case 'default':
            return { defaultWallpaper: wallpaper.doodle === undefined ? {} : { isDoodleEnabled: wallpaper.doodle } };
        case 'solid': {
            const color = toPair(wallpaper.color);
            // phones only use a doodle color when both are there
            const doodle = wallpaper.doodleColor === undefined ? undefined : toPair(wallpaper.doodleColor);
            return {
                solidColor: {
                    backgroundLightArgb: toArgb(color.light, true),
                    backgroundDarkArgb: toArgb(color.dark, true),
                    ...(wallpaper.doodle === undefined ? {} : { isDoodleEnabled: wallpaper.doodle }),
                    ...(doodle
                        ? { doodleLightArgb: toArgb(doodle.light, false), doodleDarkArgb: toArgb(doodle.dark, false) }
                        : {})
                }
            };
        }
        case 'stock':
            return { stockImage: { stockImageId: checkId(wallpaper.id), ...checkDim(wallpaper.dim) } };
        case 'animated':
            return { animatedWallpaper: { animatedWallpaperId: checkId(wallpaper.id), ...checkDim(wallpaper.dim) } };
        case 'custom': {
            // before the upload, so a wrong value does not cost one
            const dim = checkDim(wallpaper.dim);
            return { customImage: { ...(await uploadWallpaper(wallpaper.image, options)), ...dim } };
        }
        default:
            throw invalidTheme('Unknown chat theme wallpaper type', { wallpaper });
    }
};
/**
 * Builds the message that sets or removes the theme everyone in a chat sees. The rules come from WhatsApp for
 * Android: WhatsApp Web can neither send nor show these.
 */
export const prepareChatThemeMessage = async (theme, options) => {
    const { jid } = options;
    if (jid && !isThemeableChat(jid)) {
        throw invalidTheme('A chat theme can only be set in a group or a private chat', { jid });
    }
    const chatThemeSetting = { settingTimestampMs: Date.now() };
    if (theme === false) {
        chatThemeSetting.clearTheme = true;
    }
    else {
        if (typeof theme !== 'object' || (!theme.colorScheme && !theme.wallpaper)) {
            throw invalidTheme('A chat theme needs a colorScheme or a wallpaper. Pass false to remove the theme');
        }
        if (theme.colorScheme) {
            chatThemeSetting.colorSchemeId = theme.colorScheme;
        }
        if (theme.wallpaper) {
            Object.assign(chatThemeSetting, await buildWallpaper(theme.wallpaper, options));
            // an upload can take a while, and the newest theme wins
            chatThemeSetting.settingTimestampMs = Date.now();
        }
    }
    return { type: CHAT_THEME_SETTING, chatThemeSetting };
};
/** Android drops a theme in any other kind of chat */
const isThemeableChat = (jid) => !isJidNewsletter(jid) &&
    !isJidStatusBroadcast(jid) &&
    (isJidGroup(jid) || isLidUser(jid) || isPnUser(jidNormalizedUser(jid)));
const readWallpaper = (setting) => {
    const { defaultWallpaper, solidColor, stockImage, customImage, animatedWallpaper } = setting;
    const doodle = (enabled) => (typeof enabled === 'boolean' ? { doodle: enabled } : {});
    const dim = (level) => typeof level === 'number' && !Number.isNaN(level) ? { dim: Math.min(1, Math.max(0, level)) } : {};
    if (defaultWallpaper) {
        return { type: 'default', ...doodle(defaultWallpaper.isDoodleEnabled) };
    }
    if (typeof solidColor?.backgroundLightArgb === 'number' && typeof solidColor.backgroundDarkArgb === 'number') {
        const { doodleLightArgb, doodleDarkArgb } = solidColor;
        return {
            type: 'solid',
            // phones always draw the background opaque
            color: {
                light: toHex(solidColor.backgroundLightArgb | 0xff000000),
                dark: toHex(solidColor.backgroundDarkArgb | 0xff000000)
            },
            ...doodle(solidColor.isDoodleEnabled),
            ...(typeof doodleLightArgb === 'number' && typeof doodleDarkArgb === 'number'
                ? { doodleColor: { light: toHex(doodleLightArgb), dark: toHex(doodleDarkArgb) } }
                : {})
        };
    }
    if (stockImage?.stockImageId) {
        return { type: 'stock', id: stockImage.stockImageId, ...dim(stockImage.dimLevel) };
    }
    if (animatedWallpaper?.animatedWallpaperId) {
        return { type: 'animated', id: animatedWallpaper.animatedWallpaperId, ...dim(animatedWallpaper.dimLevel) };
    }
    if (customImage?.directPath && customImage.mediaKey?.length) {
        const { directPath, mediaKey, fileSha256 } = customImage;
        return { type: 'custom', media: { directPath, mediaKey, fileSha256 }, ...dim(customImage.dimLevel) };
    }
};
/**
 * Reads the theme change in a message, with the checks Android makes before it applies one. Whether the author may
 * change the group's info is not checked, as that needs the group's metadata.
 *
 * @param message - the message
 * @param meId - your JID, the author of messages you sent
 * @returns the change, or `undefined` if the message has none that phones would apply
 */
export const getChatThemeChange = ({ key, message }, meId) => {
    const protocolMsg = normalizeMessageContent(message)?.protocolMessage;
    const setting = protocolMsg?.chatThemeSetting;
    if (protocolMsg?.type !== CHAT_THEME_SETTING || !setting || !key.remoteJid || !isThemeableChat(key.remoteJid)) {
        return;
    }
    const timestamp = toNumber(setting.settingTimestampMs);
    if (!timestamp || timestamp > Date.now() + MAX_FUTURE_MS) {
        return;
    }
    let theme = null;
    if (!setting.clearTheme) {
        const wallpaper = readWallpaper(setting);
        if (!setting.colorSchemeId && !wallpaper) {
            return;
        }
        theme = {
            ...(setting.colorSchemeId ? { colorScheme: setting.colorSchemeId } : {}),
            ...(wallpaper ? { wallpaper } : {})
        };
    }
    const author = key.participant || (key.fromMe ? meId : key.remoteJid);
    const authorAlt = key.participant ? key.participantAlt : key.fromMe ? undefined : key.remoteJidAlt;
    return {
        id: jidNormalizedUser(key.remoteJid),
        theme,
        timestamp,
        ...(author ? { author: jidNormalizedUser(author) } : {}),
        ...(authorAlt ? { authorAlt: jidNormalizedUser(authorAlt) } : {})
    };
};
