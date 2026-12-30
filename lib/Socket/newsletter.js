import { Boom } from '@hapi/boom';
import { QueryIds, XWAPaths } from '../Types/index.js';
import { generateMessageIDV2 } from '../Utils/generics.js';
import { generateProfilePicture } from '../Utils/messages-media.js';
import { getBinaryNodeChild, S_WHATSAPP_NET } from '../WABinary/index.js';
import { makeGroupsSocket } from './groups.js';
import { executeWMexQuery as genericExecuteWMexQuery } from './mex.js';
/** Reads the top-level metadata fields out of the nested objects WhatsApp replies with (WAWebMexNewsletterParseUtils) */
const parseNewsletterFields = ({ id, thread_metadata: thread, viewer_metadata: viewer }) => {
    // muting a channel is the MUTE_ADMIN_ACTIVITY setting; older replies have a `mute` field instead
    const mute = viewer?.mute ?? viewer?.settings?.find(({ type }) => type === 'MUTE_ADMIN_ACTIVITY')?.value;
    return {
        id,
        name: thread?.name?.text ?? '',
        creation_time: thread?.creation_time ? parseInt(thread.creation_time, 10) : undefined,
        description: thread?.description?.text ?? undefined,
        invite: thread?.invite ?? undefined,
        subscribers: thread?.subscribers_count ? parseInt(thread.subscribers_count, 10) : undefined,
        verification: thread?.verification ?? undefined,
        // a channel without a picture comes back with `picture: null`
        picture: thread?.picture
            ? {
                id: thread.picture.id ?? undefined,
                directPath: thread.picture.direct_path ?? undefined
            }
            : undefined,
        mute_state: mute === 'ON' || mute === 'OFF' ? mute : undefined
    };
};
const parseNewsletterCreateResponse = (response) => {
    if (!response?.id) {
        throw new Boom('Failed to create newsletter, the response has no id', { statusCode: 400, data: response });
    }
    return { owner: undefined, ...parseNewsletterFields(response) };
};
const parseNewsletterMetadata = (result) => {
    if (typeof result !== 'object' || result === null) {
        return null;
    }
    // the raw reply is kept next to the parsed fields, callers already read it
    if ('id' in result && typeof result.id === 'string') {
        return { ...result, ...parseNewsletterFields(result) };
    }
    if ('result' in result && typeof result.result === 'object' && result.result !== null && 'id' in result.result) {
        return { ...result.result, ...parseNewsletterFields(result.result) };
    }
    // invite lookups can come back with the newsletter nested under its GraphQL field name (#3174)
    for (const field of ['xwa2_newsletter', 'newsletter']) {
        const nested = result[field];
        if (typeof nested === 'object' && nested !== null && 'id' in nested && typeof nested.id === 'string') {
            return { ...nested, ...parseNewsletterFields(nested) };
        }
    }
    return null;
};
/** Accepts a whole https://whatsapp.com/channel/<code> link as well as the code */
const inviteCodeFromLink = (key) => key.trim().replace(/^(?:https?:\/\/)?(?:www\.)?whatsapp\.com\/channel\/([^/?#]+).*$/i, '$1');
export const makeNewsletterSocket = (config) => {
    const sock = makeGroupsSocket(config);
    const { authState, query, generateMessageTag } = sock;
    const executeWMexQuery = (variables, queryId, dataPath) => {
        return genericExecuteWMexQuery(variables, queryId, dataPath, query, generateMessageTag);
    };
    const newsletterUpdate = async (jid, updates) => {
        const variables = {
            newsletter_id: jid,
            updates: {
                ...updates,
                settings: null
            }
        };
        return executeWMexQuery(variables, QueryIds.UPDATE_METADATA, 'xwa2_newsletter_update');
    };
    const newsletterMetadata = async (type, key) => {
        const variables = {
            fetch_creation_time: true,
            fetch_full_image: true,
            fetch_viewer_metadata: true,
            input: {
                key: type === 'invite' ? inviteCodeFromLink(key) : key,
                type: type.toUpperCase()
            }
        };
        const result = await executeWMexQuery(variables, QueryIds.METADATA, XWAPaths.xwa2_newsletter_metadata);
        return parseNewsletterMetadata(result);
    };
    /** Muting a channel turns on its MUTE_ADMIN_ACTIVITY setting (WAWebNewsletterUpdateUserSettingJob) */
    const setNewsletterMuted = (jid, muted) => {
        return executeWMexQuery({ input: { newsletter_id: jid, type: 'MUTE_ADMIN_ACTIVITY', value: muted ? 'ON' : 'OFF' } }, QueryIds.NEWSLETTER_USER_SETTING, XWAPaths.xwa2_newsletter_update_user_setting);
    };
    return Object.assign(sock, {
        newsletterCreate: async (name, description) => {
            const variables = {
                input: {
                    name,
                    description: description ?? null,
                    picture: null
                }
            };
            const rawResponse = await executeWMexQuery(variables, QueryIds.NEWSLETTER_CREATE, XWAPaths.xwa2_newsletter_create);
            return parseNewsletterCreateResponse(rawResponse);
        },
        newsletterUpdate,
        newsletterSubscribers: async (jid) => {
            const metadata = await newsletterMetadata('jid', jid);
            const subscribers = metadata?.subscribers;
            if (subscribers === undefined || Number.isNaN(subscribers)) {
                throw new Boom('Failed to read newsletter subscribers, the response has no count', {
                    statusCode: 400,
                    data: metadata
                });
            }
            return { subscribers };
        },
        newsletterMetadata,
        newsletterFollow: (jid) => {
            return executeWMexQuery({ newsletter_id: jid }, QueryIds.FOLLOW, XWAPaths.xwa2_newsletter_join_v2);
        },
        newsletterUnfollow: (jid) => {
            return executeWMexQuery({ newsletter_id: jid }, QueryIds.UNFOLLOW, XWAPaths.xwa2_newsletter_leave_v2);
        },
        newsletterMute: (jid) => {
            return setNewsletterMuted(jid, true);
        },
        newsletterUnmute: (jid) => {
            return setNewsletterMuted(jid, false);
        },
        newsletterUpdateName: async (jid, name) => {
            return await newsletterUpdate(jid, { name });
        },
        newsletterUpdateDescription: async (jid, description) => {
            return await newsletterUpdate(jid, { description });
        },
        newsletterUpdatePicture: async (jid, content) => {
            const { img } = await generateProfilePicture(content);
            return await newsletterUpdate(jid, { picture: img.toString('base64') });
        },
        newsletterRemovePicture: async (jid) => {
            return await newsletterUpdate(jid, { picture: '' });
        },
        newsletterReactMessage: async (jid, serverId, reaction) => {
            // WASmaxMessagePublishNewsletterRPC expects a message stanza ID (WAWebMsgKey.newId), not an IQ tag,
            // and reports rejections on the <ack error="..."> attribute rather than an <error> child node.
            const result = await query({
                tag: 'message',
                attrs: {
                    to: jid,
                    ...(reaction ? {} : { edit: '7' }),
                    type: 'reaction',
                    server_id: serverId,
                    id: generateMessageIDV2(authState?.creds?.me?.id)
                },
                content: [
                    {
                        tag: 'reaction',
                        attrs: reaction ? { code: reaction } : {}
                    }
                ]
            });
            if (result?.attrs?.error) {
                throw new Boom('Server rejected the newsletter reaction', {
                    statusCode: Number(result.attrs.error) || 502,
                    data: result
                });
            }
        },
        /**
         * Fetches posts of a channel, the latest ones unless a cursor is given.
         * @param after only posts after this server ID
         * @param before only posts before this server ID
         * @param since with a cursor, fetches the view and reaction counts that changed since
         * this Unix timestamp (in seconds) instead of the posts
         */
        newsletterFetchMessages: async (jid, count, since, after, before) => {
            if (after && before) {
                throw new Boom('Pass either after or before, not both', { statusCode: 400 });
            }
            if (since && !after && !before) {
                throw new Boom('Fetching updates with since needs after or before', { statusCode: 400 });
            }
            const attrs = { count: count.toString() };
            if (after) {
                attrs.after = after.toString();
            }
            else if (before) {
                attrs.before = before.toString();
            }
            // WhatsApp Web asks the server for posts (GetNewsletterMessagesRPC) and the channel
            // for updates (GetNewsletterMessageUpdatesRPC), which only answers with a cursor
            const isUpdates = typeof since === 'number' && !!(after || before);
            return query({
                tag: 'iq',
                attrs: {
                    id: generateMessageTag(),
                    type: 'get',
                    xmlns: 'newsletter',
                    to: isUpdates ? jid : S_WHATSAPP_NET
                },
                content: [
                    isUpdates
                        ? { tag: 'message_updates', attrs: { ...attrs, since: since.toString() } }
                        : { tag: 'messages', attrs: { ...attrs, type: 'jid', jid } }
                ]
            });
        },
        subscribeNewsletterUpdates: async (jid) => {
            const result = await query({
                tag: 'iq',
                attrs: {
                    id: generateMessageTag(),
                    type: 'set',
                    xmlns: 'newsletter',
                    to: jid
                },
                content: [{ tag: 'live_updates', attrs: {}, content: [] }]
            });
            const liveUpdatesNode = getBinaryNodeChild(result, 'live_updates');
            const duration = liveUpdatesNode?.attrs?.duration;
            return duration ? { duration: duration } : null;
        },
        newsletterAdminCount: async (jid) => {
            const response = await executeWMexQuery({ newsletter_id: jid }, QueryIds.NEWSLETTER_ADMIN_INFO, XWAPaths.xwa2_newsletter_admin_count);
            return response.admin_count;
        },
        newsletterAdminCapabilities: async () => {
            // null when the account manages no channel (WAWebMexFetchNewslettersAdminCapabilitiesJob)
            const channels = await executeWMexQuery({}, QueryIds.NEWSLETTERS_ADMIN_CAPABILITIES, XWAPaths.xwa2_newsletters_admin_capabilities);
            const capabilities = {};
            for (const channel of channels ?? []) {
                if (channel?.id) {
                    capabilities[channel.id] = (channel.capabilities ?? []).filter(name => name !== null);
                }
            }
            return capabilities;
        },
        newsletterChangeOwner: async (jid, newOwnerJid) => {
            await executeWMexQuery({ newsletter_id: jid, user_id: newOwnerJid }, QueryIds.NEWSLETTER_CHANGE_OWNER, XWAPaths.xwa2_newsletter_change_owner);
        },
        newsletterDemote: async (jid, userJid) => {
            await executeWMexQuery({ newsletter_id: jid, user_id: userJid }, QueryIds.NEWSLETTER_DEMOTE, XWAPaths.xwa2_newsletter_admin_demote);
        },
        newsletterDelete: async (jid) => {
            await executeWMexQuery({ newsletter_id: jid }, QueryIds.DELETE, XWAPaths.xwa2_newsletter_delete_v2);
        }
    });
};
