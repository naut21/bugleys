import { isJidGroup } from '../WABinary/index.js';
import { normalizeUserJid } from './user-jid.js';
export const isCommunityGroupJid = (id) => typeof id === 'string' && !!isJidGroup(id) && /^\d+(?:-\d+)?@g\.us$/.test(id);
// WAWebMexCommunityOwnerUpdateNotificationHandler accepts either user.jid or the older user_jid.
export const communityOwnerUpdate = (data) => {
    const payload = data.xwa2_notify_group_on_participants_roles_change;
    if (!isCommunityGroupJid(payload?.id))
        return;
    const time = Number(payload.update_time);
    if (!Number.isSafeInteger(time) || time <= 0)
        return;
    const role = Array.isArray(payload.role_updates) ? payload.role_updates[0] : undefined;
    if (role?.new_role !== 'SUPERADMIN_MEMBER')
        return;
    const owner = normalizeUserJid(role.user?.jid || role.user_jid);
    if (!owner)
        return;
    const author = normalizeUserJid(payload.updated_by?.id);
    const authorPn = normalizeUserJid(payload.updated_by?.pn);
    return {
        timestamp: Math.floor(time / 1000),
        id: payload.id,
        owner,
        ...(author ? { author } : {}),
        ...(authorPn ? { authorPn } : {})
    };
};
