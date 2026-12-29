import { parseAddress, senderKeyId } from 'libsignal';
import { OnDemandLRU } from '../Utils/bounded-lru.js';
import { describeError } from '../Utils/describe-error.js';
import { isHostedLidUser, isHostedPnUser, isJidGroup, isLidUser, isPnUser, jidDecode, jidNormalizedUser } from '../WABinary/index.js';
const MAX_TRACKED_USERS = 10000;
const isLid = (jid) => !!isLidUser(jid) || !!isHostedLidUser(jid);
const isPn = (jid) => !!isPnUser(jid) || !!isHostedPnUser(jid);
/** whether both the PN and the LID of a user are in the set */
const isMapped = (users) => [...users].some(isLid) && [...users].some(isPn);
/**
 * Replaces our sender key in a group when someone who holds it should not read later messages with it,
 * or can't anymore: they left, removed the device, or reinstalled WhatsApp. The next message to the group
 * then creates a new key and sends it to every device.
 */
export const makeGroupSenderKeys = ({ keys, signalRepository, logger, getOwnJids, runForGroup }) => {
    // which groups each user holds our key in, so that a change of one user does not read the memory of every group
    const groupsByUser = new Map();
    const usersByGroup = new Map();
    /** groups whose memory changed since the start. The store may still list their older memory */
    const changedGroups = new Set();
    let loading;
    /**
     * When each device last changed (`undefined` is every device of the user), as a count of all changes.
     * A send checks the changes since the previous send, in case the index missed the group: the store
     * can't list its groups, failed, or a message was being sent at the same time.
     */
    const userChanges = new OnDemandLRU(MAX_TRACKED_USERS, {
        dispose: (changes, _, reason) => {
            if (reason === 'evict')
                lastDroppedChange = Math.max(lastDroppedChange, ...changes.values());
        }
    });
    let changeCount = 0;
    /** the newest change we no longer have details of. Groups last checked before it get a new key */
    let lastDroppedChange = 0;
    /** changed users we know only the PN or only the LID of, while a group may list them under the other one */
    const unmappedUsers = new OnDemandLRU(MAX_TRACKED_USERS, {
        dispose: (_, __, reason) => {
            if (reason === 'evict')
                lastDroppedChange = ++changeCount;
        }
    });
    const checkedChanges = new Map();
    /** groups whose key must be replaced before the next message, e.g. because the store failed to save a change */
    const unsavedGroups = new Set();
    const communityAnnounceGroups = new Set();
    /** by group, the members who left while we knew only one of their addresses */
    const unmappedDepartures = new OnDemandLRU(MAX_TRACKED_USERS, {
        dispose: (_, groupJid, reason) => {
            if (reason === 'evict')
                unsavedGroups.add(groupJid);
        }
    });
    const setGroup = (groupJid, memory) => {
        for (const user of usersByGroup.get(groupJid) ?? []) {
            const groups = groupsByUser.get(user);
            groups?.delete(groupJid);
            if (!groups?.size)
                groupsByUser.delete(user);
        }
        usersByGroup.delete(groupJid);
        const users = new Set();
        for (const [deviceJid, hasKey] of Object.entries(memory ?? {})) {
            const user = hasKey && jidNormalizedUser(deviceJid);
            if (!user)
                continue;
            users.add(user);
            const groups = groupsByUser.get(user);
            if (groups)
                groups.add(groupJid);
            else
                groupsByUser.set(user, new Set([groupJid]));
        }
        if (users.size)
            usersByGroup.set(groupJid, users);
    };
    /** call once a change of a group's `sender-key-memory` is saved */
    const onMemoryChanged = (groupJid, memory) => {
        if (!isJidGroup(groupJid))
            return;
        changedGroups.add(groupJid);
        setGroup(groupJid, memory);
    };
    const onMemoryRead = (groupJid, memory) => {
        if (isJidGroup(groupJid) && !changedGroups.has(groupJid))
            setGroup(groupJid, memory);
    };
    const loadAll = async () => {
        if (keys.list) {
            for await (const [groupJid, memory] of keys.list('sender-key-memory'))
                onMemoryRead(groupJid, memory);
        }
        else if (keys.listIds) {
            for await (const groupJid of keys.listIds('sender-key-memory')) {
                const { [groupJid]: memory } = await keys.get('sender-key-memory', [groupJid]);
                onMemoryRead(groupJid, memory);
            }
        }
    };
    const ensureLoaded = () => (loading ?? (loading = loadAll().catch(error => {
        loading = undefined; // try again next time
        throw error;
    })));
    /** every known PN and LID of the given JIDs */
    const resolveUsers = async (jids) => {
        const users = new Set();
        const { lidMapping } = signalRepository;
        for (const jid of jids) {
            const user = jidNormalizedUser(jid);
            if (!user || users.has(user))
                continue;
            users.add(user);
            try {
                const alternate = isLidUser(user) || isHostedLidUser(user)
                    ? await lidMapping.getPNForLID(user)
                    : isPnUser(user)
                        ? await lidMapping.getLIDForPN(user, { useUSync: false })
                        : null;
                if (alternate)
                    users.add(jidNormalizedUser(alternate));
            }
            catch (err) {
                logger.warn({ err: describeError(err), jid: user }, 'failed to map a group member');
            }
        }
        return users;
    };
    const readMemory = async (groupJid) => (await keys.get('sender-key-memory', [groupJid]))[groupJid];
    /** Only call this while no message to the group is being sent */
    const rotateNow = async (groupJid, shouldRotate, reason) => {
        const rotated = await keys.transaction(async () => {
            if (!shouldRotate(await readMemory(groupJid)))
                return false;
            logger.debug({ groupJid, ...reason }, 'replacing our group sender key');
            const ownKeys = {};
            for (const jid of getOwnJids()) {
                ownKeys[senderKeyId(groupJid, parseAddress(signalRepository.jidToSignalProtocolAddress(jid)))] = null;
            }
            await keys.set({ 'sender-key-memory': { [groupJid]: null }, 'sender-key': ownKeys });
            return true;
        }, `sender-key-memory:${groupJid}`);
        if (rotated) {
            unsavedGroups.delete(groupJid);
            unmappedDepartures.delete(groupJid);
            onMemoryChanged(groupJid, null);
        }
    };
    const rotateIf = (...args) => runForGroup(args[0], async () => {
        try {
            await rotateNow(...args);
        }
        catch (error) {
            unsavedGroups.add(args[0]);
            throw error;
        }
    });
    /** The next message gives these users our current key again. Only call this while no message to the group is being sent */
    const forgetNow = async (groupJid, users) => {
        const kept = await keys.transaction(async () => {
            const memory = await readMemory(groupJid);
            if (!holdsKey(memory, users))
                return;
            const next = Object.fromEntries(Object.entries(memory).filter(([jid]) => !users.has(jidNormalizedUser(jid))));
            await keys.set({ 'sender-key-memory': { [groupJid]: next } });
            return next;
        }, `sender-key-memory:${groupJid}`);
        if (kept)
            onMemoryChanged(groupJid, kept);
    };
    const holdsKey = (memory, users, device) => Object.entries(memory ?? {}).some(([jid, hasKey]) => hasKey &&
        users.has(jidNormalizedUser(jid)) &&
        (device === undefined || (jidDecode(jid)?.device ?? 0) === device));
    const recordChange = (user, devices) => {
        const changes = userChanges.get(user) ?? new Map();
        for (const device of devices)
            changes.set(device, changeCount);
        userChanges.set(user, changes);
    };
    /** records the changes of users whose other address we learned in the meantime */
    const resolveUnmappedUsers = async () => {
        if (!unmappedUsers.size)
            return;
        const users = [...unmappedUsers.keys()];
        const { lidMapping } = signalRepository;
        try {
            const [fromPns, fromLids] = await Promise.all([
                lidMapping.getLIDsForPNs(users.filter(isPn), { useUSync: false }),
                lidMapping.getPNsForLIDs(users.filter(isLid))
            ]);
            for (const { pn, lid } of [...(fromPns ?? []), ...(fromLids ?? [])]) {
                const mapped = [jidNormalizedUser(pn), jidNormalizedUser(lid)];
                const devices = mapped.flatMap(user => [...(unmappedUsers.get(user) ?? [])]);
                if (!devices.length)
                    continue;
                changeCount++;
                for (const user of mapped) {
                    recordChange(user, devices);
                    unmappedUsers.delete(user);
                }
            }
        }
        catch (err) {
            logger.warn({ err: describeError(err) }, 'failed to map changed group members, trying again on the next send');
        }
    };
    /** handles the members who left this group and whose other address we learned in the meantime */
    const resolveUnmappedDepartures = async (groupJid) => {
        const departures = unmappedDepartures.get(groupJid);
        for (const user of [...(departures ?? [])]) {
            const users = await resolveUsers([user]);
            if (!isMapped(users))
                continue;
            if (communityAnnounceGroups.has(groupJid))
                await forgetNow(groupJid, users);
            else
                await rotateNow(groupJid, memory => holdsKey(memory, users), { jids: [...users] });
            departures.delete(user);
        }
    };
    /** The devices that have our key, read to send a message to the group. This is the stored object: do not change it */
    const getMemoryForSend = async (groupJid) => {
        await resolveUnmappedUsers();
        await resolveUnmappedDepartures(groupJid);
        // changes that come in from here on are checked by the next send
        const count = changeCount;
        const lastCheck = checkedChanges.get(groupJid) ?? 0;
        if (unsavedGroups.has(groupJid)) {
            await rotateNow(groupJid, () => true, { unsaved: true });
        }
        else if (count > lastCheck) {
            const hasChanged = (deviceJid) => {
                if (lastDroppedChange > lastCheck)
                    return true;
                const changes = userChanges.get(jidNormalizedUser(deviceJid));
                const device = jidDecode(deviceJid)?.device ?? 0;
                return Math.max(changes?.get(undefined) ?? 0, changes?.get(device) ?? 0) > lastCheck;
            };
            await rotateNow(groupJid, memory => Object.entries(memory ?? {}).some(([jid, hasKey]) => hasKey && hasChanged(jid)), { missed: true });
        }
        const memory = await readMemory(groupJid);
        checkedChanges.set(groupJid, count);
        onMemoryRead(groupJid, memory);
        return memory ?? {};
    };
    /** call when devices got our key but that could not be saved: nobody would know to replace it when they leave */
    const replaceBeforeNextSend = (groupJid) => {
        if (isJidGroup(groupJid))
            unsavedGroups.add(groupJid);
    };
    /** remembers the group type, which a notification does not include */
    const setCommunityAnnounce = (groupJid, isCommunityAnnounce) => {
        if (isCommunityAnnounce)
            communityAnnounceGroups.add(groupJid);
        else
            communityAnnounceGroups.delete(groupJid);
    };
    /**
     * Replaces the key in every group where the user has it on `device`, or on any device if it's omitted
     * (WAWebAdvUpdateParticipantApi.updateGroupParticipantsInTransaction).
     */
    const rotateForUser = async (jids, device) => {
        const users = await resolveUsers(jids);
        const change = ++changeCount;
        for (const user of users)
            recordChange(user, [device]);
        if (!isMapped(users)) {
            for (const user of users)
                unmappedUsers.set(user, (unmappedUsers.get(user) ?? new Set()).add(device));
        }
        try {
            await ensureLoaded();
        }
        catch (err) {
            logger.warn({ err }, 'failed to list the groups that have our sender key, checking them on the next send');
        }
        const groups = new Set([...users].flatMap(user => [...(groupsByUser.get(user) ?? [])]));
        for (const groupJid of groups) {
            try {
                // a message sent in the meantime may have replaced the key already
                const isPending = () => (checkedChanges.get(groupJid) ?? 0) < change;
                await rotateIf(groupJid, memory => isPending() && holdsKey(memory, users, device), { jids, device });
            }
            catch (err) {
                logger.warn({ err: describeError(err), groupJid }, 'failed to replace our group sender key');
            }
        }
    };
    /**
     * Replaces the key of one group if any of these participants has it (WAWebDBGroupParticipantHelpers.removeParticipantInfo).
     * Community announcement groups are too large for that, so there only the participants are forgotten (removeParticipantInfoCAG).
     */
    const rotateForParticipants = async (groupJid, jids) => {
        const members = await Promise.all(jids.map(jid => resolveUsers([jid])));
        const users = new Set(members.flatMap(member => [...member]));
        // our own devices may not be listed. If we left, start with a new key when we are back
        const isMe = getOwnJids().some(jid => users.has(jidNormalizedUser(jid)));
        for (const member of isMe ? [] : members) {
            if (isMapped(member))
                continue;
            const departures = unmappedDepartures.get(groupJid) ?? new Set();
            for (const user of member)
                departures.add(user);
            unmappedDepartures.set(groupJid, departures);
        }
        if (communityAnnounceGroups.has(groupJid) && !isMe) {
            await runForGroup(groupJid, () => forgetNow(groupJid, users));
            return;
        }
        await rotateIf(groupJid, memory => isMe || holdsKey(memory, users), { jids });
    };
    /**
     * Whether a device was sent our current key, so that a resent message may carry it again. Someone who left can
     * still ask for an older message. A member who doesn't have the key yet gets it with the next message to the group.
     */
    const hasCurrentKey = async (groupJid, deviceJid) => holdsKey(await readMemory(groupJid), await resolveUsers([deviceJid]), jidDecode(deviceJid)?.device ?? 0);
    /** Always replaces the key of one group, e.g. after a member changed their number */
    const rotateGroup = (groupJid) => rotateIf(groupJid, () => true, {});
    return {
        resolveUsers,
        getMemoryForSend,
        hasCurrentKey,
        replaceBeforeNextSend,
        setCommunityAnnounce,
        rotateForUser,
        rotateForParticipants,
        rotateGroup,
        onMemoryChanged
    };
};
