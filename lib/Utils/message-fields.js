/** fields that only carry keys, or context for the rest of a message */
export const KEY_FIELDS = [
    'senderKeyDistributionMessage',
    'fastRatchetKeySenderKeyDistributionMessage',
    'groupRootKeyShare',
    'rootSecretDistributeMessage',
    'messageContextInfo'
];
const FIELDS_WITHOUT_CONTENT = new Set([...KEY_FIELDS, 'statusLinkPreviewMetadata']);
/** Whether a message says or does anything. `getContentType` can't tell: it goes by the names of the fields. */
export const hasContent = (message) => Object.entries(message || {}).some(([field, value]) => !!value && !FIELDS_WITHOUT_CONTENT.has(field));
