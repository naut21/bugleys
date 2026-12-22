import { Boom } from '@hapi/boom';
import { getBinaryNodeChild, S_WHATSAPP_NET } from '../WABinary/index.js';
import { decodeMexArgo, isBinaryArgoPayload } from './mex-argo.js';
const wMexQuery = (variables, queryId, query, generateMessageTag) => {
    return query({
        tag: 'iq',
        attrs: {
            id: generateMessageTag(),
            type: 'get',
            to: S_WHATSAPP_NET,
            xmlns: 'w:mex'
        },
        content: [
            {
                tag: 'query',
                attrs: { query_id: queryId },
                content: Buffer.from(JSON.stringify({ variables }), 'utf-8')
            }
        ]
    });
};
export const executeWMexQuery = async (variables, queryId, dataPath, query, generateMessageTag) => {
    const result = await wMexQuery(variables, queryId, query, generateMessageTag);
    const child = getBinaryNodeChild(result, 'result');
    if (child?.content) {
        const isArgo = child.attrs?.format === 'argo' || isBinaryArgoPayload(child.content);
        let data;
        if (isArgo) {
            if (!(child.content instanceof Uint8Array)) {
                throw new Boom('Expected binary content in Argo MEX reply', { statusCode: 502, data: result });
            }
            let decoded;
            try {
                decoded = decodeMexArgo(child.content, queryId);
            }
            catch (err) {
                throw new Boom(`Failed to decode Argo MEX reply: ${err.message}`, {
                    statusCode: 502,
                    data: result
                });
            }
            if (!decoded.hasEnvelope && decoded.errors.length === 0) {
                throw new Boom('Argo MEX reply has no GraphQL data envelope', { statusCode: 502, data: result });
            }
            data = decoded;
        }
        else {
            data = JSON.parse(child.content.toString());
        }
        if (data.errors && data.errors.length > 0) {
            const errorMessages = data.errors.map(err => err.message || 'Unknown error').join(', ');
            const firstError = data.errors[0];
            const errorCode = firstError?.extensions?.error_code || 400;
            throw new Boom(`GraphQL server error: ${errorMessages}`, { statusCode: errorCode, data: firstError });
        }
        const response = dataPath ? data?.data?.[dataPath] : data?.data;
        if (typeof response !== 'undefined') {
            return response;
        }
    }
    const action = (dataPath || '').startsWith('xwa2_')
        ? dataPath.substring(5).replace(/_/g, ' ')
        : dataPath?.replace(/_/g, ' ');
    throw new Boom(`Failed to ${action}, unexpected response structure.`, { statusCode: 400, data: result });
};
