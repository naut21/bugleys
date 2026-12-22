import { Boom } from '@hapi/boom';
import { promises as fs } from 'node:fs';
import { QueryIds } from '../Types/index.js';
import { getRawMediaUploadData } from '../Utils/index.js';
import { parseCatalogGraphQL, parseCollectionsGraphQL, parseOrderDetailsGraphQL, parseOrderDetailsNode, parseProductGraphQL, toProductGraphQLInput, uploadingNecessaryImagesOfProduct } from '../Utils/business.js';
import { jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { makeBusinessGraphQLClient } from './business-graphql.js';
import { makeMessagesRecvSocket } from './messages-recv.js';
/** WAWebQueryProductCollections treats code 2498052 as a catalog with no collections */
const NO_COLLECTIONS_ERROR_CODE = 2498052;
export const makeBusinessSocket = (config) => {
    const sock = makeMessagesRecvSocket(config);
    const { authState, query, waUploadToServer, ws } = sock;
    const updateBussinesProfile = async (args) => {
        const node = [];
        const simpleFields = ['address', 'email', 'description'];
        node.push(...simpleFields
            .filter(key => args[key] !== undefined && args[key] !== null)
            .map(key => ({
            tag: key,
            attrs: {},
            content: args[key]
        })));
        if (args.websites !== undefined) {
            if (args.websites.length === 0) {
                // WAWebBusinessProfileJob sends an empty <website/> node to clear websites
                node.push({ tag: 'website', attrs: {} });
            }
            else {
                node.push(...args.websites.map(website => ({
                    tag: 'website',
                    attrs: {},
                    content: website
                })));
            }
        }
        if (args.hours !== undefined) {
            node.push({
                tag: 'business_hours',
                attrs: { timezone: args.hours.timezone },
                content: args.hours.days.map(dayConfig => {
                    const base = {
                        tag: 'business_hours_config',
                        attrs: {
                            day_of_week: dayConfig.day,
                            mode: dayConfig.mode
                        }
                    };
                    if (dayConfig.mode === 'specific_hours') {
                        return {
                            ...base,
                            attrs: {
                                ...base.attrs,
                                open_time: dayConfig.openTimeInMinutes,
                                close_time: dayConfig.closeTimeInMinutes
                            }
                        };
                    }
                    return base;
                })
            });
        }
        const result = await query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'set',
                xmlns: 'w:biz'
            },
            content: [
                {
                    tag: 'business_profile',
                    attrs: {
                        v: '3',
                        mutation_type: 'delta'
                    },
                    content: node
                }
            ]
        });
        return result;
    };
    const updateCoverPhoto = async (photo) => {
        const { fileSha256, filePath } = await getRawMediaUploadData(photo, 'biz-cover-photo');
        const fileSha256B64 = fileSha256.toString('base64');
        let upload;
        try {
            upload = await waUploadToServer(filePath, {
                fileEncSha256B64: fileSha256B64,
                mediaType: 'biz-cover-photo'
            });
        }
        finally {
            await fs.unlink(filePath).catch(err => {
                if (err?.code !== 'ENOENT') {
                    config.logger.warn({ err }, 'failed to remove temporary cover photo file');
                }
            });
        }
        const { meta_hmac, fbid, ts } = upload;
        if (!meta_hmac || fbid === undefined || ts === undefined) {
            throw new Boom('Cover photo upload response is missing fbid, meta_hmac or ts', { statusCode: 500 });
        }
        await query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'set',
                xmlns: 'w:biz'
            },
            content: [
                {
                    tag: 'business_profile',
                    attrs: {
                        v: '3',
                        mutation_type: 'delta'
                    },
                    content: [
                        {
                            tag: 'cover_photo',
                            attrs: { id: String(fbid), op: 'update', token: meta_hmac, ts: String(ts) }
                        }
                    ]
                }
            ]
        });
        return fbid;
    };
    const removeCoverPhoto = async (id) => {
        return await query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'set',
                xmlns: 'w:biz'
            },
            content: [
                {
                    tag: 'business_profile',
                    attrs: {
                        v: '3',
                        mutation_type: 'delta'
                    },
                    content: [
                        {
                            tag: 'cover_photo',
                            attrs: { op: 'delete', id }
                        }
                    ]
                }
            ]
        });
    };
    /** The catalog owner as WA Web addresses it (WAWebGetFormattedCatalogJid): the LID when known */
    const catalogJid = (jid) => jidNormalizedUser(jid || authState.creds.me?.lid || authState.creds.me?.id);
    /** Mirrors WAWebUserUtils.isMeAccount: matches either our PN or our LID */
    const isOwnCatalogJid = (jid) => {
        if (!jid) {
            return true;
        }
        const target = jidNormalizedUser(jid);
        const me = authState.creds.me;
        return (!!me?.id && target === jidNormalizedUser(me.id)) || (!!me?.lid && target === jidNormalizedUser(me.lid));
    };
    const ownCatalogJid = (jid) => jidNormalizedUser(authState.creds.me?.lid || jid || authState.creds.me?.id);
    const isNoCollectionsError = (error) => {
        const errors = error instanceof Boom && error.data?.errors;
        return !!errors && errors.length > 0 && errors.every(err => err.code === NO_COLLECTIONS_ERROR_CODE);
    };
    const businessGraphQL = makeBusinessGraphQLClient({
        query,
        ws,
        getMeId: () => authState.creds.me?.id,
        logger: config.logger,
        config
    });
    /**
     * Fetches a business's products the way WA Web does (WAWebQueryCatalog): own catalog queries go to
     * Facebook GraphQL with the ad account token; other businesses go to graph.whatsapp.com/graphql/catalog.
     */
    const getCatalog = async ({ jid, limit, cursor }) => {
        const productCatalog = {
            width: '100',
            height: '100',
            limit: String(limit || 10),
            ...(cursor ? { after: cursor } : {})
        };
        if (isOwnCatalogJid(jid)) {
            const response = await businessGraphQL.executeCatalogOwnerQuery(QueryIds.CATALOG_FETCH_OWN, {
                product_catalog: {
                    ...productCatalog,
                    jid: ownCatalogJid(jid),
                    allow_shop_source: false
                },
                platform: 'WEB'
            });
            return parseCatalogGraphQL(response.xfb_whatsapp_catalog ?? null);
        }
        const response = await businessGraphQL.executeCatalogQuery(QueryIds.CATALOG, {
            product_catalog: {
                ...productCatalog,
                jid: catalogJid(jid),
                allow_shop_source: 'ALLOWSHOPSOURCE_FALSE'
            }
        });
        return parseCatalogGraphQL(response.xwa_product_catalog_get_product_catalog ?? null);
    };
    /** Fetches a business's collections the way WA Web does (WAWebQueryProductCollections) */
    const getCollections = async (jid, limit = 51) => {
        const collections = {
            collection_limit: String(limit),
            item_limit: String(limit),
            width: '100',
            height: '100'
        };
        try {
            if (isOwnCatalogJid(jid)) {
                const response = await businessGraphQL.executeCatalogOwnerQuery(QueryIds.CATALOG_COLLECTIONS_FETCH_OWN, {
                    collections: {
                        ...collections,
                        biz_jid: ownCatalogJid(jid)
                    }
                });
                return parseCollectionsGraphQL(response.xfb_whatsapp_catalog_collections ?? null);
            }
            const response = await businessGraphQL.executeCatalogQuery(QueryIds.CATALOG_COLLECTIONS, {
                collections: {
                    ...collections,
                    biz_jid: catalogJid(jid)
                }
            });
            return parseCollectionsGraphQL(response.xwa_product_catalog_get_collections ?? null);
        }
        catch (error) {
            if (isNoCollectionsError(error)) {
                return { collections: [] };
            }
            throw error;
        }
    };
    const getOrderDetails = async (orderId, tokenBase64, sellerJid) => {
        if (sellerJid) {
            const response = await businessGraphQL.executeCatalogQuery(QueryIds.ORDER_GET, {
                order: {
                    jid: jidNormalizedUser(sellerJid),
                    token: { sensitive_string_value: tokenBase64 },
                    id: orderId,
                    image_dimensions: productImageDimensions
                }
            });
            return parseOrderDetailsGraphQL(response.xwa_checkout_get_order_info ?? null);
        }
        const result = await query({
            tag: 'iq',
            attrs: {
                to: S_WHATSAPP_NET,
                type: 'get',
                xmlns: 'fb:thrift_iq',
                smax_id: '5'
            },
            content: [
                {
                    tag: 'order',
                    attrs: {
                        op: 'get',
                        id: orderId
                    },
                    content: [
                        {
                            tag: 'image_dimensions',
                            attrs: {},
                            content: [
                                {
                                    tag: 'width',
                                    attrs: {},
                                    content: Buffer.from('100')
                                },
                                {
                                    tag: 'height',
                                    attrs: {},
                                    content: Buffer.from('100')
                                }
                            ]
                        },
                        {
                            tag: 'token',
                            attrs: {},
                            content: Buffer.from(tokenBase64)
                        }
                    ]
                }
            ]
        });
        return parseOrderDetailsNode(result);
    };
    /** Image size WA Web asks the product mutations to return (as getCatalog does) */
    const productImageDimensions = { width: 100, height: 100 };
    const parseProductMutation = (product, root) => {
        if (!product?.id) {
            throw new Boom(`Unexpected ${root} response, product is missing`, { statusCode: 500 });
        }
        return parseProductGraphQL(product);
    };
    /** Edits a product with WAWebBizCatalogManagementEditProductMutation over Facebook's GraphQL API */
    const productUpdate = async (productId, update) => {
        update = await uploadingNecessaryImagesOfProduct(update, waUploadToServer);
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_EDIT_PRODUCT, {
            product: {
                biz_jid: catalogJid(),
                product_id: productId,
                ...productImageDimensions,
                product_info: toProductGraphQLInput(update)
            }
        });
        return parseProductMutation(response.xfb_whatsapp_catalog_edit_product?.product, 'xfb_whatsapp_catalog_edit_product');
    };
    /** Adds a product with WAWebBizCatalogManagementAddProductMutation over Facebook's GraphQL API */
    const productCreate = async (create) => {
        // ensure isHidden is defined
        create.isHidden = !!create.isHidden;
        create = await uploadingNecessaryImagesOfProduct(create, waUploadToServer);
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_ADD_PRODUCT, {
            product: {
                biz_jid: catalogJid(),
                ...productImageDimensions,
                product_info: toProductGraphQLInput(create)
            }
        });
        return parseProductMutation(response.xfb_whatsapp_catalog_add_product?.product, 'xfb_whatsapp_catalog_add_product');
    };
    /** Deletes products with WAWebBizCatalogManagementDeleteProductMutation over Facebook's GraphQL API */
    const productDelete = async (productIds) => {
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_DELETE_PRODUCT, { biz_jid: catalogJid(), product_ids: productIds });
        const deleted = response.xfb_whatsapp_catalog_delete_product?.deleted_count;
        if (typeof deleted !== 'number') {
            throw new Boom('Unexpected xfb_whatsapp_catalog_delete_product response, deleted_count is missing', {
                statusCode: 500
            });
        }
        return { deleted };
    };
    return {
        ...sock,
        logger: config.logger,
        getOrderDetails,
        getCatalog,
        getCollections,
        productCreate,
        productDelete,
        productUpdate,
        updateBussinesProfile,
        updateCoverPhoto,
        removeCoverPhoto
    };
};
