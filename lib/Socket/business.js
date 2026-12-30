import { Boom } from '@hapi/boom';
import { promises as fs } from 'node:fs';
import { QueryIds } from '../Types/index.js';
import { getRawMediaUploadData } from '../Utils/index.js';
import { parseCartGraphQL, parseCatalogGraphQL, parseCollectionGraphQL, parseCollectionsGraphQL, parseOrderDetailsGraphQL, parseOrderDetailsNode, parseProductGraphQL, toProductGraphQLInput, uploadingNecessaryImagesOfProduct } from '../Utils/business.js';
import { isLidUser, isPnUser, jidDecode, jidNormalizedUser, S_WHATSAPP_NET } from '../WABinary/index.js';
import { makeBusinessGraphQLClient } from './business-graphql.js';
import { makeMessagesRecvSocket } from './messages-recv.js';
/** WAWebQueryProductCollections treats code 2498052 as a catalog with no collections */
const CATALOG_NOT_FOUND_CODE = 2498052;
export const makeBusinessSocket = (config) => {
    const sock = makeMessagesRecvSocket(config);
    const { authState, query, signalRepository, waUploadToServer, ws } = sock;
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
        const coordinate = (tag, value) => {
            if (!Number.isFinite(value) || Math.abs(value) > (tag === 'latitude' ? 90 : 180))
                throw new Boom('Invalid business coordinates', { statusCode: 400 });
            return { tag, attrs: {}, content: String(value) };
        };
        if (args.latitude !== undefined)
            node.push(coordinate('latitude', args.latitude));
        if (args.longitude !== undefined)
            node.push(coordinate('longitude', args.longitude));
        if (args.categories !== undefined) {
            node.push({
                tag: 'categories',
                attrs: {},
                content: args.categories.map(id => ({ tag: 'category', attrs: { id } }))
            });
        }
        if (args.hours !== undefined) {
            node.push({
                tag: 'business_hours',
                attrs: args.hours.timezone ? { timezone: args.hours.timezone } : {},
                content: [
                    ...(args.hours.note ? [{ tag: 'business_hours_note', attrs: {}, content: args.hours.note }] : []),
                    ...args.hours.days.map(dayConfig => {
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
                ]
            });
        }
        if (args.priceTier !== undefined) {
            const { id, symbol, description } = args.priceTier ?? { id: '0', symbol: '', description: '' };
            node.push({ tag: 'price_tier', attrs: { id, symbol }, content: description });
        }
        if (args.serviceAreas !== undefined) {
            node.push({
                tag: 'service_areas',
                attrs: {},
                content: args.serviceAreas.map(area => {
                    if (!Number.isFinite(area.radius) || area.radius < 0)
                        throw new Boom('Invalid service radius', { statusCode: 400 });
                    return {
                        tag: 'service_area',
                        attrs: {},
                        content: [
                            { tag: 'area_description', attrs: {}, content: area.areaDescription },
                            { tag: 'area_radius_meters', attrs: {}, content: String(area.radius) },
                            {
                                tag: 'area_center',
                                attrs: {},
                                content: [coordinate('latitude', area.latitude), coordinate('longitude', area.longitude)]
                            }
                        ]
                    };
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
    const isCatalogNotFound = (error) => {
        const errors = error instanceof Boom && error.data?.errors;
        return !!errors && errors.length > 0 && errors.every(err => err.code === CATALOG_NOT_FOUND_CODE);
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
            if (isCatalogNotFound(error)) {
                return { collections: [] };
            }
            throw error;
        }
    };
    const checkedCatalogJid = (jid) => {
        if (jid === undefined && !authState.creds.me?.id)
            throw new Boom('Not authenticated', { statusCode: 401 });
        const address = jid === undefined ? ownCatalogJid() : jidNormalizedUser(jid);
        if (!jidDecode(address)?.user || !(isLidUser(address) || isPnUser(address))) {
            throw new Boom('Invalid catalog owner', { statusCode: 400 });
        }
        return isOwnCatalogJid(jid) ? ownCatalogJid(jid) : address;
    };
    const getCatalogProduct = async (productId, jid) => {
        if (!productId.trim())
            throw new Boom('Missing product ID', { statusCode: 400 });
        const request = {
            product: {
                jid: checkedCatalogJid(jid),
                product_id: productId,
                width: '100',
                height: '100',
                fetch_compliance_info: 'false',
                variant_thumbnail_height: null,
                variant_thumbnail_width: null
            }
        };
        try {
            const result = isOwnCatalogJid(jid)
                ? (await businessGraphQL.executeCatalogOwnerQuery(QueryIds.CATALOG_PRODUCT_FETCH_OWN, request)).xfb_whatsapp_catalog_product
                : (await businessGraphQL.executeCatalogQuery(QueryIds.CATALOG_PRODUCT, request)).xwa_product_catalog_get_product;
            const product = result?.product_catalog?.product;
            if (!product?.id)
                throw new Boom('Missing catalog product', { statusCode: 502 });
            return parseProductGraphQL(product);
        }
        catch (error) {
            if (isCatalogNotFound(error))
                return undefined;
            throw error;
        }
    };
    const getCollection = async (id, { jid, limit = 10, cursor } = {}) => {
        if (!id.trim() || !Number.isSafeInteger(limit) || limit < 1)
            throw new Boom('Invalid collection ID or limit', { statusCode: 400 });
        const request = {
            collection: {
                biz_jid: checkedCatalogJid(jid),
                id,
                limit: String(limit),
                after: cursor,
                width: '100',
                height: '100',
                variant_thumbnail_height: null,
                variant_thumbnail_width: null
            }
        };
        const result = isOwnCatalogJid(jid)
            ? (await businessGraphQL.executeCatalogOwnerQuery(QueryIds.CATALOG_COLLECTION_FETCH_OWN, request)).xfb_whatsapp_catalog_collection
            : (await businessGraphQL.executeCatalogQuery(QueryIds.CATALOG_COLLECTION, request)).xwa_product_catalog_get_single_collection;
        if (!result?.collection?.id)
            throw new Boom('Missing catalog collection', { statusCode: 502 });
        return { collection: parseCollectionGraphQL(result.collection), nextPageCursor: result.paging?.after || undefined };
    };
    const checkIds = (ids) => {
        if (!ids.length || ids.some(id => !id.trim()) || new Set(ids).size !== ids.length) {
            throw new Boom('Expected distinct, non-empty catalog IDs', { statusCode: 400 });
        }
    };
    const saveCollection = async (create, fields, catalogSessionId) => {
        const root = create ? 'xfb_whatsapp_catalog_create_collection' : 'xfb_whatsapp_catalog_update_collection';
        const response = await businessGraphQL.executeCatalogMutation(create ? QueryIds.CATALOG_CREATE_COLLECTION : QueryIds.CATALOG_UPDATE_COLLECTION, {
            collection: { ...fields, biz_jid: checkedCatalogJid(), catalog_session_id: catalogSessionId }
        });
        const collection = response[root]?.collection;
        if (!collection?.id || !collection.status_info?.status)
            throw new Boom('Missing collection or review status', { statusCode: 502 });
        return { id: collection.id, reviewStatus: collection.status_info.status };
    };
    const createCollection = async (name, productIds, catalogSessionId) => {
        if (!name.trim())
            throw new Boom('Missing collection name', { statusCode: 400 });
        checkIds(productIds);
        return saveCollection(true, { name, product_ids: productIds }, catalogSessionId);
    };
    const updateCollection = async (id, { name, add = [], remove = [] }, catalogSessionId) => {
        if (!id.trim() || (name !== undefined && !name.trim()) || (!name && !add.length && !remove.length)) {
            throw new Boom('Invalid collection update', { statusCode: 400 });
        }
        if (add.length || remove.length)
            checkIds([...add, ...remove]);
        return saveCollection(false, { id, name, ...(add.length ? { add: { ids: add } } : {}), ...(remove.length ? { remove: { ids: remove } } : {}) }, catalogSessionId);
    };
    const deleteCollections = async (ids, catalogSessionId) => {
        checkIds(ids);
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_DELETE_COLLECTIONS, {
            collections: { collection_ids: ids, biz_jid: checkedCatalogJid(), catalog_session_id: catalogSessionId }
        });
        if (response.xfb_whatsapp_catalog_delete_collections?.success !== true)
            throw new Boom('Collection deletion failed', { statusCode: 502 });
    };
    const reorderCollections = async (moves) => {
        checkIds(moves.map(move => move.id));
        const move = moves.map(({ id, fromIndex, toIndex }) => {
            if (![fromIndex, toIndex].every(index => Number.isSafeInteger(index) && index >= 0))
                throw new Boom('Invalid collection position', { statusCode: 400 });
            return { collection_id: id, from_index: fromIndex, to_index: toIndex };
        });
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_REORDER_COLLECTIONS, { biz_jid: checkedCatalogJid(), move });
        if (response.xfb_whatsapp_catalog_update_collection_list?.success !== true)
            throw new Boom('Collection reorder failed', { statusCode: 502 });
    };
    const setProductVisibility = async (productId, visible) => {
        checkIds([productId]);
        if (typeof visible !== 'boolean')
            throw new Boom('Expected a visibility flag', { statusCode: 400 });
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_PRODUCT_VISIBILITY, {
            jid: checkedCatalogJid(),
            products: [{ product_id: productId, is_hidden: !visible }]
        });
        if (response.xfb_whatsapp_catalog_product_visibility_update?.success !== true)
            throw new Boom('Product visibility update failed', { statusCode: 502 });
    };
    const setCartEnabled = async (enabled) => {
        if (typeof enabled !== 'boolean')
            throw new Boom('Expected a cart setting', { statusCode: 400 });
        const response = await businessGraphQL.executeCatalogMutation(QueryIds.CATALOG_CART_ENABLED, { biz_jid: checkedCatalogJid(), cart_enabled: enabled });
        const value = response.xfb_whatsapp_smb_commerce_settings?.cart_enabled;
        if (typeof value !== 'boolean')
            throw new Boom('Missing cart setting', { statusCode: 502 });
        return value;
    };
    const refreshCart = async (sellerJid, productIds) => {
        checkIds(productIds);
        const seller = checkedCatalogJid(sellerJid);
        const pn = isOwnCatalogJid(seller)
            ? authState.creds.me?.id
            : isLidUser(seller)
                ? await signalRepository.lidMapping.getPNForLID(seller)
                : undefined;
        const jid = pn ? jidNormalizedUser(pn) : seller;
        const response = await businessGraphQL.executeCatalogQuery(QueryIds.CART_REFRESH, {
            cart: {
                jid,
                products: productIds.map(id => ({ id })),
                image_dimensions: productImageDimensions,
                variant_info_fields: 'variant_properties'
            }
        });
        return parseCartGraphQL(response.xwa_checkout_refresh_cart?.cart);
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
        update = await uploadingNecessaryImagesOfProduct(update, waUploadToServer, undefined, config.logger);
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
        create = await uploadingNecessaryImagesOfProduct(create, waUploadToServer, undefined, config.logger);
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
    return Object.assign(sock, {
        logger: config.logger,
        getCatalogProduct,
        getCollection,
        createCollection,
        updateCollection,
        deleteCollections,
        reorderCollections,
        setProductVisibility,
        setCartEnabled,
        refreshCart,
        getOrderDetails,
        getCatalog,
        getCollections,
        productCreate,
        productDelete,
        productUpdate,
        updateBusinessProfile: updateBussinesProfile,
        updateBussinesProfile,
        updateCoverPhoto,
        removeCoverPhoto
    });
};
