import { Boom } from '@hapi/boom';
import { createHash } from 'crypto';
import { createWriteStream, promises as fs } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { pipeline } from 'stream/promises';
import { getBinaryNodeChild, getBinaryNodeChildren, getBinaryNodeChildString } from '../WABinary/index.js';
import { describeError } from './describe-error.js';
import { generateMessageIDV2 } from './generics.js';
import { getStream, getUrlFromDirectPath } from './messages-media.js';
export const parseCatalogNode = (node) => {
    const catalogNode = getBinaryNodeChild(node, 'product_catalog');
    const products = getBinaryNodeChildren(catalogNode, 'product').map(parseProductNode);
    const paging = getBinaryNodeChild(catalogNode, 'paging');
    return {
        products,
        nextPageCursor: paging ? getBinaryNodeChildString(paging, 'after') : undefined
    };
};
const isTrue = (value) => value === true || value === 'true' || value === 'TRUE' || value === 'ISHIDDEN_TRUE';
export const parseProductGraphQL = (product) => {
    const image = product.media?.images?.[0];
    return {
        id: product.id,
        imageUrls: {
            requested: image?.request_image_url ?? '',
            original: image?.original_image_url ?? ''
        },
        reviewStatus: { whatsapp: product.status_info?.status ?? '' },
        availability: 'in stock',
        name: product.name ?? '',
        retailerId: product.retailer_id ?? undefined,
        url: product.url ?? undefined,
        description: product.description ?? '',
        price: Number(product.price ?? 0),
        currency: product.currency ?? '',
        isHidden: isTrue(product.is_hidden)
    };
};
/** Builds `product_info` from a product whose images were already uploaded */
export const toProductGraphQLInput = (product) => {
    const image = product.images.map(img => {
        if (!('url' in img)) {
            throw new Boom('Expected img for product to already be uploaded', { statusCode: 400 });
        }
        return { url: img.url.toString() };
    });
    const info = { name: product.name, media: { image } };
    if (typeof product.isHidden !== 'undefined') {
        info.is_hidden = product.isHidden;
    }
    if (product.description) {
        info.description = product.description;
    }
    if (product.url) {
        info.url = product.url;
    }
    if (product.retailerId) {
        info.retailer_id = product.retailerId;
    }
    if (typeof product.price !== 'undefined' && product.price !== null) {
        info.currency = product.currency;
        info.price = product.price.toString();
    }
    if ('originCountryCode' in product) {
        if (typeof product.originCountryCode === 'undefined') {
            info.compliance_category = 'COUNTRY_ORIGIN_EXEMPT';
        }
        else {
            info.compliance_info = { country_code_origin: product.originCountryCode };
        }
    }
    return info;
};
export const parseCatalogGraphQL = (response) => {
    const catalog = response?.product_catalog;
    return {
        products: (catalog?.products ?? []).map(parseProductGraphQL),
        nextPageCursor: catalog?.paging?.after || undefined
    };
};
/** Converts the collection shared by list and detail queries. */
export const parseCollectionGraphQL = (collection) => ({
    id: collection.id,
    name: collection.name ?? '',
    products: (collection.products ?? []).map(parseProductGraphQL),
    status: {
        status: collection.status_info?.status ?? '',
        canAppeal: isTrue(collection.status_info?.can_appeal)
    }
});
export const parseCollectionsGraphQL = (response) => ({
    collections: (response?.collections ?? []).map(parseCollectionGraphQL)
});
export const parseCollectionsNode = (node) => {
    const collectionsNode = getBinaryNodeChild(node, 'collections');
    const collections = getBinaryNodeChildren(collectionsNode, 'collection').map(collectionNode => {
        const id = getBinaryNodeChildString(collectionNode, 'id');
        const name = getBinaryNodeChildString(collectionNode, 'name');
        const products = getBinaryNodeChildren(collectionNode, 'product').map(parseProductNode);
        return {
            id,
            name,
            products,
            status: parseStatusInfo(collectionNode)
        };
    });
    return {
        collections
    };
};
const variantProperties = (info) => info?.variant_properties?.flatMap(({ name, value }) => typeof name === 'string' && typeof value === 'string' ? [{ name, value }] : []) ?? [];
/** Converts the product availability and price summary from a cart refresh. */
export const parseCartGraphQL = (cart) => {
    if (!Array.isArray(cart?.products))
        throw new Boom('Missing cart products', { statusCode: 502 });
    const price = cart.price_details;
    return {
        price: {
            total: price?.total_amount?.toString(),
            subtotal: price?.subtotal_amount?.toString(),
            currency: price?.currency,
            status: price?.price_status
        },
        products: cart.products.map(item => {
            if (!item?.id)
                throw new Boom('Missing cart product ID', { statusCode: 502 });
            const sale = item.sale_price;
            return {
                id: item.id,
                name: item.name ?? undefined,
                price: item.price?.toString(),
                currency: item.currency ?? undefined,
                status: item.product_availability ?? undefined,
                maxAvailable: item.max_available ?? undefined,
                imageUrl: item.media?.images?.[0]?.request_image_url ?? undefined,
                salePrice: sale
                    ? { price: sale.price?.toString(), startDate: sale.start_date, endDate: sale.end_date }
                    : undefined,
                properties: variantProperties(item.variant_info)
            };
        })
    };
};
export const parseOrderDetailsGraphQL = (response) => {
    const order = response?.order;
    if (!order) {
        throw new Boom('Unexpected xwa_checkout_get_order_info response, order is missing', { statusCode: 500 });
    }
    return {
        ...(order.creation_time_stamp !== undefined &&
            order.creation_time_stamp !== null && { createdAt: Number(order.creation_time_stamp) }),
        price: {
            ...(order.price_details?.subtotal_amount !== undefined &&
                order.price_details?.subtotal_amount !== null && { subtotal: Number(order.price_details.subtotal_amount) }),
            total: Number(order.price_details?.total_amount ?? 0),
            currency: order.price_details?.currency ?? ''
        },
        products: (order.products ?? []).map(product => ({
            id: product.id,
            name: product.name ?? '',
            ...(product.media?.images?.[0]?.id && { thumbnailId: product.media.images[0].id }),
            ...(product.variant_info?.variant_properties && { properties: variantProperties(product.variant_info) }),
            imageUrl: product.media?.images?.[0]?.request_image_url ?? '',
            price: Number(product.price ?? 0),
            currency: product.currency ?? '',
            quantity: Number(product.quantity ?? 0)
        }))
    };
};
export const parseOrderDetailsNode = (node) => {
    const orderNode = getBinaryNodeChild(node, 'order');
    const products = getBinaryNodeChildren(orderNode, 'product').map(productNode => {
        const imageNode = getBinaryNodeChild(productNode, 'image');
        return {
            id: getBinaryNodeChildString(productNode, 'id'),
            name: getBinaryNodeChildString(productNode, 'name'),
            imageUrl: getBinaryNodeChildString(imageNode, 'url'),
            price: +getBinaryNodeChildString(productNode, 'price'),
            currency: getBinaryNodeChildString(productNode, 'currency'),
            quantity: +getBinaryNodeChildString(productNode, 'quantity')
        };
    });
    const priceNode = getBinaryNodeChild(orderNode, 'price');
    const orderDetails = {
        price: {
            total: +getBinaryNodeChildString(priceNode, 'total'),
            currency: getBinaryNodeChildString(priceNode, 'currency')
        },
        products
    };
    return orderDetails;
};
export const toProductNode = (productId, product) => {
    const attrs = {};
    const content = [];
    if (typeof productId !== 'undefined') {
        content.push({
            tag: 'id',
            attrs: {},
            content: Buffer.from(productId)
        });
    }
    if (typeof product.name !== 'undefined') {
        content.push({
            tag: 'name',
            attrs: {},
            content: Buffer.from(product.name)
        });
    }
    if (typeof product.description !== 'undefined') {
        content.push({
            tag: 'description',
            attrs: {},
            content: Buffer.from(product.description)
        });
    }
    if (typeof product.retailerId !== 'undefined') {
        content.push({
            tag: 'retailer_id',
            attrs: {},
            content: Buffer.from(product.retailerId)
        });
    }
    if (product.images.length) {
        content.push({
            tag: 'media',
            attrs: {},
            content: product.images.map(img => {
                if (!('url' in img)) {
                    throw new Boom('Expected img for product to already be uploaded', { statusCode: 400 });
                }
                return {
                    tag: 'image',
                    attrs: {},
                    content: [
                        {
                            tag: 'url',
                            attrs: {},
                            content: Buffer.from(img.url.toString())
                        }
                    ]
                };
            })
        });
    }
    if (typeof product.price !== 'undefined') {
        content.push({
            tag: 'price',
            attrs: {},
            content: Buffer.from(product.price.toString())
        });
    }
    if (typeof product.currency !== 'undefined') {
        content.push({
            tag: 'currency',
            attrs: {},
            content: Buffer.from(product.currency)
        });
    }
    if ('originCountryCode' in product) {
        if (typeof product.originCountryCode === 'undefined') {
            attrs['compliance_category'] = 'COUNTRY_ORIGIN_EXEMPT';
        }
        else {
            content.push({
                tag: 'compliance_info',
                attrs: {},
                content: [
                    {
                        tag: 'country_code_origin',
                        attrs: {},
                        content: Buffer.from(product.originCountryCode)
                    }
                ]
            });
        }
    }
    if (typeof product.isHidden !== 'undefined') {
        attrs['is_hidden'] = product.isHidden.toString();
    }
    const node = {
        tag: 'product',
        attrs,
        content
    };
    return node;
};
export const parseProductNode = (productNode) => {
    const isHidden = productNode.attrs.is_hidden === 'true';
    const id = getBinaryNodeChildString(productNode, 'id');
    const mediaNode = getBinaryNodeChild(productNode, 'media');
    const statusInfoNode = getBinaryNodeChild(productNode, 'status_info');
    const product = {
        id,
        imageUrls: parseImageUrls(mediaNode),
        reviewStatus: {
            whatsapp: getBinaryNodeChildString(statusInfoNode, 'status')
        },
        availability: 'in stock',
        name: getBinaryNodeChildString(productNode, 'name'),
        retailerId: getBinaryNodeChildString(productNode, 'retailer_id'),
        url: getBinaryNodeChildString(productNode, 'url'),
        description: getBinaryNodeChildString(productNode, 'description'),
        price: +getBinaryNodeChildString(productNode, 'price'),
        currency: getBinaryNodeChildString(productNode, 'currency'),
        isHidden
    };
    return product;
};
/**
 * Uploads images not already uploaded to WA's servers
 */
export async function uploadingNecessaryImagesOfProduct(product, waUploadToServer, timeoutMs = 30000, logger) {
    product = {
        ...product,
        images: product.images
            ? await uploadingNecessaryImages(product.images, waUploadToServer, timeoutMs, logger)
            : product.images
    };
    return product;
}
/**
 * Uploads images not already uploaded to WA's servers
 */
export const uploadingNecessaryImages = async (images, waUploadToServer, timeoutMs = 30000, logger) => {
    const results = await Promise.all(images.map(async (img) => {
        if ('url' in img) {
            const url = img.url.toString();
            if (url.includes('.whatsapp.net')) {
                return { url };
            }
        }
        const { stream } = await getStream(img);
        const hasher = createHash('sha256');
        const filePath = join(tmpdir(), 'img' + generateMessageIDV2());
        const encFileWriteStream = createWriteStream(filePath);
        try {
            await pipeline(stream, async function* (source) {
                for await (const block of source) {
                    hasher.update(block);
                    yield block;
                }
            }, encFileWriteStream);
            const sha = hasher.digest('base64');
            const { directPath } = await waUploadToServer(filePath, {
                mediaType: 'product-catalog-image',
                fileEncSha256B64: sha,
                timeoutMs
            });
            return { url: getUrlFromDirectPath(directPath) };
        }
        finally {
            await fs.unlink(filePath).catch(err => {
                if (err?.code !== 'ENOENT') {
                    logger?.warn({ err: describeError(err) }, 'failed to delete temp product image file');
                }
            });
        }
    }));
    return results;
};
const parseImageUrls = (mediaNode) => {
    const imgNode = getBinaryNodeChild(mediaNode, 'image');
    return {
        requested: getBinaryNodeChildString(imgNode, 'request_image_url'),
        original: getBinaryNodeChildString(imgNode, 'original_image_url')
    };
};
const parseStatusInfo = (mediaNode) => {
    const node = getBinaryNodeChild(mediaNode, 'status_info');
    return {
        status: getBinaryNodeChildString(node, 'status'),
        canAppeal: getBinaryNodeChildString(node, 'can_appeal') === 'true'
    };
};
