/** Where the answer is in the result of each of WhatsApp's GraphQL queries. */
export var XWAPaths;
(function (XWAPaths) {
    /** Change a community's owner. */
    XWAPaths["xwa2_group_update_users_role"] = "xwa2_group_update_users_role";
    /** Create a channel. */
    XWAPaths["xwa2_newsletter_create"] = "xwa2_newsletter_create";
    /**
     * Read a channel's followers.
     *
     * @deprecated WhatsApp doesn't use it. `newsletterSubscribers()` reads the count from the channel's metadata.
     */
    XWAPaths["xwa2_newsletter_subscribers"] = "xwa2_newsletter_subscribers";
    /** Read a channel's views. */
    XWAPaths["xwa2_newsletter_view"] = "xwa2_newsletter_view";
    /** Read a channel. */
    XWAPaths["xwa2_newsletter_metadata"] = "xwa2_newsletter";
    /** Count a channel's admins. */
    XWAPaths["xwa2_newsletter_admin_count"] = "xwa2_newsletter_admin";
    /** Read what you may do as an admin, for all your channels. */
    XWAPaths["xwa2_newsletters_admin_capabilities"] = "xwa2_newsletters_admin_capabilities";
    /** Change a notification setting of a channel. */
    XWAPaths["xwa2_newsletter_update_user_setting"] = "xwa2_newsletter_update_user_setting";
    /**
     * Mute a channel.
     *
     * @deprecated Use `xwa2_newsletter_update_user_setting`.
     */
    XWAPaths["xwa2_newsletter_mute_v2"] = "xwa2_newsletter_mute_v2";
    /**
     * Unmute a channel.
     *
     * @deprecated Use `xwa2_newsletter_update_user_setting`.
     */
    XWAPaths["xwa2_newsletter_unmute_v2"] = "xwa2_newsletter_unmute_v2";
    /** Follow a channel. Older name. */
    XWAPaths["xwa2_newsletter_follow"] = "xwa2_newsletter_follow";
    /** Stop following a channel. Older name. */
    XWAPaths["xwa2_newsletter_unfollow"] = "xwa2_newsletter_unfollow";
    /** Follow a channel. */
    XWAPaths["xwa2_newsletter_join_v2"] = "xwa2_newsletter_join_v2";
    /** Stop following a channel. */
    XWAPaths["xwa2_newsletter_leave_v2"] = "xwa2_newsletter_leave_v2";
    /** Give a channel to another owner. */
    XWAPaths["xwa2_newsletter_change_owner"] = "xwa2_newsletter_change_owner";
    /** Remove an admin from a channel. */
    XWAPaths["xwa2_newsletter_admin_demote"] = "xwa2_newsletter_admin_demote";
    /**
     * Remove an admin from a channel.
     *
     * @deprecated Use `xwa2_newsletter_admin_demote`, the request WhatsApp Web sends today.
     */
    XWAPaths["xwa2_newsletter_demote"] = "xwa2_newsletter_demote";
    /** Delete a channel. */
    XWAPaths["xwa2_newsletter_delete_v2"] = "xwa2_newsletter_delete_v2";
    /** Read whether the account may message new people. */
    XWAPaths["xwa2_fetch_account_reachout_timelock"] = "xwa2_fetch_account_reachout_timelock";
    /** Read the limit of messages to new chats. */
    XWAPaths["xwa2_message_capping_info"] = "xwa2_message_capping_info";
    /** Change a setting of a group. */
    XWAPaths["xwa2_group_update_property"] = "xwa2_group_update_property";
    /** Read a community and its groups. */
    XWAPaths["xwa2_group_query_by_id"] = "xwa2_group_query_by_id";
    /** Read a catalog. */
    XWAPaths["xwa_product_catalog_get_product_catalog"] = "xwa_product_catalog_get_product_catalog";
    /** Read a catalog's collections. */
    XWAPaths["xwa_product_catalog_get_collections"] = "xwa_product_catalog_get_collections";
})(XWAPaths || (XWAPaths = {}));
/** The IDs of WhatsApp's GraphQL queries. WhatsApp can change them in new versions of WhatsApp Web. */
export var QueryIds;
(function (QueryIds) {
    /** List pending subgroup suggestions. */
    QueryIds["COMMUNITY_SUBGROUP_SUGGESTIONS"] = "23972005349071865";
    /** Transfer ownership to a community admin. */
    QueryIds["COMMUNITY_TRANSFER_OWNERSHIP"] = "29643783178598899";
    /** List a community's groups. */
    QueryIds["COMMUNITY_SUBGROUPS"] = "9935467776504344";
    /** Count members in each subgroup. */
    QueryIds["COMMUNITY_SUBGROUP_COUNTS"] = "24079399904996141";
    /** Create a channel. */
    QueryIds["NEWSLETTER_CREATE"] = "25149874324715067";
    /**
     * Create a channel.
     *
     * @deprecated Use `NEWSLETTER_CREATE`, the request WhatsApp Web sends today.
     */
    QueryIds["CREATE"] = "8823471724422422";
    /** Change a channel's name, description or picture. */
    QueryIds["UPDATE_METADATA"] = "24250201037901610";
    /** Read a channel. */
    QueryIds["METADATA"] = "6563316087068696";
    /**
     * Lists a channel's open admin invitations, not its followers.
     *
     * @deprecated Use `newsletterSubscribers()`, which reads the count from the channel's metadata.
     */
    QueryIds["SUBSCRIBERS"] = "9783111038412085";
    /** Follow a channel. */
    QueryIds["FOLLOW"] = "24404358912487870";
    /** Stop following a channel. */
    QueryIds["UNFOLLOW"] = "9767147403369991";
    /** Change a notification setting of a channel. */
    QueryIds["NEWSLETTER_USER_SETTING"] = "31938993655691868";
    /**
     * Mute a channel.
     *
     * @deprecated Use `NEWSLETTER_USER_SETTING`.
     */
    QueryIds["MUTE"] = "29766401636284406";
    /**
     * Unmute a channel.
     *
     * @deprecated Use `NEWSLETTER_USER_SETTING`.
     */
    QueryIds["UNMUTE"] = "9864994326891137";
    /** Count a channel's admins. */
    QueryIds["NEWSLETTER_ADMIN_INFO"] = "26278439461859188";
    /**
     * Count a channel's admins.
     *
     * @deprecated Use `NEWSLETTER_ADMIN_INFO`, the request WhatsApp Web sends today.
     */
    QueryIds["ADMIN_COUNT"] = "7130823597031706";
    /** Read what you may do as an admin, for all your channels. */
    QueryIds["NEWSLETTERS_ADMIN_CAPABILITIES"] = "29854140540934001";
    /** Give a channel to another owner. */
    QueryIds["NEWSLETTER_CHANGE_OWNER"] = "9546742745432473";
    /**
     * Give a channel to another owner.
     *
     * @deprecated Use `NEWSLETTER_CHANGE_OWNER`, the request WhatsApp Web sends today.
     */
    QueryIds["CHANGE_OWNER"] = "7341777602580933";
    /** Remove an admin from a channel. */
    QueryIds["NEWSLETTER_DEMOTE"] = "9880997548630971";
    /**
     * Remove an admin from a channel.
     *
     * @deprecated Use `NEWSLETTER_DEMOTE`, the request WhatsApp Web sends today.
     */
    QueryIds["DEMOTE"] = "6551828931592903";
    /** Delete a channel. */
    QueryIds["DELETE"] = "30062808666639665";
    /** Read whether the account may message new people. */
    QueryIds["REACHOUT_TIMELOCK"] = "23983697327930364";
    /** Read the limit of messages to new chats. */
    QueryIds["MESSAGE_CAPPING_INFO"] = "24503548349331633";
    /** Read the limit of new chats. */
    QueryIds["THREAD_CAPPING_INFO"] = "27910975521856601";
    /** WAWebMexUpdateGroupPropertyJobMutation. */
    QueryIds["GROUP_UPDATE_PROPERTY"] = "9418211574894172";
    /** WAWebMexGetUsernameJobQuery. */
    QueryIds["USERNAME_GET"] = "25347099718279209";
    /** WAWebMexSetUsernameJobMutation. */
    QueryIds["USERNAME_SET"] = "25757341163897635";
    /** WAWebMexUsernameAvailabilityQuery. */
    QueryIds["USERNAME_CHECK"] = "26122779627399568";
    /** WAWebMexSetUsernameKeyJobMutation. */
    QueryIds["USERNAME_KEY_SET"] = "9749436995157074";
    /** WAWebQueryCatalogQuery. */
    QueryIds["CATALOG"] = "29516483177936279";
    /** WAWebQueryProductCollectionsQuery. */
    QueryIds["CATALOG_COLLECTIONS"] = "29398139243143451";
    /** WAWebBizCatalogManagementFetchCatalogQuery, sent to Facebook's GraphQL API. */
    QueryIds["CATALOG_FETCH_OWN"] = "9957894520961099";
    /** WAWebBizCatalogManagementFetchCollectionsQuery, sent to Facebook's GraphQL API. */
    QueryIds["CATALOG_COLLECTIONS_FETCH_OWN"] = "9687699931342731";
    /** WAWebBizCatalogManagementAddProductMutation, sent to Facebook's GraphQL API. */
    QueryIds["CATALOG_ADD_PRODUCT"] = "24249359867999500";
    /** WAWebBizCatalogManagementEditProductMutation, sent to Facebook's GraphQL API. */
    QueryIds["CATALOG_EDIT_PRODUCT"] = "9889773371084956";
    /** WAWebBizCatalogManagementDeleteProductMutation, sent to Facebook's GraphQL API. */
    QueryIds["CATALOG_DELETE_PRODUCT"] = "9376108569185474";
    /** WAWebQueryCatalogProductQuery. */
    QueryIds["CATALOG_PRODUCT"] = "28846496438335971";
    /** WAWebBizCatalogManagementFetchProductQuery. */
    QueryIds["CATALOG_PRODUCT_FETCH_OWN"] = "24529100180014015";
    /** WAWebQueryProductSingleCollectionQuery. */
    QueryIds["CATALOG_COLLECTION"] = "40688642257401415";
    /** WAWebBizCatalogManagementFetchSingleCollectionQuery. */
    QueryIds["CATALOG_COLLECTION_FETCH_OWN"] = "9547298772047931";
    /** WAWebBizCatalogManagementCreateCollectionMutation. */
    QueryIds["CATALOG_CREATE_COLLECTION"] = "29361942130088470";
    /** WAWebBizCatalogManagementUpdateCollectionMutation. */
    QueryIds["CATALOG_UPDATE_COLLECTION"] = "24486970300891371";
    /** WAWebBizCatalogManagementDeleteCollectionsMutation. */
    QueryIds["CATALOG_DELETE_COLLECTIONS"] = "29970196299234260";
    /** WAWebBizCatalogManagementUpdateCollectionListMutation. */
    QueryIds["CATALOG_REORDER_COLLECTIONS"] = "9930298893688430";
    /** WAWebBizCatalogManagementUpdateProductVisibilityMutation. */
    QueryIds["CATALOG_PRODUCT_VISIBILITY"] = "9665162096898581";
    /** WAWebBizCatalogManagementUpdateCommerceSettingsMutation. */
    QueryIds["CATALOG_CART_ENABLED"] = "9797519763673469";
    /** WAWebBizGraphQLRefreshCartJobQuery. */
    QueryIds["CART_REFRESH"] = "26249779981350522";
    /** WAWebBizQueryOrderJobQuery, sent to WhatsApp's catalog GraphQL API. */
    QueryIds["ORDER_GET"] = "40795156080097952";
})(QueryIds || (QueryIds = {}));
