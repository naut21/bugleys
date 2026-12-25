/** WhatsApp's own names for how far a notice got, as numbers. Other values are possible. */
export var AccountNoticeStage;
(function (AccountNoticeStage) {
    /** The person accepted it. */
    AccountNoticeStage[AccountNoticeStage["ACCEPTED"] = 5] = "ACCEPTED";
    /** It was shown. */
    AccountNoticeStage[AccountNoticeStage["SHOWN"] = 105] = "SHOWN";
    /** The person closed it. */
    AccountNoticeStage[AccountNoticeStage["DISMISSED"] = 145] = "DISMISSED";
    /** The person answered OK. */
    AccountNoticeStage[AccountNoticeStage["OK"] = 155] = "OK";
    /** The person agreed for now and can still change it. */
    AccountNoticeStage[AccountNoticeStage["SOFT_OPT_IN"] = 160] = "SOFT_OPT_IN";
})(AccountNoticeStage || (AccountNoticeStage = {}));
