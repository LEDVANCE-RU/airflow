from db_model.mapping import QueryCompareSuMd1CvsNatCatMap

_ONEC = '1С'
_NC = 'НКТ'

_TNVED = 'ТНВЭД'
_OKPD2 = 'ОКПД2'
_CONF_CERT_NUM = 'Сертификат соответствия'
_CONF_DECL_CERT_NUM = 'Декларация о соответствии'

OUT_COLS_MAP = {
    QueryCompareSuMd1CvsNatCatMap.SU: ('', 'Артикул'),
    QueryCompareSuMd1CvsNatCatMap.ONEC_TNVED: (_TNVED, _ONEC),
    QueryCompareSuMd1CvsNatCatMap.NC_TNVED: (_TNVED, _NC),
    QueryCompareSuMd1CvsNatCatMap.ONEC_OKPD2: (_OKPD2, _ONEC),
    QueryCompareSuMd1CvsNatCatMap.NC_OKPD2: (_OKPD2, _NC),
    QueryCompareSuMd1CvsNatCatMap.ONEC_CONF_CERT_NUM: (_CONF_CERT_NUM, _ONEC),
    QueryCompareSuMd1CvsNatCatMap.NC_CONF_CERT_NUM: (_CONF_CERT_NUM, _NC),
    QueryCompareSuMd1CvsNatCatMap.ONEC_CONF_DECL_CERT_NUM: (_CONF_DECL_CERT_NUM, _ONEC),
    QueryCompareSuMd1CvsNatCatMap.NC_CONF_DECL_CERT_NUM: (_CONF_DECL_CERT_NUM, _NC),
}
