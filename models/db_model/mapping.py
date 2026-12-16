from enum import StrEnum


class QuerySuccessorIcMap(StrEnum):
    IC_UUID = 'ic_uuid'
    IC = 'ic'
    IC_LIFECYCLE_STATUS = 'lifecycle_status'
    IC_PRIORITY = 'priority'
    NOMENCLATURE_UUID = 'nomenclature_uuid'
    ARTICLE = 'article'
    SUCCESSOR_IC_UUID = 'successor_ic_uuid'
    SUCCESSOR_IC = 'successor_ic'
    SUCCESSOR_IC_LIFECYCLE_STATUS = 'successor_ic_lifecycle_status'
    SUCCESSOR_IC_PRIORITY = 'successor_ic_priority'


class QueryIcPackageMap(StrEnum):
    SKU_UUID = 'sku_uuid'
    SKU = 'sku'
    NAME = 'name'
    FULL_NAME = 'full_name'
    TNVED = 'tnved'
    OKPD2 = 'okpd2'
    IC_UUID = 'ic_uuid'
    IC = 'ic'
    IC_LIFECYCLE_STATUS = 'lifecycle_status'
    IC_PRIORITY = 'priority'
    CONTAINS_BATTERY = 'contains_battery'
    SUPPLIER_UUID = 'supplier_uuid'
    SUPPLIER_NAME = 'supplier_name'
    EAN = 'ean'
    LEVEL = 'level'
    QTY = 'qty'
    LENGTH = 'length'
    WIDTH = 'width'
    HEIGHT = 'height'
    WEIGHT = 'weight'


class QuerySKUCertificateMap(StrEnum):
    CERT_UUID = 'cert_uuid'
    SKU_UUID = 'sku_uuid'
    SKU_CODE = 'sku_code'
    SKU = 'sku'
    SKU_NAME = 'sku_name'
    CERT_NAME = 'cert_name'
    CERT_NUM = 'cert_num'
    CERT_TYPE = 'cert_type'
    CERT_ACTIVE_FROM = 'cert_active_from'
    CERT_ACTIVE_TILL = 'cert_active_till'
    CERT_IS_UNLIMITED = 'cert_is_unlimited'


class QuerySKUCommodityCertificatesPivotedMap(StrEnum):
    SKU_UUID = 'sku_uuid'
    SKU_CODE = 'sku_code'
    SKU = 'sku'
    CONF_CERT_NAME = 'conf_cert_name'
    CONF_CERT_NUM = 'conf_cert_num'
    CONF_CERT_ACTIVE_FROM = 'conf_cert_active_from'
    CONF_CERT_ACTIVE_TILL = 'conf_cert_active_till'
    CONF_DECL_CERT_NAME = 'conf_decl_cert_name'
    CONF_DECL_CERT_NUM = 'conf_decl_cert_num'
    CONF_DECL_CERT_ACTIVE_FROM = 'conf_decl_cert_active_from'
    CONF_DECL_CERT_ACTIVE_TILL = 'conf_decl_cert_active_till'


class QueryCompareSuMd1CvsNatCatMap(StrEnum):
    SU = 'su'
    ONEC_TNVED = '1c_tnved'
    ONEC_OKPD2 = '1c_okpd2'
    ONEC_CONF_CERT_NUM = '1c_conf_cert_num'
    ONEC_CONF_DECL_CERT_NUM = '1c_conf_decl_cert_num'
    NC_TNVED = 'nc_tnved'
    NC_OKPD2 = 'nc_okpd2'
    NC_CONF_CERT_NUM = 'nc_conf_cert_num'
    NC_CONF_DECL_CERT_NUM = 'nc_conf_decl_cert_num'
    DIFF_MAP = 'diff_map'

    @classmethod
    def get_comparison_groups(cls):
        return [
            (cls.ONEC_TNVED, cls.NC_TNVED),
            (cls.ONEC_OKPD2, cls.NC_OKPD2),
            (cls.ONEC_CONF_CERT_NUM, cls.NC_CONF_CERT_NUM),
            (cls.ONEC_CONF_DECL_CERT_NUM, cls.NC_CONF_DECL_CERT_NUM),
        ]
