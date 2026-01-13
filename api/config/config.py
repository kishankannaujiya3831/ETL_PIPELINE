# Server
HOST = "10.174.134.88"
PORT = 9000
DEBUG_MODE = True
# Dremio RELATED CONSTANT FIELDS
DREMIO_USERNAME = "ericsson_cm_parser"
DREMIO_PASSWORD = "Ericsson@123"
DREMIO_HOST = "10.174.134.60"
DREMIO_PORT = 9047
DREMIO_FLIGHT_PORT = 32010
DREMIO_FLIGHT_CONNECTION_STRING = "grpc+tcp://{0}:{1}"
DREMIO_DEFAULT_COLUMNS = "EXPR$0"

DREMIO_DATA_SOURCE_NAME = "hdfs"

MAIN_FOLDER_PATH = "/home/dremio/automation/api/"
OUTPUT_DIR = "/home/dremio/output/Nokia_KL/RULEBASED_REPORT"
PAYLOAD_DATE_FORMAT = "%Y%m%d"

# Parameter Extraction Specific Constant Config Data
PARAMETER_EXCEL_COLUMN_DATE_INDEX = "B2"
PARAMETER_EXCEL_COLUMN_CIRCLE_INDEX = "B3"
REQUEST = "Request"
SKIP_ROWS = [0, 1, 2, 3]
PARAMETER_EXTRACTION_REQUIRED_COLUMNS = [
    "CellNames",
    "SiteNames",
    "MO_Name",
    "Parameter_Name",
    "Related_to",
    "Conditions",
]

# Data Table Path
# PARSED_DATA_PATH_DREMIO = '''"nbi_hdfs"."app"."ankit"."cm-parser-nokia"."output"."bihar-cm-splitxml_output2"'''
PARSED_DATA_PATH_DREMIO = """hdfs.app.output.Eri_AP_4G"""
PARSED_DATA_PATH_HDFS = "/app/output/{vendor}_{circle}_{tech}"
# PARSED_DATA_PATH_DREMIO = '''hdfs.app.temp."2023_05_and_06_output"."NOKIA_KL"'''
# PARSED_DATA_PATH_DREMIO = '''hdfs.app.temp."2023_05_and_06_output"."NOKIA_KL"'''
# MDB_PATH_DREMIO = '''"nbi_hdfs".app.ankit."cm-parser-nokia"."audit_files"."mdbData_BIH.csv"'''
MDB_PATH_DREMIO = 'hdfs.app.mdb."mdbData_{0}_{1}_{2}.csv"'
DREMIO_RULE_SPACE = "BASELINE_AUDIT_{0}_{1}_{2}"
# DREMIO_SPACE = 'TEST4_CM_PARSER_{0}_{1}_{2}'
VENDOR_COL_NAME_RULE_SHEET = "VENDOR"
CIRCLE_COL_NAME_RULE_SHEET = "CIRCLE"
TECHNOLOGY_COL_NAME_RULE_SHEET = "TECHNOLOGY"
EXTENSION_TYPE_COL_NAME_RULE_SHEET = "DUMP_TYPE"
UNDERSCORE = "_"
DOUBLE_UNDERSCORE = "__"
# Redis connection
REDIS_URL = "redis://10.174.134.67:6379"
UNDERSCORE = "_"
DOUBLE_UNDERSCORE = "__"
# API settings
SECURITY_TOKEN = "<put-security-token-here>"
MAX_RECORDS_IN_RESPONSE = 500

# Output Files location
OUTPUT_REPORT_LOCATION = "/home/dremio/output/{0}_{1}_{2}"
SPLIT_FILE_LOCATION = "/home/dremio/output/{0}_{1}_{2}"
FINAL_REPORT_GZIP_PATH = "/home/dremio/output"
NETWORK_DUMP_REPORT_NAME = "NETWORK_DUMP"
RULE_REPORT_NAME = "RULEBASED_REPORT"
RULE_REPORT_FILE_NAME = "RULEBASED_AUDIT_REPORT_{date}"
RULE_REPORT_SUMMARY_NAME = "RULEBASED_SUMMARY_REPORT"
RULE_REPORT_SUMMARY_COUNT = "RULE_REPORT_SUMMARY_COUNT"
DELTA_REPORT_NAME = "DELTA_REPORT"
PARAMETER_EXTRACTION_PATH_NAME = "PARAMETER_EXTRACTION"
PARAMETER_REPORT_NAME = "PARAMETER_REPORT"
TEMP_FOLDER_PATH = "/home/dremio/cm_parser/automation/temp"
# OUTPUT_FOLDER_PATH = "/home/dremio/cm_parser/automation/output"
RULE_UPDATE_EXCEL_FILE_NAME = "rule_file_original_{0}_{1}_{2}.xlsx"
RULE_UPDATE_OUTPUT_FILE_NAME = "rule_file_original_{0}_{1}_{2}.csv"
RULEBASED_INPUT_CSV_PATH = "RULEBASED_INPUT"
FILTER_STRING_LIST = ["LNCEL", "NRCELL"]
CONFIG_OUTPUT_PATH = "/home/hadoop/shiv/nokia/cr_and_script/input/config"

FINAL_REPORT = "FINAL_REPORT"
column_list = f""" PARAMS,INDEX, PARENT_MO, "VALUE" as VALUE1"""
NOKIA_CATEGORY_GROUP_1 = [""]
NOKIA_CATEGORY_GROUP_2 = []
NOKIA_CATEGORY_GROUP_3 = []
NOKIA_CATEGORY_GROUP_4 = []
MNC_CIRCLE_MAPPING = {
    "AP": "49",
    "ASM": "56",
    "BIH": "52",
    "CHN": "40",
    "DL": "10",
    "GUJ": "98",
    "HAR": "96",
    "HP": "3",
    "JK": "55",
    "KL": "95",
    "KK": "45",
    "KOL": "31",
    "MAH": "90",
    "MP": "93",
    "MUM": "92",
    "NE": "16",
    "ORI": "53",
    "PB": "2",
    "RAJ": "70",
    "TN": "94",
    "UPE": "54",
    "UPW": "97",
    "WB": "51",
}

MDB_CELLID_COL = "CELLID"
MDB_CIRCLE_COL = "Circle"
MDB_CM_CIRCLE_COL = "CM_Circle"
MDB_CLASS_COL = "Class"
MDB_CREATE_AT_COL = "Created_at"
MDB_MRBTS_COL = "MRBTS"
MDB_OSS_COL = "OSS"
MDB_PARENT_MO_COL = "Parent_MO"
MDB_SITEID_COL = "SITEID"
MDB_TECH = "4G"
MDB_TECH_COL = "Tech"
MDB_VENDOR = "Nokia"
MDB_VENDOR_COL = "Vendor"
REQUIRED_MDB_COLS = [
    "CELLID",
    "CM_Circle",
    "Circle",
    "Class",
    "Created_at",
    "MRBTS",
    "OSS",
    "Parent_MO",
    "SITEID",
    "Tech",
    "Vendor",
]
MDB_CELLID_COL = "CELLID"
MDB_CIRCLE_COL = "Circle"
MDB_CM_CIRCLE_COL = "CM_Circle"
MDB_CLASS_COL = "Class"
MDB_CREATE_AT_COL = "Created_at"
MDB_MRBTS_COL = "MRBTS"
MDB_OSS_COL = "OSS"
MDB_PARENT_MO_COL = "Parent_MO"
MDB_SITEID_COL = "SITEID"
MDB_TECH = "4G"
MDB_TECH_COL = "Tech"
MDB_VENDOR = "Nokia"
MDB_VENDOR_COL = "Vendor"
REQUIRED_MDB_COLS = [
    "CELLID",
    "CM_Circle",
    "Circle",
    "Class",
    "Created_at",
    "MRBTS",
    "OSS",
    "Parent_MO",
    "SITEID",
    "Tech",
    "Vendor",
]
MDB_REPORT_PATH = "/home/dremio/output/{0}_{1}_{2}/MDB_REPORT/{3}"
MDB_REPORT_BACKUP_PATH = "/home/dremio/output/{0}_{1}_{2}/MDB_REPORT_BKUP/{3}"
MDB_FILE_NAME = "mdbData_{0}_{1}_{2}.csv"
MDB_REMOTE_SERVER_PATH = "/home/dremio/data_from_98/mdb/{0}"
MDB_PATH_HDFS = "/app/mdb/{0}"

OUTPUT_AUDIT_REPORT_COLUMNS = '''"Parent_MO", "PARAMS" AS "Param_Name", "VALUE" AS "CURRENT_VALUE", "SITEID", "CELLID", "FILENAME"'''
PARAMETER_COLUMN_NAME = "Parameter_Name"

# SSH Connection
SSH_HOST = "10.174.130.99"
SSH_PORT = 22
SSH_USERNAME = "dremio"
SSH_PASSWORD = "Ericsson@123"
# SSH_USERNAME = "root"
# SSH_PASSWORD = "We!come2$"


DREMIO_REST_LOGIN_ENDPOINT = "http://{0}:{1}/apiv2/login"
DREMIO_REST_QUERY_ENDPOINT = "http://{0}:{1}/api/v3/sql"
DREMIO_REST_CONTENT_TYPE = "application/json"
DREMIO_REST_JOB_STATUS_URL = "http://{0}:{1}/api/v3/job/{2}"


# REFELCTION_PARAMETER = {'display': ['Parent_MO', 'PARAMETER', 'CURRENT_VALUE', 'SITEID,CELLID', 'FILENAME', 'Secondary_Rule', 'Baseline_Value'],
#                         'partition': ['dir0'],
#                         'localsort': ['PARAMETER']}
REFLECTION_PARAMETER_DISPLAY = """"Parent_MO", "PARAMETER", "CURRENT_VALUE", "SITEID","CELLID", "FILENAME", "Secondary_Rule", "Baseline_Value" """
REFLECTION_PARAMETER_PARTITION = '''"dir0"'''
REFLECTION_PARAMETER_LOCALSORT = '''"PARAMETER"'''


# Deviation Query Generation
DEVIATION_DREMIO_SPACE = "CM_PARSER_DEVIATION_{0}_{1}_{2}"

# MDB_PARENT_MO_MAPPING = {
#     "ANR": "LNCEL",
#     "ANRPRL": "LNCEL",
#     "ANRPLM": "LNCEL",
#     "ANRPRW": "LNCEL",
#     "CADPR": "LNCEL",
#     "DSCP2PCPMAP": "LNBTS",
#     "DSCP2QMAP": "LNBTS",
#     "FEATCADM": "LNBTS",
#     "LNADJ": "LNCEL",
#     "LNADJG": "LNCEL",
#     "LNBTS": "LNCEL",
#     "LNBTS_FDD": "LNCEL",
#     "LNBTS_TDD": "LNCEL",
#     "MODPR": "LNCEL",
#     "MOPR": "LNCEL",
#     "PSGRP": "LNCEL",
#     "RIAPR": "LNCEL",
#     "RIM": "LNCEL",
#     "SCTP": "LNCEL",
#     "TMSWPR": "LNCEL",
#     "ULCOMP": "LNCEL",
# }

# MOCLASS_PARENT_MO_MAPPING = {
#     "ANR": "ANR",
#     "ANRPRL": "ANRPRL",
#     "ANRPRW": "ANRPRW",
#     "APUCCH_FDD": "LNCEL_FDD",
#     "APUCCH_TDD": "LNCEL_TDD",
#     "CADPR": "CADPR",
#     "DSCP2PCPMAP": "TNLSVC",
#     "DSCP2QMAP": "TNLSVC",
#     "GNFL": "GFIM",
#     "LNBTS_FDD": "LNBTS_FDD",
#     "LNBTS_TDD": "LNBTS_TDD",
#     "MPUCCH_FDD": "LNCEL_FDD",
#     "MPUCCH_TDD": "LNCEL_TDD",
#     "PSGRP": "PSGRP",
#     "SCTP": "SCTP",
#     "TMSWPR": "TMSWPR"
# }


SUMMARY_REPORT_COL_LIST = [
    "MOCLASS",
    "Secondary_Rule",
    "Param_Name",
    "Baseline_Value",
    "Param_Type",
    "TotalCount",
    "Circle",
    "Class",
    "DEVIATION_BLANK_COUNT",
    "DEVIATION_MISSING_COUNT",
    "DeviationCount",
    "DeviationCount(in%)",
    "DL_Status",
]

UPE_OSS_COUNT = "7"
UPE_CELL_COUNT = 108499
UPE_OSS_NAME = ["UPEOSS"]

GUJ_OSS_COUNT = "7"
GUJ_CELL_COUNT = 97605
GUJ_OSS_NAME = ["GJOSS"]

BH_OSS_COUNT = "9"
BH_CELL_COUNT = 97605
BH_OSS_NAME = ["BHOSS"]

MAH_OSS_COUNT = "9"
MAH_CELL_COUNT = 97605
MAH_OSS_NAME = ["MHOSS"]

MUM_OSS_COUNT = "5"
MUM_CELL_COUNT = 97605
MUM_OSS_NAME = ["MUMOSS"]

MP_OSS_COUNT = "7"
MP_CELL_COUNT = 97605
MP_OSS_NAME = ["MPOSS"]

KL_OSS_COUNT = "5"
KL_CELL_COUNT = 69202
KL_OSS_NAME = ["KLOSS"]

ORI_OSS_COUNT = "5"
ORI_CELL_COUNT = 64487
ORI_OSS_NAME = ["ORIOSS"]

WB_OSS_COUNT = "5"
WB_CELL_COUNT = 94302
WB_OSS_NAME = ["WBOSS"]


# SharePoint Configs
ACCESS_TOKEN_CONN = "accounts.accesscontrol.windows.net"
HEADERS_SHAREPOINT_AUTH = {
    "Header": {
        "content-type": "application/x-www-form-urlencoded",
        "cache-control": "no-cache",
    }
}
SHAREPOINT_CLIENT_ID = "f8a0ae98-f62d-44bb-944f-15f4e6c14347"
SHAREPOINT_CLIENT_SECRET = "BNnvPD4FAL+IxVeFBqVGaFTgIe1cj6OKEnvREDxjzj0="
SHAREPOINT_RESOURCE_ID = "00000003-0000-0ff1-ce00-000000000000/ericsson.sharepoint.com@92e84ceb-fbfd-47ab-be52-080c6b87953f"
SHAREPOINT_AUTH_URI = "https://accounts.accesscontrol.windows.net/92e84ceb-fbfd-47ab-be52-080c6b87953f/tokens/OAuth/2"
SHAREPOINT_URL = "https://ericsson.sharepoint.com/sites/nokia_cm_parser/_api/web"
SHAREPOINT_SOURCE_PATH = "C:/Users/ekjaain/Downloads/test_sharepoint"
SHAREPOINT_SOURCE_PATH = (
    "C:/Users/ekjaain/Downloads/reports/NETWORK_DUMP__NOKIA_4G_KL__20230614.tar.gz"
)
SHAREPOINT_DESTINATION_PATH = "temp"
SHAREPOINT_SITENAME = "nokia_cm_parser"
SHAREPOINT_MAX_RETRY_COUNT = 3
