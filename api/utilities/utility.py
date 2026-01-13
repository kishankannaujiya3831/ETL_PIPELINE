# from dao.DremioRest import DremioRest
import os
import json
import logging

from io import BytesIO
import numpy as np
from dao.dremio_rest import DremioRest
import psutil
import pandas as pd
import openpyxl
import requests

from dao.SSHConnection import SSHConnection
from datetime import date, timedelta, datetime

from config.config import (
    DREMIO_HOST,
    DREMIO_PORT,
    DREMIO_USERNAME,
    DREMIO_PASSWORD,
    MDB_CIRCLE_COL,
    MNC_CIRCLE_MAPPING,
    MDB_CELLID_COL,
    MDB_CM_CIRCLE_COL,
    MDB_CLASS_COL,
    MDB_CREATE_AT_COL,
    MDB_MRBTS_COL,
    MDB_OSS_COL,
    MDB_PARENT_MO_COL,
    MDB_SITEID_COL,
    MDB_TECH,
    MDB_TECH_COL,
    MDB_VENDOR,
    MDB_VENDOR_COL,
    PARSED_DATA_PATH_DREMIO,
    MDB_PATH_DREMIO,
    REQUIRED_MDB_COLS,
    MDB_REPORT_PATH,
    MDB_FILE_NAME,
    MDB_PATH_HDFS,
    MDB_REMOTE_SERVER_PATH,
    PAYLOAD_DATE_FORMAT,
    VENDOR_COL_NAME_RULE_SHEET,
    CIRCLE_COL_NAME_RULE_SHEET,
    TECHNOLOGY_COL_NAME_RULE_SHEET,
    EXTENSION_TYPE_COL_NAME_RULE_SHEET,
    UNDERSCORE,
    DOUBLE_UNDERSCORE,
    CONFIG_OUTPUT_PATH,
)

logger = logging.getLogger(__name__)


def is_select(sql):
    clean_sql = sql.strip().upper()
    return clean_sql.startswith("SELECT") or clean_sql.startswith("WITH")


def str_is_true(string):
    return string.lower() in ["true", "1", "t", "y", "yes"]


def dremio_connection():
    dremio_conn = DremioRest(DREMIO_HOST, DREMIO_PORT, DREMIO_USERNAME, DREMIO_PASSWORD)
    return dremio_conn


def get_num_of_cores_on_os(MONames):
    # print("makedironos method called:", path)
    print("MO----", len(MONames))
    print("PSUTIL----", int(psutil.cpu_count() * 0.75))
    try:
        if len(MONames) > int(psutil.cpu_count() * 0.75):
            return int(psutil.cpu_count() * 0.75)
        else:
            return len(MONames)
    except Exception as e:
        print(str(e))
        return int(psutil.cpu_count() * 0.75)


def savedataintocsv(
    outputfilepath, csvfilename, headervaldict, fileextension, chunk_size=1000000
):
    # writing data to csv file
    try:
        df = pd.DataFrame(headervaldict)
        df_size = len(df.index)
        if fileextension == "TEXT":
            if df_size > chunk_size:
                for i, start in enumerate(range(0, df_size, chunk_size)):
                    filename = csvfilename + UNDERSCORE + str(i) + ".txt"
                    filepath = os.path.join(outputfilepath, filename)
                    temp = df.loc[start : start + chunk_size - 1]
                    temp.to_csv(filepath, encoding="utf-8", index=False)
            else:
                filename = csvfilename + ".txt"
                filepath = os.path.join(outputfilepath, filename)
                df.to_csv(filepath, encoding="utf-8", index=False)
        else:
            if df_size > chunk_size:
                for i, start in enumerate(range(0, df_size, chunk_size)):
                    filename = csvfilename + UNDERSCORE + str(i) + ".csv"
                    filepath = os.path.join(outputfilepath, filename)
                    temp = df.loc[start : start + chunk_size - 1]
                    temp.to_csv(filepath, encoding="utf-8", index=False)
            else:
                filename = csvfilename + ".csv"
                filepath = os.path.join(outputfilepath, filename)
                df.to_csv(filepath, encoding="utf-8", index=False)
        # with open(os.path.join(outputpath, csvfilename) + ".csv", 'w', newline='') as csvfile:
        #     writer = csv.DictWriter(csvfile, headerslist)
        #     writer.writeheader()
        #     writer.writerows(headervaldict)

    except Exception as e:
        print(e)
        # logger.info("ERROR IN DATA TO CSV:".format(str(e)))


def split_dataframe_save_data(
    big_df: pd.DataFrame, output_location, report_type, file_name, chunk_size=1000000
):
    """
    Gets the large pandas DataFrame and devided it into smaller DataFrames by the limit of number of rows.
    """
    try:
        output_location = os.path.join(output_location, report_type)
        makeDirsonOS(output_location)
    except Exception as err:
        print(err)
        raise Exception(
            "Error While Creating {output_location} Directory".format(output_location)
        )

    try:
        number_of_chunks = len(big_df) // chunk_size + 1
        for i in range(number_of_chunks):
            start = i * chunk_size
            end = (i + 1) * chunk_size
            out_file_path = os.path.join(output_location, f"{file_name}_{i}.csv")
            big_df[start:end].to_csv(out_file_path, index=False)
    except Exception as e:
        print(e)


def write_records_to_csv(records, filename, reportName):
    data_df = pd.DataFrame(records)
    global_cols = data_df.columns.to_list()
    global_cols.remove("PARAMS")
    global_cols.remove("VALUE")
    data_df = data_df.pivot(index=global_cols, columns="PARAMS", values="VALUE")
    data_df.reset_index()
    print("---------", data_df.columns)
    moclass_value = data_df["MOCLASS"].to_list()[0]
    print(moclass_value)
    out_file_path = os.path.join(
        OUTPUT_REPORT_LOCATION, reportName, f"{moclass_value}_{filename}.csv"
    )
    # df = pd.DataFrame(records)
    data_df.to_csv(out_file_path, index=False, header=False, mode="a")


def get_vds_in_space(dremio_conn, space):
    """
    Returns the list of all the Virtual DataSet present in a Dremio Space.
    """
    base_url = f"http://{DREMIO_HOST}:{DREMIO_PORT}/api/v3/catalog/by-path/{space}"
    res = requests.get(base_url, headers=dremio_conn.headers, timeout=20)
    res = res.json()
    res = res.get("children")
    kpi_list = [item["path"][1] for item in res]
    return kpi_list


def get_nested_folders(dremio_conn, source, folder_path):
    """
    Returns list of subfolders present inside a folder using dremio api.
    Arguments:
    1. dremio_conn: Dremio Connection Object
    2. source: Data Source Mounted in Dremio
    3. folder_path: Path of the folder
    """
    base_url = (
        f"http://{DREMIO_HOST}:{DREMIO_PORT}/apiv2/source/{source}/folder{folder_path}"
    )
    res = requests.get(base_url, headers=dremio_conn.headers, timeout=20)
    res = res.json()
    folders_json = res["contents"]["folders"]
    folder_list = [item["name"] for item in folders_json]
    return folder_list


def create_Query_List(mo_list):
    return None


def parse_input_excel_file(file_path):
    wb_obj = openpyxl.load_workbook(file_path)
    request_sheet = wb_obj[REQUEST]
    date = request_sheet[PARAMETER_EXCEL_COLUMN_DATE_INDEX].value.strftime(
        PAYLOAD_DATE_FORMAT
    )
    circle = request_sheet[PARAMETER_EXCEL_COLUMN_CIRCLE_INDEX].value
    condition_df = pd.read_excel(file_path, sheet_name=REQUEST, skiprows=SKIP_ROWS)
    condition_df = condition_df[PARAMETER_EXTRACTION_REQUIRED_COLUMNS]
    return date, circle, condition_df


def validate_mdb(mdb_file):
    try:
        mdb_df = pd.read_csv(mdb_file)
        curr_mdb_cols = mdb_df.columns.tolist()
        if curr_mdb_cols == REQUIRED_MDB_COLS:
            return {"status": True, "error": None}
        else:
            error = f"""The Uploaded MDB File is NOT Valid
    Please Upload the MDB with the below Schema and having the Same Order of Columns
    {REQUIRED_MDB_COLS}"""
            return {"status": False, "error": error}
    except pd.errors.ParserError:
        error = "Updating Failed: Currepted MDB File Uploaded"
        return {"status": False, "error": error}
    except pd.errors.EmptyDataError:
        error = "Updating Failed: Empty MDB File Uploaded"
        return {"status": False, "error": error}


def get_new_mdb_record_query(vendor, cir, tech):
    case_when_part = ""
    for item in MNC_CIRCLE_MAPPING.items():
        case_when_part += f"""    WHEN "VALUE" = '{item[0]}' THEN '{item[1]}'\n"""
    case_when_part = f"""CASE
{case_when_part}
END AS {MDB_CIRCLE_COL}"""

    query = f"""
SELECT SPLIT_PART("MOCLASS=LNCEL".PARENT_MO, '/', 5) AS "{MDB_CELLID_COL}",
'{CIRCLE_COL_NAME_RULE_SHEET}' AS "{MDB_CM_CIRCLE_COL}",
{case_when_part},
'' AS "{MDB_CLASS_COL}",
'' AS "{MDB_CREATE_AT_COL}",
SPLIT_PART("MOCLASS=LNCEL".PARENT_MO, '/', 3) AS "{MDB_MRBTS_COL}",
SPLIT_PART("MOCLASS=LNCEL".PARENT_MO, '/', 1) AS "{MDB_OSS_COL}",
"MOCLASS=LNCEL"."{MDB_PARENT_MO_COL}",
SPLIT_PART("MOCLASS=LNCEL".PARENT_MO, '/', 4) AS "{MDB_SITEID_COL}",
'{MDB_TECH}' AS "{MDB_TECH_COL}",
'{MDB_VENDOR}' AS "{MDB_VENDOR_COL}"
FROM {PARSED_DATA_PATH_DREMIO}."MOCLASS=LNCEL" WHERE "PARAMS"='mnc' and "Parent_MO" IN (
    SELECT DISTINCT PARENT_MO FROM {PARSED_DATA_PATH_DREMIO}."MOCLASS=LNCEL" WHERE "Parent_MO" NOT IN (
        SELECT Parent_MO FROM {MDB_PATH_DREMIO.format(vendor,cir,tech)}
    ) AND dir0=CONCAT('DATE=', REPLACE(TO_CHAR(DATE_ADD(CURRENT_DATE, 0), 'YYYY-MM-DD'), '-', ''))
)
"""
    return query


def get_new_mdb_record_query_5G(vendor, cir, tech):
    case_when_part = ""
    for item in MNC_CIRCLE_MAPPING.items():
        case_when_part += f"""    WHEN "VALUE" = '{item[0]}' THEN '{item[1]}'\n"""
    case_when_part = f"""CASE
{case_when_part}
END AS {MDB_CIRCLE_COL}"""

    query = f"""
SELECT SPLIT_PART("MOCLASS=NRBTS".PARENT_MO, '/', 4) AS "{MDB_CELLID_COL}",
'{cir}' AS "{MDB_CM_CIRCLE_COL}",
{case_when_part},
'' AS "{MDB_CLASS_COL}",
'' AS "{MDB_CREATE_AT_COL}",
SPLIT_PART("MOCLASS=NRBTS".PARENT_MO, '/', 3) AS "{MDB_MRBTS_COL}",
SPLIT_PART("MOCLASS=NRBTS".PARENT_MO, '/', 1) AS "{MDB_OSS_COL}",
"MOCLASS=NRBTS"."{MDB_PARENT_MO_COL}",
SPLIT_PART("MOCLASS=NRBTS".PARENT_MO, '/', 4) AS "{MDB_SITEID_COL}",
'{tech}' AS "{MDB_TECH_COL}",
'{vendor}' AS "{MDB_VENDOR_COL}"
FROM {PARSED_DATA_PATH_DREMIO}."MOCLASS=NRBTS" WHERE "PARAMS"='mnc' and "Parent_MO" IN (
    SELECT DISTINCT PARENT_MO FROM {PARSED_DATA_PATH_DREMIO}."MOCLASS=NRBTS" WHERE "Parent_MO" NOT IN (
        SELECT Parent_MO FROM {MDB_PATH_DREMIO.format(vendor,cir,tech)}
    ) AND dir0=CONCAT('DATE=', REPLACE(TO_CHAR(DATE_ADD(CURRENT_DATE, 0), 'YYYY-MM-DD'), '-', ''))
)
"""
    return query


def mdb_update(vendor, cir, tech):
    ssh_conn = None
    try:
        dremio_conn = dremio_connection()
        if tech == "4G":
            query = get_new_mdb_record_query(vendor, cir, tech)
        elif tech == "5G":
            query = get_new_mdb_record_query_5G(vendor, cir, tech)
        new_mdb_records_df = dremio_conn.run_query(query)

        curr_cols = new_mdb_records_df.columns.tolist()
        if curr_cols.sort() != REQUIRED_MDB_COLS.sort():
            error = "New Records Done, Not Matching MDB Schema"
            print(error)
            return error
        # date_minus_one = str(date.today())
        date_minus_one = str(date.today() - timedelta(days=0))
        date_minus_two = str(date.today() - timedelta(days=1))
        mdb_file_path = MDB_REPORT_PATH.format(
            vendor, cir, tech, MDB_FILE_NAME.format(vendor, cir, tech)
        )
        # makeDirsonOS(os.path.dirname(mdb_file_bkup_path))
        curr_mdb_df = pd.read_csv(mdb_file_path)
        updated_mdb_df = pd.concat([curr_mdb_df, new_mdb_records_df])
        mdb_backup_file_path = (
            MDB_FILE_NAME.format(vendor, cir, tech).replace(".csv", "")
            + "_"
            + date_minus_two
            + ".csv"
        )
        curr_mdb_new_path = MDB_REPORT_BACKUP_PATH.format(
            vendor, cir, tech, mdb_backup_file_path
        )
        curr_mdb_df.to_csv(curr_mdb_new_path)
        updated_mdb_df.to_csv(mdb_file_path, index=False)
        ssh_conn = SSHConnection()
        ssh_conn.put_file_to_remote_server(
            mdb_file_path,
            MDB_REMOTE_SERVER_PATH.format(MDB_FILE_NAME.format(vendor, cir, tech)),
        )
        ssh_conn.put_file_to_remote_hdfs(
            MDB_REMOTE_SERVER_PATH.format(MDB_FILE_NAME.format(vendor, cir, tech)),
            MDB_PATH_HDFS.format(MDB_FILE_NAME.format(vendor, cir, tech)),
        )
    except Exception as ex:
        print(ex)
    finally:
        if ssh_conn is not None:
            ssh_conn.ssh_conn.close()
        csvpath = MDB_REPORT_PATH.format(
            vendor, cir, tech, MDB_FILE_NAME.format(vendor, cir, tech)
        )
        outpath = os.path.join(FINAL_REPORT_GZIP_PATH, FINAL_REPORT)
        gz_files_in_dir(
            csvpath,
            outpath,
            "MDB_REPORT",
            date_minus_one.replace("-", ""),
            vendor.upper(),
            tech.upper(),
            cir.upper(),
        )


def updateRuleFile(rule_df: pd.DataFrame):
    """
    This function adds unique KPI_NAME to each rule present in rule file.
    """
    # Sorting DataFrame Rows by MOCLASS
    rule_df = rule_df.sort_values(by=["MOCLASS"])

    # If KPI_NAME Column is already in df, return same rule_df.
    if "KPI_NAME" in rule_df.columns.tolist():
        return rule_df

    # Sorting DataFrame Columns in a particular order.
    rule_df = rule_df.filter(
        items=[
            "MOCLASS",
            "Param_Name",
            "Include_CR",
            "Baseline_Value",
            "Param_Type",
            "Secondary_Rule",
            "Class",
            "Circle",
        ]
    )

    rule_df["MOCLASS"] = rule_df["MOCLASS"].str.strip().str.upper()

    kpi_name_list = []
    counter = 0
    prev_mo = rule_df["MOCLASS"][0]
    for _, row in rule_df.iterrows():
        # print(row['Secondary_Rule'])
        if isinstance(row["Secondary_Rule"], float):
            kpi_name_list.append(f"{row['MOCLASS']}_NS".upper())
        else:
            moclass = row["MOCLASS"]
            if prev_mo != moclass:
                counter = 1
            else:
                counter += 1

            kpi_name_list.append(f"{moclass}_S_{counter}".upper())
            prev_mo = moclass

    # print(kpi_name_list)
    rule_df["KPI_NAME"] = kpi_name_list

    # Sorting DataFrame Columns in a particular order.
    rule_df = rule_df[
        [
            "KPI_NAME",
            "MOCLASS",
            "Param_Name",
            "Include_CR",
            "Baseline_Value",
            "Param_Type",
            "Secondary_Rule",
            "Class",
            "Circle",
        ]
    ]

    return rule_df


def getDELTAPARAMETERS(jsonContent):
    """remove white spaces"""
    return (
        jsonContent.get("VENDOR").upper(),
        jsonContent.get("TECHNOLOGY").upper(),
        jsonContent.get("CIRCLE").upper(),
        jsonContent.get("PRE-DATE"),
        jsonContent.get("POST-DATE"),
        jsonContent.get("MOCLASSINCLUDES"),
        jsonContent.get("MOCLASSEXCLUDES"),
    )


def get_http_req_parameter(jsonContent):
    """remove white spaces"""
    return (
        jsonContent.get("VENDOR").upper(),
        jsonContent.get("TECHNOLOGY").upper(),
        jsonContent.get("CIRCLE").upper(),
        jsonContent.get("REPORT-DATE"),
        jsonContent.get("MOCLASSINCLUDES"),
        jsonContent.get("MOCLASSEXCLUDES"),
    )


def getRuleBasedPARAMETERS(jsonContent):
    """remove white spaces"""
    return (
        jsonContent.get("VENDOR").upper(),
        jsonContent.get("TECHNOLOGY").upper(),
        jsonContent.get("CIRCLE").upper(),
        jsonContent.get("KPI_INCLUDE") or [],
        jsonContent.get("KPI_EXCLUDE") or [],
    )


def check_empty_variables(*args):
    return any(arg == "" or arg is None for arg in args)


def is_post_date_greater(pre_date, post_date):
    pre_date_dt = datetime.strptime(pre_date, PAYLOAD_DATE_FORMAT).date()
    post_date_dt = datetime.strptime(post_date, PAYLOAD_DATE_FORMAT).date()

    return post_date_dt > pre_date_dt


def get_final_list(original_list, include_list, exclude_list):
    if (
        not include_list and not exclude_list
    ):  # Use Case 1: Include and Exclude lists are empty
        return original_list
    elif include_list:  # Use Case 2: Include list is not empty
        return include_list
    elif exclude_list:  # Use Case 3: Exclude list is not empty
        return [item for item in original_list if item not in exclude_list]
    else:
        return original_list


def gz_files_in_dir(csvpath, outpath, reportName, reportDate, ven, tech, cir):
    os.chdir(outpath)
    # tar -cvzf - /home/dremio/output/Nokia_KL/NETWORK_DUMP/20230506/ | split --bytes=100MB - network_dump_test.tar.gz.

    # os.system(
    #     'tar -cvzf - ' + csvpath+'/ | split --bytes=100MB - ' + reportName + DOUBLE_UNDERSCORE + ven + UNDERSCORE + tech + UNDERSCORE + cir + DOUBLE_UNDERSCORE + reportDate + '.tar.gz')
    os.system(
        "tar -zcvf "
        + reportName
        + DOUBLE_UNDERSCORE
        + ven
        + UNDERSCORE
        + tech
        + UNDERSCORE
        + cir
        + DOUBLE_UNDERSCORE
        + reportDate
        + ".tar.gz "
        + csvpath
        + "/"
    )


def makeDirsonOS(path):
    try:
        if not os.path.exists(path):
            os.makedirs(path)
    except Exception as e:
        print(str(e))


def is_valid_date(date_string):
    try:
        datetime.strptime(date_string, "%Y%m%d")
        return True
    except ValueError:
        return False


def get_df_status(count):
    if str(count) == "nan":
        return "PARAMETER NOT FOUND"
    if int(count) == 0:
        return "ZERO DEVIATION"
    if int(count) > 0:
        return "DEVIATION"


def get_fast_scandir_files(ext, dir, fileNames):  # dir: str, ext: list
    subfolders, files = [], []
    for f in os.scandir(dir):
        if f.is_dir():
            subfolders.append(f.path)
        if f.is_file():
            if os.path.splitext(f.name)[1].lower() in ext:
                if not os.path.splitext(f.name)[0] in fileNames:
                    files.append(f.path)

    for dir in list(subfolders):
        sf, f = get_fast_scandir_files(ext, dir, fileNames)
        subfolders.extend(sf)
        files.extend(f)
    return subfolders, files


def get_rule_df_from_request(request):
    try:
        rule_file = request.files["file"]

        if rule_file.filename is None or rule_file.filename == "":
            print("No Selected File")
            msg = "Invalid Excel input file. Please send valid input excel file"

        rule_file_data = rule_file.read()
        rule_df = pd.read_excel(
            BytesIO(rule_file_data),
            sheet_name=[
                "RULE_BASED_CONFIG",
                "RULE_TRIGGER",
                "REPORT_CONFIG",
                "FILTER",
                "DETAILS",
            ],
            # keep_default_na=False
        )

        return rule_df

    except Exception as ex:
        raise ValueError("Invalid Input File")


def readExcel(rule_config, taskID):
    """READ EXCEL DATA"""
    try:
        dict1 = {}

        # details_df = pd.read_excel(INPUTPATH,sheet_name='DETAILS',keep_default_na=False).astype(str)
        details_df = rule_config.get("DETAILS")
        vendor = details_df.loc[0, VENDOR_COL_NAME_RULE_SHEET].upper()
        circle = details_df.loc[0, CIRCLE_COL_NAME_RULE_SHEET].upper()
        circle_cr = details_df.loc[0, "CREATE_CR4_CIRCLE"]
        tech = details_df.loc[0, TECHNOLOGY_COL_NAME_RULE_SHEET].upper()
        dump_type = details_df.loc[0, EXTENSION_TYPE_COL_NAME_RULE_SHEET]
        report_type = details_df.loc[0, "REPORT_TYPE"]
        userID = details_df.loc[0, "USER ID"]
        email = details_df.loc[0, "USER_EMAILID"]
        reportDate = details_df.loc[0, "REPORT_DATE"]
        reportDate = reportDate.strftime(r"%Y%m%d")

        if circle:
            key = (
                vendor
                + UNDERSCORE
                + circle
                + UNDERSCORE
                + tech
                + UNDERSCORE
                + dump_type
            )
        else:
            key = vendor + UNDERSCORE + tech + UNDERSCORE + dump_type
        dbname = str(key) + UNDERSCORE + str(userID)

        """PATH GENERATION"""

        lst1 = []
        lst1.append(vendor)
        lst1.append(tech)
        if circle:
            lst1.append(circle)
        lst1.append(dump_type)
        # lst1.append(userID)

        subvendorpath = os.path.join(*lst1, "CR")
        finalOutPath = os.path.join(CONFIG_OUTPUT_PATH, subvendorpath)

        # cred_df = pd.read_excel(INPUTPATH, sheet_name="FILTER",keep_default_na=False)
        cred_df = rule_config.get("FILTER")
        filter_dict = {
            "Max_Node": cred_df.loc[0, "Max_Node"],
            "Max_Size": int(cred_df.loc[0, "Max_Size(MB)"]) * 1024 * 1024,
            "Max_Record": cred_df.loc[0, "Max_Record(Rows)"],
            "Max_No_XML_File": cred_df.loc[0, "Max_No_XML_File(PerOSS)"],
        }
        # skip_df = pd.read_excel(INPUTPATH, sheet_name='SKIP_ADD', keep_default_na=False)

        # skip_df = rule_config.get("SKIP_ADD")
        # skip_add_dict={"SKIP_ENTIRE_MO_LIST":skip_df['SKIP_ENTIRE_MO_LIST'].tolist(),
        #                 "SKIP_MO_PARAM_LIST":skip_df['SKIP_MO_PARAM_LIST'].tolist(),
        #                 "ADD_ENTIRE_MO_LIST":skip_df['ADD_ENTIRE_MO_LIST'].tolist(),
        #                 "ADD_MO_PARAM_LIST":skip_df['ADD_MO_PARAM_LIST'].tolist()
        #                 }

        # # flag_df = pd.read_excel(INPUTPATH, sheet_name="REPORT_CONFIG", keep_default_na=False)

        flag_df = rule_config.get("REPORT_CONFIG")
        flag_dict = {
            "CSV_CR": flag_df.loc[0, "CSV_CR"],
            "ACTUATION_SCRIPT": flag_df.loc[0, "ACTUATION_SCRIPT"],
            "SCRIPT_TYPE": flag_df.loc[0, "SCRIPT_TYPE"],
        }

        # path_df = helper.excelRead(INPUTPATH, sheetname="Paths", skip_rows=1)
        # credentials_pull, credentials_push, CredMissingElements = CredentialsOperations(INPUTPATH)
        # import pdb;pdb.set_trace()
        # baseline = BaselineOperations(INPUTPATH)
        dict1.update({"Filter": filter_dict})
        # dict1.update({"Skip_Add":skip_add_dict})
        dict1.update({"Flag": flag_dict})
        # dict1.update({"Baseline": baseline})
        # dict1.update({"PullFiles": credentials_pull})
        # dict1.update({"PushFiles": credentials_push})
        dict1.update(
            {
                "CM_PARSER_REPORT_FILES": {
                    "SITE_LEVEL_REPORT": {
                        "REPORT_PROCESSED": 1,
                        "FILE_REPORT_TYPE": "EXCEL",
                    }
                }
            }
        )
        dict2 = {key: dict1}
        # print(dict2)
        # print("Path: ", finalOutPath)
        # if not os.path.exists(finalOutPath):
        #     os.makedirs(finalOutPath)
        # with open(os.path.join(finalOutPath, "Final.json"), "w") as fp:
        #     json.dump(dict2, fp, default=convert, indent=4)

        return {
            "key": key,
            "ReportGenDate": reportDate,
            "dbname": dbname,
            "OutputPath": subvendorpath,
            "outputfile": "Final.json",
            "taskID": taskID,
            "UserEmail": email,
            "UserID": userID,
            "reportDate": reportDate,
            "CREATE_CR4_CIRCLE": circle_cr,
            "Vendor": vendor,
            "Circle": circle,
            "Tech": tech,
            "report_type": report_type,
        }

    except Exception as err:
        logger.error("Error Occured  in readExcel block.\n Error: {}".format(str(err)))


def get_the_query(table_folder_path, table_name):
    rule_query = f"select * from {table_folder_path}{table_name}"
    return rule_query


def execute_the_query(rule_query, dremio_conn):
    if rule_query != None:
        query_result = dremio_conn.dremio_flight_query(rule_query)
    return query_result


def convert(o):
    if isinstance(o, np.int64):
        return int(o)
    raise TypeError
