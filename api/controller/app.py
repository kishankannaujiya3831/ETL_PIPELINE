import os
import sys

# sys.path.append("/home/dremio/automation/api")

import multiprocessing
from time import time
from datetime import date, timedelta, datetime

import numpy as np
from flask_cors import CORS
from flask import Flask, request, jsonify


from utilities.utility import (
    dremio_connection,
    get_num_of_cores_on_os,
    get_http_req_parameter,
    check_empty_variables,
    get_final_list,
    # gz_files_in_dir,
    is_valid_date,
    get_nested_folders,
    get_rule_df_from_request,
)

from dao.main import execute_the_rules, create_the_rules


from config.config import (
    DREMIO_DATA_SOURCE_NAME,
    # DREMIO_DEFAULT_COLUMNS,
    # OUTPUT_REPORT_LOCATION,
    # FINAL_REPORT,
    # NETWORK_DUMP_REPORT_NAME,
    # FINAL_REPORT_GZIP_PATH,
    PARSED_DATA_PATH_HDFS,
)

from dao.dremio_query import MOCLASS_LIST_QUERY


def init_config(application):
    application.config.from_object("config")


def create_app():
    application = Flask(__name__)
    init_config(application)
    CORS(application)
    return application


# Initializing Flask app
app = create_app()


@app.route("/welcome", methods=["GET", "POST"])
def welcome():
    """
    Welcome
    """
    return "Hello World"


@app.route("/network-dump-report", methods=["GET", "POST"])
def network_dump_report():
    content = request.get_json()
    vendor, tech, circle, report_date, moincl, moexcl = get_http_req_parameter(content)
    start_time = time()
    msg = None
    try:
        if not check_empty_variables(
            vendor, tech, circle, report_date
        ) and is_valid_date(report_date):
            dremio_conn = dremio_connection()
            query_args = {"vendor": vendor, "tech": tech, "circle": circle}
            # moclass_list_query = MOCLASS_LIST_QUERY.format(**query_args)
            print("check 1")
            folder_list = get_nested_folders(
                dremio_conn=dremio_conn,
                source=DREMIO_DATA_SOURCE_NAME,
                folder_path=PARSED_DATA_PATH_HDFS.format(**query_args),
            )
            print("check 2")
            mo_list = [item.split("=")[1] for item in folder_list]
            print("check 3")
            print("number of moclass: ")
            print(len(mo_list))

            # res = dremio_conn.run_query(moclass_list_query)
            # mo_list = list(res[DREMIO_DEFAULT_COLUMNS])
            mo_list = get_final_list(mo_list, moincl, moexcl)
            # Create a list of the constant value repeated for the length of arg1_list
            args = [(mo, report_date, vendor, tech, circle) for mo in mo_list]
            with multiprocessing.Pool(
                processes=get_num_of_cores_on_os(mo_list)
            ) as pool:
                pool.map(dremio_conn.network_dump_query, args)
            msg = "NW Dump Report Generated Successfully."
        else:
            msg = "VENDOR, TECHNOLOGY, CIRCLE, REPORT-DATE Can not be Empty and report date should be in format YYYYMMDD"

        end_time = time()
        elapsed_time = end_time - start_time  # calculate elapsed time
        print(f"Elapsed time: {elapsed_time} seconds")
    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
    finally:
        # csvpath = os.path.join(
        #     OUTPUT_REPORT_LOCATION.format(vendor.upper(), circle.upper(), tech.upper()),
        #     NETWORK_DUMP_REPORT_NAME,
        #     report_date,
        # )
        # outpath = os.path.join(FINAL_REPORT_GZIP_PATH, FINAL_REPORT)
        # gz_files_in_dir(
        #     csvpath,
        #     outpath,
        #     NETWORK_DUMP_REPORT_NAME,
        #     repdate,
        #     vendor.upper(),
        #     tech.upper(),
        #     cir.upper(),
        # )
        return jsonify({"msg": msg})


@app.route("/rule-trigger", methods=["GET", "POST"])
def rule_trigger():
    dremio_conn = dremio_connection()
    rule_config = get_rule_df_from_request(request)
    return_msg = execute_the_rules(rule_config, dremio_conn)

    return return_msg


@app.route("/rule-update", methods=["GET", "POST"])
def rule_update():
    dremio_conn = dremio_connection()
    rule_config = get_rule_df_from_request(request)
    return_msg = create_the_rules(rule_config, dremio_conn)

    return return_msg


if __name__ == "__main__":
    app.run(debug=True)


#
