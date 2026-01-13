from pytz import timezone
from datetime import datetime
import os
import uuid
import sys
import pandas as pd
import json
import logging.config
import multiprocessing


from config.config import (
    MAIN_FOLDER_PATH,
    DREMIO_RULE_SPACE,
    RULE_REPORT_FILE_NAME,
    OUTPUT_REPORT_LOCATION,
)

# from utilities.send_email import EmailNotification
from utilities.utility import (
    readExcel,
    get_num_of_cores_on_os,
    split_dataframe_save_data,
)


logger = logging.getLogger(__name__)


def execute_the_rules(rule_config, dremio_conn):
    try:
        taskid = uuid.uuid4().hex
        received_data = readExcel(rule_config, taskid)
        date = received_data["ReportGenDate"]
        vendor = received_data["Vendor"]
        circle = received_data["Circle"]
        tech = received_data["Tech"]
        report_type = received_data["report_type"]
        dremio_rule_space = DREMIO_RULE_SPACE.format(vendor, circle, tech)
        print("\nthe received data is :\n\n", received_data)

        DETAILS_df = rule_config.get("DETAILS")
        RULE_TRIGGER_df = rule_config.get("RULE_TRIGGER")
        RULE_BASED_CONFIG_df = rule_config.get("RULE_BASED_CONFIG")
        OUTPUT_CONFIG_df = rule_config.get("REPORT_CONFIG")

        # OUTPUT_CONFIG_df = rule_config.get('REPORT_CONFIG')
        # user_email_id = DETAILS_df.loc[0, "USER_EMAILID"]
        # EmailNotification_obj = EmailNotification()

        folder_time_stamp = datetime.now(timezone("Asia/Kolkata")).strftime(
            "%Y_%m_%d__%H_%M_%S"
        )
        file_list_to_mail = []
        file_list_to_mail.append(f"{folder_time_stamp}.zip")
        output_files_path = (
            f"{MAIN_FOLDER_PATH}output_files/script_output/{folder_time_stamp}"
        )

        for i in range(len(RULE_TRIGGER_df)):
            if RULE_TRIGGER_df.loc[i, "TRIGGER_DECISION"] == True:
                print(
                    f"\n-----------INITIATING SCENARIO {RULE_TRIGGER_df.loc[i, 'RULE_NAME']}--------"
                )
                rule_dict = get_rule_details(i, RULE_TRIGGER_df, RULE_BASED_CONFIG_df)
                if pd.isnull(RULE_TRIGGER_df.loc[i, "RULE_NAME"]):
                    print("Execution Completed")
                    break

                else:
                    rule_query_list = []
                    if rule_dict["EXECUTION_TYPE"] == "Run_Time":
                        query_details = get_query_details(
                            rule_dict["FILE_NAMES"],
                            rule_dict["OUTPUT_KPI"],
                            dremio_rule_space,
                        )
                        rule_query = GENERATE_QUERY(
                            rule_dict["RULE_ID"],
                            query_details["table_names"],
                            query_details["col_names"],
                            rule_dict["CONDITION_TYPE"],
                            rule_dict["CONDITIONAL_PARAMETER_EXPRESSION"],
                            date,
                            dremio_rule_space,
                        )

                        if rule_query != None:
                            print("\nthe query that is being executed:", rule_query)
                            # rule_update_df = dremio_conn.dremio_flight_query(rule_query['rule_modify_query'])
                            rule_query_list.append(rule_query["rule_trigger_query"])
                            # query_result = dremio_conn.dremio_flight_query(
                            #     rule_query["rule_trigger_query"]
                            # )
                            # print(query_result.head())

                    elif rule_dict["EXECUTION_TYPE"] == "VDS":
                        # rule_query = get_the_query(DREMIO_RULE_SPACE, rule_dict["RULE_ID"])
                        rule_query = (
                            f"SELECT * FROM {dremio_rule_space}.{rule_dict['RULE_ID']}"
                        )
                        print("\nthe query that is being executed:", rule_query)
                        rule_query_list.append(rule_query)
                        # query_result = execute_the_query(rule_query, dremio_conn)
                        # query_result = dremio_conn.dremio_flight_query(rule_query)
                        # print(query_result.head())

                    query_result_list = []
                    with multiprocessing.Pool(
                        processes=get_num_of_cores_on_os(rule_query_list)
                    ) as pool:
                        query_result_list = pool.map(
                            dremio_conn.dremio_flight_query, rule_query_list
                        )
                    query_result_list = [
                        item for item in query_result_list if not item.empty
                    ]
                    query_result_df = pd.concat(query_result_list)
                    print("!@!@!@CHECK 1@!@!@!@")
                    output_report_location = OUTPUT_REPORT_LOCATION.format(
                        vendor, circle, tech
                    )
                    print("!@!@!@CHECK 2 @!@!@!@")
                    output_report_location = os.path.join(output_report_location, date)
                    print("!@!@!@CHECK 2 @!@!@!@")
                    print(type(query_result_df))
                    if OUTPUT_CONFIG_df.loc[0, "CSV_CR"] == 1:
                        split_dataframe_save_data(
                            query_result_df,
                            output_report_location,
                            report_type,
                            RULE_REPORT_FILE_NAME.format(date=date),
                        )

                        # CrReport(received_data, query_result, scenario_name, template, folder_time_stamp).performOperation()
                        # CrReport(received_data, query_result, folder_time_stamp).generate_oss_wise_cr_report()

        return (
            f"Script has been Generated.\nPlease refer to the given mail.\n\nThank You!"
        )

    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
        return f"Execution Failed: Internal Server Error"


def create_the_rules(rule_config, dremio_conn):
    taskid = uuid.uuid4().hex
    received_data = readExcel(rule_config, taskid)
    print("\nthe received data is :\n\n", received_data)

    date = received_data["ReportGenDate"]
    vendor = received_data["Vendor"]
    circle = received_data["Circle"]
    tech = received_data["Tech"]
    dremio_rule_space = DREMIO_RULE_SPACE.format(vendor, circle, tech)

    ind_time = datetime.now(timezone("Asia/Kolkata")).strftime("%Y_%m_%d__%H_%M_%S")
    folder_path = f"{MAIN_FOLDER_PATH}for_ankit/output_files/rule_output/{ind_time}/"

    RULE_BASED_CONFIG_df = rule_config.get("RULE_BASED_CONFIG")
    RULE_TRIGGER_df = rule_config.get("RULE_TRIGGER")
    OUTPUT_CONFIG_df = rule_config.get("REPORT_CONFIG")

    for i in range(len(RULE_TRIGGER_df)):
        if RULE_TRIGGER_df.loc[i, "TRIGGER_DECISION"] == True:
            print(
                f"\n-----------INITIATING SCENARIO {RULE_TRIGGER_df.loc[i, 'RULE_NAME']}--------"
            )

            rule_dict = get_rule_details(i, RULE_TRIGGER_df, RULE_BASED_CONFIG_df)
            query_details = get_query_details(
                rule_dict["FILE_NAMES"], rule_dict["OUTPUT_KPI"], dremio_rule_space
            )
            rule_query = GENERATE_QUERY(
                rule_dict["RULE_ID"],
                query_details["table_names"],
                query_details["col_names"],
                rule_dict["CONDITION_TYPE"],
                rule_dict["CONDITIONAL_PARAMETER_EXPRESSION"],
                date,
                dremio_rule_space,
            )

            if rule_query != None:
                print("\nthe query that is being executed:", rule_query)
                rule_update_df = dremio_conn.dremio_flight_query(
                    rule_query["rule_modify_query"]
                )
                query_result = dremio_conn.dremio_flight_query(
                    rule_query["rule_output_query"]
                )
                print(query_result.head())

            if OUTPUT_CONFIG_df.loc[0, "CSV_CR"] == 1:
                save_rule_output(folder_path, rule_dict["SCENARIO_NAME"], query_result)

            print(f"\nRULE {rule_dict['RULE_ID']} COMPLETED--------")
            print(f"\nSCENARIO {rule_dict['SCENARIO_NAME']} COMPLETED--------\n\n\n")

    return f"Rule has been created/updated.\nAnd the team will be notified about this over mail.\n\nThank You!"


def get_rule_details(i, RULE_TRIGGER_df, RULE_BASED_CONFIG_df):
    try:
        RULE_ID = RULE_TRIGGER_df.loc[i, "RULE_ID"]
        RULE_NAME = RULE_TRIGGER_df.loc[i, "RULE_NAME"]
        SCENARIO_NAME = (
            RULE_NAME.replace(",", "")
            .replace("(", "")
            .replace(")", "")
            .replace(" ", "_")
        )
        EXECUTION_TYPE = RULE_TRIGGER_df.loc[i, "EXECUTION_TYPE"]
        TEMPLATE_NAME = RULE_TRIGGER_df.loc[i, "SCRIPT_TEMPLATE"]

        RULE_df = RULE_BASED_CONFIG_df.loc[RULE_BASED_CONFIG_df["RULEID"] == RULE_ID]
        RULE_df.reset_index(inplace=True)
        FILE_NAMES = RULE_df.loc[0, "RULE_TABLES (FILE_IDs)"]
        CONDITION_TYPE = RULE_df.loc[0, "CONDITION_TYPE"]
        CONDITIONAL_PARAMETER_EXPRESSION = RULE_df.loc[
            0, "CONDITIONAL_PARAMETER_EXPRESSION"
        ]

        OUTPUT_KPI = RULE_df.loc[0, "OUTPUT_KPI"]

        print(f"\nSTARTING RULE {RULE_ID}--------")
        print("RULE ID: ", RULE_ID)
        print("SCENARIO NAME: ", RULE_NAME)
        print("EXECUTION TYPE: ", EXECUTION_TYPE)
        print("TEMPLATE NAME: ", TEMPLATE_NAME)
        print("FILE NAME: ", FILE_NAMES)
        print("CONDITION TYPE: ", CONDITION_TYPE)
        print("CONDITIONAL PARAMETER EXPRESSION: ", CONDITIONAL_PARAMETER_EXPRESSION)
        print("\noutput_kpi: ", OUTPUT_KPI)

        return {
            "RULE_ID": RULE_ID,
            "SCENARIO_NAME": SCENARIO_NAME,
            "EXECUTION_TYPE": EXECUTION_TYPE,
            "TEMPLATE_NAME": TEMPLATE_NAME,
            "FILE_NAMES": FILE_NAMES,
            "CONDITION_TYPE": CONDITION_TYPE,
            "CONDITIONAL_PARAMETER_EXPRESSION": CONDITIONAL_PARAMETER_EXPRESSION,
            "OUTPUT_KPI": OUTPUT_KPI,
        }
    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
        print("Error in getting the Rule Details.")


def save_rule_output(folder_path, scenario_name, result_df):
    try:
        os.makedirs(folder_path, exist_ok=True)
        print("Directory '%s' created successfully" % folder_path)
    except OSError as error:
        print("Directory '%s' can not be created" % folder_path)

    RULE_file_path = f"{folder_path}{scenario_name}_output.csv"
    result_df.to_csv(RULE_file_path, index=False)


def get_columns(output_kpi):
    try:
        output_kpi_splitted = output_kpi.split("(")[1].split(")")[0].split(",")
        file_name = output_kpi.split("(")[0].strip()
        col_list = []

        for column in output_kpi_splitted:
            column = column.strip()
            complete_col_name = f'"{file_name}"."{column}" AS "{column}"'
            col_list.append(complete_col_name)
        col_names = ", ".join(col_list)

        return col_names

    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
        print("Error in getting the column names from output kpi.")


def get_query_details(file_names, output_kpi, base_path):
    try:
        if pd.isna(file_names):
            print("\nThe Selected RULE_TABLES (FILE_IDs) column is blank")
            table_names = ""
        else:
            file_names_list = file_names.split(",")
            table_name_list = []
            # get table name list
            for i in range(len(file_names_list)):
                f_name = file_names_list[i].strip()
                table_name_list.append(f'{base_path}."{f_name}" AS "{f_name}"')

            table_names = ", ".join(table_name_list)

    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
        print("Error in getting the table names from FILE Names.")

    # get output column list

    try:
        if pd.isna(output_kpi):
            print(
                "\nThe Selected OUTPUT_KPI column is NA. So selecting * (all the column in the query)"
            )
            col_names = "*"
        else:
            output_kpi_list = output_kpi.split("&")
            col_names_list = []
            for i in range(len(output_kpi_list)):
                col = get_columns(output_kpi_list[i])
                col_names_list.append(col)

            col_names = ", ".join(col_names_list)
            print("the selected columns in the query: ", col_names)

        return {"col_names": col_names, "table_names": table_names}
    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
        print("Error in getting getting thecolumn name and table names for the query.")


def GENERATE_QUERY(
    RULE_ID,
    table_names,
    col_names,
    condition_type,
    condition_param_expre,
    date,
    dremio_rule_space,
):
    try:
        rule_modify_query = f'CREATE OR REPLACE VDS {dremio_rule_space}."{RULE_ID}" AS '
        rule_output_query = f'SELECT * FROM {dremio_rule_space}."{RULE_ID}"'
        exp = condition_param_expre
        exp = exp.format(DATE=date)
        rule_trigger_query = condition_param_expre

        if condition_type == "SQL_QUERY":
            print(
                "\nYou hvae selected the CONDITION_TYPE as SQL_QUERY. So executing the exact query provided in the condition_param_expre col."
            )
            # exp = condition_param_expre

            q1 = f"\n{exp}"
            rule_modify_query = rule_modify_query + q1
            # rule_trigger_query = q1

        elif condition_type == "JOIN":
            # exp = condition_param_expre
            q1 = f"{exp}"
            rule_modify_query = (
                rule_modify_query
                + f"SELECT {col_names} \nFROM {table_names}\nWHERE {q1}"
            )

        elif condition_type == "FILTER":
            exp = exp.replace('"', "'")
            exp = exp.replace("==", "=")
            q1 = f"{exp}"
            rule_modify_query = (
                rule_modify_query
                + f"SELECT {col_names} \nFROM {table_names}\nWHERE {q1}"
            )

        elif condition_type == "GROUP":
            # exp = condition_param_expre
            q1 = f"{exp}"
            rule_modify_query = (
                rule_modify_query + f"SELECT {col_names} FROM {table_names}\n{q1}"
            )

        elif condition_type == "NA" or "NaN" or "nan":
            rule_modify_query = (
                rule_modify_query + f"SELECT {col_names} FROM {table_names}"
            )

        return {
            "rule_modify_query": rule_modify_query,
            "rule_output_query": rule_output_query,
            "rule_trigger_query": rule_trigger_query,
        }

    except Exception as ex:
        msg = "Internal Server Error"
        print(ex)
        print("Error in generating the query.")
