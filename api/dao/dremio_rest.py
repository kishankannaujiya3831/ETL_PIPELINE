import json
import time
from datetime import date, datetime, timedelta
import os
import requests

# from jinjasql import JinjaSql
import pandas as pd
from config.config import (
    DREMIO_RULE_SPACE,
    NETWORK_DUMP_REPORT_NAME,
    OUTPUT_REPORT_LOCATION,
    SPLIT_FILE_LOCATION,
    DREMIO_FLIGHT_CONNECTION_STRING,
    DREMIO_HOST,
    DREMIO_FLIGHT_PORT,
    DREMIO_USERNAME,
    DREMIO_PASSWORD,
    REFLECTION_PARAMETER_DISPLAY,
    REFLECTION_PARAMETER_LOCALSORT,
)
from os import path
from config.config import PARAMETER_COLUMN_NAME
from dao.dremio_query import (
    NETWORK_DUMP_COLUMN_QUERY,
    NETWORK_DUMP_PIVOT_QUERY,
    NETWORK_DUMP_REFRESH_QUERY,
)
from pyarrow import flight


# from utils1.Utility import split_dataframe_save_data, write_records_to_csv
class DremioRest(object):
    """
    Class that provides ability to communicate with Dremio
    """

    def __init__(self, host, port, username, password):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.login_endpoint = f"http://{self.host}:{self.port}/apiv2/login"
        self.query_endpoint = f"http://{self.host}:{self.port}/api/v3/sql"
        self.manual_query_counter = 0
        self.request_timeout = 10
        self._get_headers()
        print("headers updated")
        # self.jobs_df = self.get_all_jobs()
        print("getting all jobs")

    def _get_headers(self):
        """
        Getting Dremio Access Token and other headers.
        initialize request header
        """
        headers = {
            "Content-Type": "application/json",
        }
        login_data = {"userName": self.username, "password": self.password}

        response = requests.post(
            url=self.login_endpoint,
            headers=headers,
            data=json.dumps(login_data),
            timeout=self.request_timeout,
        )
        data = json.loads(response.text)

        if response.status_code == 200:
            print("Authentication Successful")
            auth_token = data["token"]
            self.headers = {
                "content-type": "application/json",
                "authorization": f"_dremio{auth_token}",
            }
            print("+++++++++++++++++++++++++++++++++++++++++++++HEADER UPDATED")

        else:
            print("Authentication Failed")
            print(f'Error: {data["errorMessage"]}')

    def _get_job_status(self, _id):
        """
        This function checks the currnent status of job using job ID.
        """
        url = f"http://{self.host}:{self.port}/api/v3/job/{_id}"
        res = requests.get(
            url=url, headers=self.headers, timeout=self.request_timeout
        ).json()
        return res

    def _parse_response(self, res):
        """
        Gets the response json obj and returns the columns and the rows.
        """
        records = res["rows"]
        columns = [row["name"] for row in res["schema"]]
        return records, columns

    def _get_job_result(self, id, offset=0, limit=None):
        """
        Retrieve result using job id.
        """
        if not limit:
            payload = json.dumps({"offset": offset, "limit": 500})
        else:
            payload = json.dumps({"offset": offset, "limit": limit})
        rec = []
        while True:
            if not limit:
                url = f"http://{self.host}:{self.port}/api/v3/job/{id}/results?offset={offset}&limit=500"
            else:
                url = f"http://{self.host}:{self.port}/api/v3/job/{id}/results?offset={offset}&limit={min(500, limit)}"
            # print(url)
            counter = 0
            while True:
                status = self._get_job_status(id)
                if status["jobState"] == "COMPLETED":
                    result = requests.get(
                        url=url,
                        headers=self.headers,
                        data=payload,
                        timeout=self.request_timeout,
                    ).json()
                    # print(result)
                    # result = result.json()
                    count = result["rowCount"]
                    if not limit:
                        limit = count
                    records, columns = self._parse_response(result)
                    break
                elif status["jobState"] in ["CANCELED", "FAILED"]:
                    error_msg = status["errorMessage"]
                    raise Exception(f"Error occurred while querying {error_msg}")
                time.sleep(2)
                # Waiting for job completion
                counter += 1
                if counter > 1000:
                    raise Exception(f"Timed Out")
            rec += records
            # print(rec)
            if not limit:
                offset += 500
                if offset >= count:
                    break
            else:
                offset += min(500, limit)
                if offset >= min(count, limit):
                    break
        return rec, columns

    def _get_job_result1(self, id, reportName, offset=0, limit=None, rec=[]):
        """
        Retrieve result using job id (recursive version) and write records to CSV files with incrementing filenames.
        """
        if not limit:
            payload = json.dumps({"offset": offset, "limit": 500})
        else:
            payload = json.dumps({"offset": offset, "limit": limit})

        # rec = []
        # columns = None
        if not limit:
            url = f"http://{self.host}:{self.port}/api/v3/job/{id}/results?offset={offset}&limit=500"
        else:
            url = f"http://{self.host}:{self.port}/api/v3/job/{id}/results?offset={offset}&limit={min(500, limit)}"

        def make_request(url, payload):
            response = requests.get(
                url=url,
                headers=self.headers,
                data=payload,
                timeout=self.request_timeout,
            )
            response_json = response.json()
            return response_json

        def process_results(result):
            count = result["rowCount"]
            records, columns = self._parse_response(result)
            rec.extend(records)

            if len(rec) >= 100000:
                if count > 1000000:
                    filename = f"output_{count // 1000000}"
                else:
                    filename = "1"
                self.write_records_to_csv(rec[:100000], filename, reportName)
                rec.clear()
            return count

        def wait_for_completion(id, offset, limit):
            status = self._get_job_status(id)
            if status["jobState"] == "COMPLETED":
                result = make_request(url, payload)
                count = process_results(result)
                if not limit:
                    limit = count
                return count
            elif status["jobState"] in ["CANCELED", "FAILED"]:
                error_msg = status["errorMessage"]
                raise Exception(f"Error occurred while querying {error_msg}")
            else:
                time.sleep(2)
                return wait_for_completion(id, offset, limit)

        count = wait_for_completion(id, offset, limit)
        if not limit:
            offset += 500
            if offset < count:
                rec.extend(self._get_job_result1(id, offset, limit, rec))
        else:
            offset += min(500, limit)
            if offset < min(count, limit):
                rec.extend(self._get_job_result1(id, offset, limit, rec))
        return rec

    def network_dump_query(self, args) -> pd.DataFrame:
        """
        Runs a SQL query on the data present on HDFS and return the results.
        """
        moclass, report_date, vendor, tech, circle = args
        query_args = {
            "moclass": moclass,
            "vendor": vendor,
            "tech": tech,
            "circle": circle,
            "report_date": report_date,
        }
        refresh_query = NETWORK_DUMP_REFRESH_QUERY.format(**query_args)
        column_query = NETWORK_DUMP_COLUMN_QUERY.format(**query_args)
        start_time = time.time()
        result_df = pd.DataFrame()
        try:
            self.dremio_flight_query(refresh_query)
            column_df = self.dremio_flight_query(column_query)
            if column_df.shape[0] > 0:
                column_list = column_df[PARAMETER_COLUMN_NAME].tolist()
                column_list = [f"'{i}'" for i in column_list]
                column_list_str = ",".join(column_list)
                query_args["column_list_str"] = column_list_str
                network_dump_query = NETWORK_DUMP_PIVOT_QUERY.format(**query_args)
                result_df = self.dremio_flight_query(network_dump_query)
                print("number of row in result")
                print(result_df.shape[0])
                if result_df.shape[0] > 0:
                    self.split_dataframe(
                        result_df,
                        NETWORK_DUMP_REPORT_NAME,
                        moclass,
                        report_date,
                        vendor,
                        circle,
                        tech,
                    )
                end_time = time.time()
                elapsed_time = end_time - start_time  # calculate elapsed time
                print(f"Elapsed time: {elapsed_time} seconds")
            else:
                print("No Records found for", moclass)
        except Exception as err:
            print(
                "=====================ERROR WHILE RUNNING QUERY=========================="
            )
            print(err)
        finally:
            return

    def dremio_flight_query(self, sql=None):
        df = pd.DataFrame()
        client = None
        try:
            client = flight.FlightClient(
                DREMIO_FLIGHT_CONNECTION_STRING.format(DREMIO_HOST, DREMIO_FLIGHT_PORT)
            )
            bearer_token = client.authenticate_basic_token(
                DREMIO_USERNAME, DREMIO_PASSWORD
            )
            print("token ------------")
            print(bearer_token)
            print("---------------------")
            options = flight.FlightCallOptions(headers=[bearer_token])
            # sql= "SELECT * FROM sys.memory"
            info = client.get_flight_info(
                flight.FlightDescriptor.for_command(sql), options
            )
            reader = client.do_get(info.endpoints[0].ticket, options)
            df = reader.read_pandas()
            # print(df)
        except Exception as e:
            print(e)
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception as exc:
                    print(exc)
            return df

    def run_query(self, form, offset=0, limit=None) -> pd.DataFrame:
        """
        Runs a SQL query on the data present on HDFS and return the results.
        """
        print("Query=====>", form)
        result_df = pd.DataFrame()
        try:
            result_df = self.dremio_flight_query(form)
        except Exception as err:
            print(
                "=====================ERROR WHILE RUNNING QUERY=========================="
            )
            print(err)
        finally:
            return result_df

    def get_response_from_reflection(self, jobs_df):
        """
        Return the query result from the Dremio reflections of reflections are already cached.
        """
        jobs_df = jobs_df[
            jobs_df["description"].str.contains("REFRESH REFLECTION")
        ].reset_index()
        # jobs_df = jobs_df.reset_
        record_df = pd.DataFrame()
        try:
            job_id = jobs_df.loc[0]["id"]
            url = "http://10.174.134.68:9047/api/v3/job/" + job_id + "/results"
            response = requests.get(
                url=url, headers=self.headers, timeout=self.request_timeout
            )
            result = response.json()
            print("RESPONSE==========", result)
            today = date.today()
            current_date = today.strftime("%Y_%m_%d")
            # current_date = "2023_01_08"
            # current_date = "2023_01_16"
            filepath = ""
            for row in result["rows"]:
                if current_date in row["Path"]:
                    filepath = row["Path"]
                # else:
                #     # If Current date not found in Path
                #     print("Hello world")
                #     pass
            if filepath == "":
                print("DATA NOT FOUND IN REFLECTION")
                print("RUNNING QUERY...")
                kpi_name = jobs_df.loc[0]["kpi_name"]
                query = f'SELECT * FROM "{DREMIO_RULE_SPACE}"."{kpi_name}"'
                self.manual_query_counter += 1
                # raise Exception("ERROR: NO REFLECTION FOR SELECTED DATE")
            # print("===============FILE PATH=============", filepath)
            else:
                filepath = f'''"nbi_hdfs{filepath.replace("/", '"."')}"'''
                query = f"SELECT * FROM {filepath}"
            record_df = self.run_query(query)
        except Exception as err:
            print("ERROR IN getResponseFromReflection\n")
            raise Exception(err)
        return record_df

    def extractspaces(self):
        base_url = "hdfs.app.output.Nokia_KL"
        res = requests.get(
            f"http://10.174.130.99:9047/api/v3/catalog/by-source-path/{base_url}",
            headers=self.headers,
        )
        res = res.json()
        # print(res)
        return res

    def get_all_jobs(self):
        """
        Get all the jobs from Dremio.
        """
        # job= requests.get('http://10.174.134.68:9047/apiv2/jobs?filters={"qt":["ACCELERATION"]}&order=DESCENDING&sort=st',headers=self.headers)
        # response = job.json()
        # response = response['jobs']
        # df=pd.read_json(response)
        # kpi_name_list = df['datasetPathList'].to_list()
        # kpi_name_list = [item[-1] for item in kpi_name_list]
        # df['kpi_name'] = kpi_name_list
        # jobs_df=jobs_df.drop(['datasetPathList'],axis=1)
        # return df
        base_url = f"http://{self.host}:{self.port}/apiv2/jobs"
        # """
        # http://10.174.134.68:9047/apiv2/jobs/?offset=200&limit=100&filter=(qt=="ACCELERATION");(st=gt=1674045567121;st=lt=1674131967121);(jst=="RUNNING",jst=="COMPLETED")&sort=st&order=DESCENDING
        # """
        all_jobs = []
        offset = 0
        limit = 500
        while True:
            res = requests.get(
                f"""{base_url}/?filter=(qt=="ACCELERATION");(jst=="RUNNING",jst=="COMPLETED")&sort=st&order=DESCENDING&offset={offset}&limit={limit}""",
                headers=self.headers,
                timeout=self.request_timeout,
            )
            offset += limit
            jobs = res.json()["jobs"]
            all_jobs += jobs
            last_job_time = jobs[-1]["startTime"]
            yesterday_time = (datetime.now().timestamp() - (24 * 60 * 60)) * 1000
            if last_job_time < yesterday_time:
                # print("loop break")
                # print("lst job time", last_job_time)
                # print("current job time", yesterday_time)
                # print("offset", offset)
                break
        # print(len(all_jobs))
        all_jobs = sorted(all_jobs, key=lambda d: d["startTime"])
        # df1 = json.dump(all_jobs)
        # df = pd.read_json(df1)
        jobs_df = pd.DataFrame(all_jobs)
        kpi_name_list = jobs_df["datasetPathList"].to_list()
        kpi_name_list = [item[-1] for item in kpi_name_list]
        jobs_df["kpi_name"] = kpi_name_list
        jobs_df = jobs_df.drop(["datasetPathList"], axis=1)
        # print("jobs_df",jobs_df)
        if jobs_df.empty:
            raise ValueError("ERROR: jobs dataframe is empty")
        return jobs_df

    def get_kpi_result(self, kpi_name):
        """
        Fetches the result of a KPI according to presence of Dremio reflection.
        """
        jobs_df: pd.DataFrame = self.jobs_df
        try:
            # jobs_df=self.getAllJobs()
            # if "_NS" in kpiName:
            #     kpiName=kpiName.split('_NS')[0]
            # elif "_S_" in kpiName:
            #     kpiName=kpiName.split('_S_')[0]
            jobs_df.to_csv(
                "C:/Users/ekjaain/OneDrive - Ericsson/Documents/python/python-pyspark/ankit-hadoop/rule_based_audit_api/jobs_df.csv"
            )
            jobs_df = jobs_df[jobs_df["datasetType"] == "VIRTUAL_DATASET"]
            jobs_df = jobs_df[jobs_df["kpi_name"] == kpi_name]

            # This means there are no COMPLETED/RUNNING jobs for the current KPI
            # then we need to run query manually
            if jobs_df.empty:
                query = f"""select * from "{DREMIO_RULE_SPACE}".{kpi_name}"""
                result = self.run_query(query)
                # return result
                return {"kpi_name": kpi_name, "result": result}
            # jobs_df=jobs_df[jobs_df['state']=="COMPLETED"]
            jobs_df = jobs_df.sort_values(by="startTime", ascending=False)
            jobs_df = jobs_df.reset_index()
            # try:
            # print("===================JOBS DF============")
            # print(jobs_df)
            _id = jobs_df.loc[0]["id"]
            # except Exception as e:
            #     print("ERROR WHILE GETTING ID")
            #     if jobs_df.empty:
            #         print("ERROR got empry datafram")
            #         print("================kpiName\n", kpiName)
            #     raise Exception(e)

            result = pd.DataFrame()
            if jobs_df.loc[0]["state"] == "COMPLETED":
                result = self.get_response_from_reflection(jobs_df)
            elif jobs_df.loc[0]["state"] == "RUNNING":
                elapsed_time = 0
                while True:
                    status = self._get_job_status(_id)
                    if status["state"] == "RUNNING":
                        time.sleep(10)
                        elapsed_time += 10
                    elif status["state"] == "COMPLETED":
                        result = self.get_response_from_reflection(jobs_df)
                        break
                    if elapsed_time >= 300:
                        query = f"""SELECT * FROM "{DREMIO_RULE_SPACE}".{kpi_name}"""
                        result = self.run_query(query)
                        self.manual_query_counter += 1
                        break
        except Exception as err:
            # print(kpiName)
            # print(jobs_df['kpi_name'])
            # print("\ngetkpiresult\n",e)
            print("===========jobs df===============")
            # print(jobs_df)

            print("ERROR IN getKpiResult function")
            # raise Exception(e)
            print(err)
        kpiname_result_dict = {"kpi_name": kpi_name, "result": result}
        return kpiname_result_dict

    def split_dataframe(
        self,
        big_df: pd.DataFrame,
        report_name,
        file_name,
        report_date,
        vendor,
        circle,
        tech,
        chunk_size=1000000,
    ):
        """
        Gets the large pandas DataFrame and devided it into smaller DataFrames by the limit of number of rows.
        """
        number_of_chunks = len(big_df) // chunk_size + 1
        temp_out_path = os.path.join(
            SPLIT_FILE_LOCATION.format(vendor, circle, tech), report_name, report_date
        )
        try:
            if not os.path.exists(temp_out_path):
                os.makedirs(temp_out_path)
        except Exception as err:
            print(str(err))
        for i in range(number_of_chunks):
            start = i * chunk_size
            end = (i + 1) * chunk_size
            if i == 0:
                out_file_path = os.path.join(temp_out_path, f"{file_name}.csv")
            else:
                out_file_path = os.path.join(temp_out_path, f"{file_name}_{i}.csv")
            big_df[start:end].to_csv(out_file_path, index=False)

    def enable_reflection(self, query_obj):
        """
        Enables relflection on given dataset on Dremio.

        Example query:
        ALTER DATASET "CM_PARSER_TEST"."IRFIM_S_10"
            CREATE RAW REFLECTION "Raw Reflection"
            USING
                DISPLAY (
                    Parent_MO,
                    PARAMS,
                    "VALUE",
                    dir0
                )
                PARTITION BY (dir0)
                LOCALSORT BY (PARAMS)

        removed partition check
        Second query
        ALTER DATASET "CM_PARSER_TEST2"."LNBTS_S_9"
        CREATE RAW REFLECTION "Raw Reflection"
        USING
            DISPLAY (
                Parent_MO,
                "PARAMETER",
                CURRENT_VALUE,
                SITEID,
                CELLID,
                FILENAME,
                Secondary_Rule,
                Baseline_Value
            )
            LOCALSORT BY ("PARAMETER")
        """
        space = query_obj["space"]
        vds_name = query_obj["vds_name"]
        query = f"""
        ALTER DATASET "{space}"."{vds_name}"
        CREATE RAW REFLECTION "Raw Reflection"
        USING
            DISPLAY (
                {REFLECTION_PARAMETER_DISPLAY}
            )
            LOCALSORT BY ({REFLECTION_PARAMETER_LOCALSORT})
        """
        self.run_query(query)

    def drop_reflection(self, query_obj):
        """
        Drops the reflection on given dataset on Dremio.

        Example query:
        ALTER DATASET <DATASET_PATH> DROP REFLECTION <REFLECTION_NAME>
        """
        query = f"""
ALTER DATASET {query_obj["space"]}.{query_obj["vds_name"]} DROP REFLECTION {query_obj["vds_name"]}
        """
        self.run_query(query)

    def query_builder(self, query_obj):
        """
        Example VDS Query
        CREATE OR REPLACE VDS demo.jobs_vds AS SELECT * FROM "oracle_e2e".DREMIO.JOBS
        """
        if query_obj["type"] == "CREATE_VDS":
            return f"""CREATE OR REPLACE VDS "{query_obj["space"]}".{query_obj["vds_name"]} AS {query_obj["query"]}"""

    def split_helper(self, condition_str: str):
        if condition_str.__contains__("!="):
            param = condition_str.split("!=")[0].strip()
            value = condition_str.split("!=")[1].strip()
            return (param, value, "!=")
        elif condition_str.__contains__("="):
            param = condition_str.split("=")[0].strip()
            value = condition_str.split("=")[1].strip()
            return (param, value, "=")

    def write_records_to_csv(self, records, filename, reportName):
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
        data_df.to_csv(out_file_path, index=False, header="False", mode="a")
        return None

    def fetch_data(self, QUERY, offset=0, limit=None):
        """
        Runs a SQL query on the data present on HDFS and return the results."""

        queries = QUERY
        start_time = time.time()
        payload = {"sql": queries}
        # print("payload=====>", payload["sql"])
        payload = json.dumps(payload)
        result_df = pd.DataFrame()
        try:
            result_df = self.dremio_flight_query(queries)
            # print("this is ",type(result_df))
            return result_df
            if result_df is not None and result_df.shape[0] > 0:
                # print("single data---- ",result_df['Difference'].iloc[0])
                return result_df
            else:
                print("No Records found for")
        except Exception as err:
            print(
                "=====================ERROR WHILE RUNNING QUERY=========================="
            )
            print(err)
