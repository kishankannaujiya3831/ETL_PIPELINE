"""
This Module is used Connects to the another Server thourgh SSH Connection using Paramiko 
"""
import os
import sys
import subprocess

import paramiko
from config.config import (
    SSH_HOST,
    SSH_PORT,
    SSH_USERNAME,
    SSH_PASSWORD,
    MDB_REPORT_PATH,
    MDB_FILE_NAME,
    MDB_REMOTE_SERVER_PATH,
)


class SSHConnection:
    """
    This Class Provided Fuctionalities for Making SSH Connection and Executing Command on Remote Server.
    """

    def __init__(self):
        self.connection_retry_count = 3
        self.ssh_conn = self.make_connection()

    def make_connection(self):
        """
        Return the SSH Connection object.
        Retries if Connection gets failed due to some Errors.
        """
        ssh_conn = paramiko.SSHClient()
        ssh_conn.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        try:
            ssh_conn.connect(
                hostname=SSH_HOST,
                port=SSH_PORT,
                username=SSH_USERNAME,
                password=SSH_PASSWORD,
            )
            print(f"connected successfully to {SSH_HOST}:{SSH_PORT}")
            return ssh_conn
        except paramiko.AuthenticationException:
            print("Could Not Connect to SSH Server")
            print("Retrying...")
            self.connection_retry_count -= 1
            if self.connection_retry_count > 0:
                self.make_connection()
            else:
                print(f"Could Not Connect to {SSH_HOST}")
                sys.exit()

    def execute_command(self, command):
        """
        Execute the Command on the Remote Server.
        """
        ssh_conn = self.ssh_conn
        _, stdout, stderr = ssh_conn.exec_command(command)
        print(f"stdout {stdout.read().decode()}")
        # print(f"stdout {stdout.read().decode()}")
        print(f"stderr {stderr.read().decode()}")
        # print(f"Could Not Excecute {command} on {SSH_HOST} Server")

    def put_file_to_remote_server(self, source_path, dest_path):
        try:
            ssh_conn = self.ssh_conn
            with ssh_conn.open_sftp() as sftp:
                out = sftp.put(source_path, dest_path)
                print("SFTP", out)
        except Exception:
            print(
                f"Could Not Put {source_path} file to {dest_path} on {SSH_HOST} Server"
            )
            # sys.exit()

    def put_file_to_remote_hdfs(self, source_path, dest_path):
        try:
            # mdb_file_path = f"{os.path.join(MDB_REPORT_PATH, MDB_FILE_NAME)}"
            # self.put_file_to_remote_server(
            #     mdb_file_path, os.path.join(MDB_REMOTE_SERVER_PATH, MDB_FILE_NAME)
            # )
            # print(f"MDB File Transferred to {SSH_HOST}:{MDB_REPORT_PATH}")

            command = f"hdfs dfs -put -f {source_path} {dest_path}"
            print(command)
            self.execute_command(command=command)
            return
        except Exception:
            print(f"Could Not Put {source_path} file to HDFS")
            # sys.exit()


# if __name__ == "__main__":
#     ssh_obj = SSHConnection()
#     ssh_obj.execute_command("ls ~/")
