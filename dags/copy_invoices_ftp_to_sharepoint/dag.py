import logging
import os
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.sdk import task, Variable
from airflow.providers.ssh.hooks.ssh import SSHHook

from _common.constants import TZ_MSK
from hooks.webdav import WebDAVHook


DAG_ID = "copy_invoices_ftp_to_sharepoint"
SCHEDULE = '0 12,20 * * 1-5'  # 12:00 и 20:00 MSK Mon-Fri

# Stable connection identifiers should be constants
FTP_CONN_ID = 'sftp_1c'
WEBDAV_CONN_ID = 'webdav_sharepoint_root'


with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2025, 5, 1, tzinfo=TZ_MSK),
    schedule=SCHEDULE,
    catchup=False,
    tags=['invoices', 'ftp', 'sharepoint', 'webdav'],
) as dag:

    @task
    def copy_files_task():
        # Read Variables inside task (no defaults, fail fast if missing)
        ftp_base_path = Variable.get('invoices_ftp_base_path')
        webdav_target_rel_path = Variable.get('invoices_webdav_target_rel_path')
        filenames = Variable.get('invoices_filenames', deserialize_json=True)
        if not filenames:
            raise ValueError("Airflow Variable 'invoices_filenames' is not set or empty")

        # Prepare hooks
        ssh_hook = SSHHook(ssh_conn_id=FTP_CONN_ID)
        webdav_hook = WebDAVHook(conn_id=WEBDAV_CONN_ID)

        # Ensure target folder exists (best-effort)
        client = webdav_hook.get_conn()
        target_folder = webdav_target_rel_path.strip('/')
        try:
            if not client.check(remote_path=target_folder):
                client.mkdir(remote_path=target_folder)
        except Exception as exc:
            logging.warning("Cannot ensure target folder exists at '%s': %s", target_folder, exc)

        error_occured = False
        # Copy each file
        for filename in filenames:
            source_path = os.path.join(ftp_base_path, filename)
            target_path = os.path.join(target_folder, filename)

            try:
                # Download from FTP/SFTP to memory via SSH
                with ssh_hook.get_conn() as ssh_client:
                    sftp = ssh_client.open_sftp()
                    try:
                        with sftp.file(source_path, mode='rb') as remote_file:
                            file_bytes = remote_file.read()
                    finally:
                        sftp.close()

                # Upload to SharePoint via WebDAV (write_to for bytes)
                client.resource(target_path).read_from(file_bytes)
                logging.info("Copied '%s' -> '%s'", source_path, target_path)
            except FileNotFoundError:
                error_occured = True
                logging.error("Source file not found on FTP: %s. Skipping.", source_path)
            except Exception as exc:
                error_occured = True
                logging.error("Failed to copy '%s' to '%s': %s", source_path, target_path, exc)

        if error_occured:
            raise AirflowException("Not all files were copied!")

    copy_files_task()
