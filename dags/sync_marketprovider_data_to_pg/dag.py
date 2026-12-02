import json
from datetime import datetime

from airflow import DAG
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import task, Variable
from airflow.utils.trigger_rule import TriggerRule

from _common.constants import TZ_MSK, TZ_UTC


def _get_mp_api_token():
    return Variable.get('marketprovider_api_token')

def _get_mp_product_category_ids():
    value = Variable.get('marketprovider_product_category_ids')
    return json.loads(value)

def _get_sftp_client():
    sftp_hook = SFTPHook('sftp_marketprovider')
    return sftp_hook.get_conn()


with DAG(
    dag_id="sync_marketprovider_to_pg",
    start_date=datetime(2026, 1, 1, tzinfo=TZ_MSK),
    schedule='0 2,14 * * *',
    catchup=False,
) as dag:
    @task
    def get_current_datetime_task() -> str:
        return datetime.now(TZ_UTC).isoformat()

    @task
    def sync_categories_task():
        from sync_marketprovider_data_to_pg.libs.sync import sync_categories

        token = _get_mp_api_token()
        sync_categories(token)

    @task
    def sync_products_task():
        from sync_marketprovider_data_to_pg.libs.sync import sync_products

        token = _get_mp_api_token()
        category_ids = _get_mp_product_category_ids()
        sync_products(token, category_ids)

    @task
    def write_last_sync_datetime_task(dt: str):
        from db_model.db_broker import DbBroker
        from sync_marketprovider_data_to_pg.libs.constants import LAST_SYNC_KEY

        db_broker = DbBroker()
        db_broker.set_runtime_state(LAST_SYNC_KEY, datetime.fromisoformat(dt), commit=True)

    @task
    def sync_main_images():
        from sync_marketprovider_data_to_pg.libs.sync_files import upload_files

        sftp_client = _get_sftp_client()
        try:
            upload_files(sftp_client)
        finally:
            sftp_client.close()

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def sync_export_file():
        from sync_marketprovider_data_to_pg.libs.sync_files import upload_export_file

        sftp_client = _get_sftp_client()
        try:
            upload_export_file(sftp_client)
        finally:
            sftp_client.close()

    dt = get_current_datetime_task()
    dt >> sync_categories_task() >> sync_products_task() >> write_last_sync_datetime_task(dt) \
        >> sync_main_images() >> sync_export_file()
