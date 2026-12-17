from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator


DBT = '/opt/airflow/dbt_venv/bin/dbt'
DBT_PROJECT = '/opt/airflow/dbt/zomato'


COPY_RAW = [
    "COPY INTO RAW.restaurants FROM @ZOMATO_RAW_STAGE/raw/restaurant/ ON_ERROR = 'CONTINUE'",
    "COPY INTO RAW.users FROM @ZOMATO_RAW_STAGE/raw/users/ ON_ERROR = 'CONTINUE'",
    "COPY INTO RAW.food FROM @ZOMATO_RAW_STAGE/raw/food/ ON_ERROR = 'CONTINUE'",
    "COPY INTO RAW.menu FROM @ZOMATO_RAW_STAGE/raw/menu/ ON_ERROR = 'CONTINUE'",
    "COPY INTO RAW.orders FROM @ZOMATO_RAW_STAGE/raw/orders/",
    "COPY INTO RAW.order_items FROM @ZOMATO_RAW_STAGE/raw/order_items/",
    "COPY INTO RAW.reviews FROM @ZOMATO_RAW_STAGE/raw/reviews/"
]


with DAG(
    dag_id="zomato_batch",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["zomato", "batch", "dbt"],
    doc_md=__doc__,
) as dag:
    reload_raw = SQLExecuteQueryOperator(
        task_id="reload_raw",
        conn_id="snowflake_default",
        sql=COPY_RAW,
        split_statements=True,
        autocommit=True,
    )

    dbt_build_core = BashOperator(
        task_id = "dbt_build_core",
        bash_command= f"{DBT} build --exclude tag:ai --project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT}/profiles"
    )


    enrich_reviews = BashOperator(
        task_id="enrich_reviews",
        bash_command=f"python /opt/airflow/ai/enrich_reviews.py",
    )

    dbt_build_ai = BashOperator(
        task_id = "dbt_build_ai",
        bash_command=f"{DBT} build --select tag:ai --project-dir {DBT_PROJECT} --profiles-dir {DBT_PROJECT}/profiles"
    )


    reload_raw >> dbt_build_core >> enrich_reviews >> dbt_build_ai
