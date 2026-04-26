from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.python import PythonSensor

import random
import time
from datetime import datetime, timedelta
import logging
from airflow.decorators import task


default_args = {
    "owner": "airflow",
    "retries": 1,
}

with DAG(
    dag_id="mysql_medal_pipeline",
    catchup=False,
    schedule="*/2 * * * *",
    max_active_runs=1,
    default_args=default_args,
) as dag:

    # 1. Create table
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="mysql_default",
        sql="""
        use olympic_dataset;
        CREATE TABLE IF NOT EXISTS medal_counts (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(10),
            count INT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
    )

    # 2. Branching
    def choose_medal():
        medal = random.choice(["Bronze", "Silver", "Gold"])
        return f"process_{medal.lower()}"

    branch = BranchPythonOperator(
        task_id="branching",
        python_callable=choose_medal,
    )

    # 3. Pick medal type and insert count
    bronze = SQLExecuteQueryOperator(
        task_id="process_bronze",
        conn_id="mysql_default",
        sql="""
        use olympic_dataset;
        INSERT INTO medal_counts (medal_type, count, created_at)
        SELECT 'Bronze', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Bronze';
        """,
    )

    silver = SQLExecuteQueryOperator(
        task_id="process_silver",
        conn_id="mysql_default",
        sql="""
        use olympic_dataset;
        INSERT INTO medal_counts (medal_type, count, created_at)
        SELECT 'Silver', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Silver';
        """,
    )

    gold = SQLExecuteQueryOperator(
        task_id="process_gold",
        conn_id="mysql_default",
        sql="""
        use olympic_dataset;
        INSERT INTO medal_counts (medal_type, count, created_at)
        SELECT 'Gold', COUNT(*), NOW()
        FROM olympic_dataset.athlete_event_results
        WHERE medal = 'Gold';
        """,
    )

    def delay_func():
        time.sleep(50)  # >30 seconds to ensure the sensor has to wait

    delay = PythonOperator(
        task_id="delay_task",
        python_callable=delay_func,
        trigger_rule="none_failed_min_one_success",
    )

    @task
    def check_recent_task():
        return check_recent()

    def check_recent():
        from airflow.providers.mysql.hooks.mysql import MySqlHook

        log = logging.getLogger("airflow.task")

        hook = MySqlHook(mysql_conn_id="mysql_default")

        result = hook.get_first("SELECT MAX(created_at) FROM olympic_dataset.medal_counts")

        log.info("Query result: %s", result)

        if not result or not result[0]:
            log.warning("No data found in table.")
            return False

        latest = result[0]
        log.info("Latest: %s", latest)
        
        now = datetime.now()
        diff =  now - latest
        log.info("Latest timestamp: %s", latest)
        log.info("Current time: %s", now)
        log.info("Time difference: %s", diff)

        is_recent = diff < timedelta(seconds=30)
        log.info("Is recent: %s", is_recent)

        return is_recent

    sensor = PythonSensor(
        task_id="check_recent_record",
        python_callable=check_recent,
        poke_interval=5,
        timeout=60,
        mode="poke",
    )

    # Flow
    create_table >> branch
    branch >> [bronze, silver, gold]
    [bronze, silver, gold] >> delay >> sensor