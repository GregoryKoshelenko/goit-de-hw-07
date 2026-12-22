"""ДЗ 7: випадковий вибір медалі, підрахунок записів і перевірка свіжості даних."""
import random
import time
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG, Param, TriggerRule

CONN_ID = "mysql_koshelenko"
RESULT_TABLE = "koshelenko.hw_dag_results"
SOURCE_TABLE = "olympic_dataset.athlete_event_results"
MEDALS = ["Bronze", "Silver", "Gold"]
MAX_AGE_SECONDS = 30


def choose_medal():
    return random.choice(MEDALS)


def choose_branch(ti):
    return f"calc_{ti.xcom_pull(task_ids='pick_medal')}"


def wait_before_check(seconds):
    time.sleep(int(seconds))


with DAG(
    dag_id="koshelenko_medal_count",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,  # інакше сенсор міг би побачити свіжий запис іншого запуску
    default_args={"owner": "koshelenko", "retries": 0},
    params={
        "delay_seconds": Param(5, type="integer", minimum=0, description="Затримка перед сенсором, с"),
    },
    tags=["koshelenko", "hw7"],
) as dag:
    # 1. Таблиця для результатів
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=CONN_ID,
        sql=f"""
            CREATE TABLE IF NOT EXISTS {RESULT_TABLE} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(10) NOT NULL,
                `count` INT NOT NULL,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """,
    )

    # 2. Випадкове значення
    pick_medal = PythonOperator(task_id="pick_medal", python_callable=choose_medal)

    # 3. Розгалуження
    pick_medal_task = BranchPythonOperator(task_id="pick_medal_task", python_callable=choose_branch)

    # 4. Підрахунок: по одному завданню на кожен тип медалі
    calc_tasks = [
        SQLExecuteQueryOperator(
            task_id=f"calc_{medal}",
            conn_id=CONN_ID,
            sql=f"""
                INSERT INTO {RESULT_TABLE} (medal_type, `count`, created_at)
                SELECT '{medal}', COUNT(*), NOW()
                FROM {SOURCE_TABLE}
                WHERE medal = '{medal}'
            """,
        )
        for medal in MEDALS
    ]

    # 5. Затримка, якщо одне з трьох завдань виконано успішно
    generate_delay = PythonOperator(
        task_id="generate_delay",
        python_callable=wait_before_check,
        op_args=["{{ params.delay_seconds }}"],
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    # 6. Найновіший запис має бути не старшим за 30 секунд
    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=CONN_ID,
        sql=f"""
            SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= {MAX_AGE_SECONDS}
            FROM {RESULT_TABLE}
        """,
        mode="poke",
        poke_interval=5,
        timeout=10,
    )

    create_table >> pick_medal >> pick_medal_task >> calc_tasks >> generate_delay >> check_for_correctness
