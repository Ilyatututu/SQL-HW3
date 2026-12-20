from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.utils.state import State
from airflow.utils.trigger_rule import TriggerRule
from pyspark.sql import functions as F

from queries import ENRICHED_DIR, INPUT_DIR, RAW_DIR, SOURCE_TABLES, get_spark, run_query1, run_query2, run_query3, run_query4, run_query5, run_query6

def load_data(**_):
    spark = get_spark("load_data")
    for name in SOURCE_TABLES:
        path = INPUT_DIR / f"{name}.csv"
        df = spark.read.csv(str(path), header=True, inferSchema=True)
        df.write.mode("overwrite").parquet(str(RAW_DIR / name))
        print(f"Загружена таблица {name}")
    spark.stop()

def enrich_data(**_):
    spark = get_spark("enrich_data")
    bookings = spark.read.parquet(str(RAW_DIR / "bookings"))
    clients = spark.read.parquet(str(RAW_DIR / "clients"))
    meal_plans = spark.read.parquet(str(RAW_DIR / "meal_plans"))
    room_types = spark.read.parquet(str(RAW_DIR / "room_types"))

    df = bookings.join(meal_plans, "meal_plan_id", "left").join(room_types, "room_type_id", "left").join(clients, "client_ID", "left")

    df = (
        df.withColumn("total_nights", F.col("weekend_nights") + F.col("week_nights"))
        .withColumn("booking_date", F.expr("make_date(`year`, `month`, `date`)"))
        .withColumn("checkin_date", F.expr("date_add(booking_date, cast(lead_time as int))"))
        .withColumn("checkout_date", F.expr("date_add(checkin_date, cast(total_nights as int))"))
        .withColumn("total_guests", F.col("n_adults") + F.col("n_children"))
        .withColumn("meal_cost_per_night", F.col("n_adults") * F.col("price_per_adult") + F.col("n_children") * F.col("price_per_child"))
        .withColumn("total_revenue", F.col("avg_room_price") * F.col("total_nights") + F.col("meal_cost_per_night") * F.col("total_nights") + F.col("car_parking_space") * F.col("total_nights"))
        .withColumn("is_canceled", F.when(F.col("status") == "Canceled", 1).otherwise(0))
        .withColumn("is_not_canceled", F.when(F.col("status") == "Not_Canceled", 1).otherwise(0))
        .withColumn("year_month", F.date_format("booking_date", "yyyy-MM"))
    )

    df.write.mode("overwrite").parquet(str(ENRICHED_DIR))
    spark.stop()

QUERY_NUMBERS = range(1, 7)


def validate_results(ti, **_):
    problems = []
    for n in QUERY_NUMBERS:
        summary = ti.xcom_pull(task_ids=f"query_{n}")
        if not summary:
            problems.append(f"Запрос {n}: не вернул результат")
            continue
        for item, n_rows in summary.items():
            if n_rows == 0:
                problems.append(f"Запрос {n}, пункт {item}: нет данных")
    if problems:
        raise AirflowFailException("\n".join(problems))


def report_final_status(dag_run, **_):
    failed = [
        ti.task_id
        for ti in dag_run.get_task_instances()
        if ti.task_id != "final_status"
        and ti.state in (State.FAILED, State.UPSTREAM_FAILED)
    ]
    if failed:
        raise AirflowFailException(
            f"DAG завершился с ошибкой. Задачи с ошибкой: {', '.join(failed)}"
        )
    print("DAG выполнен успешно")


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="postgres_Airflow_DAG",
    default_args=default_args,
    description="",
    start_date=days_ago(1),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["pyspark", "example"],
) as dag:
    t_load = PythonOperator(task_id="load_data", python_callable=load_data)
    t_enrich = PythonOperator(task_id="enrich_data", python_callable=enrich_data)

    queries = [run_query1, run_query2, run_query3, run_query4, run_query5, run_query6]
    t_queries = [
        PythonOperator(task_id=f"query_{i}", python_callable=func)
        for i, func in enumerate(queries, start=1)
    ]

    t_validate = PythonOperator(
        task_id="validate_results",
        python_callable=validate_results,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    t_final = PythonOperator(
        task_id="final_status",
        python_callable=report_final_status,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    t_load >> t_enrich >> t_queries
    t_queries >> t_validate >> t_final