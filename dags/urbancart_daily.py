"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

import datetime as dt

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

CONN_ID = "urbancart_dw"


def business_date_for(logical_date: dt.datetime) -> dt.date:
    """T8. The business day that a run loads: the Tashkent date of the logical date, minus 1 day."""
    return pendulum.instance(logical_date).in_timezone("Asia/Tashkent").date() - dt.timedelta(days=1)


# ---- settings: functions, so the variables are read when a task runs, not when the file is parsed
def landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def reports_dir() -> str:
    return Variable.get("urbancart_reports_dir", default="/opt/airflow/reports")


def min_store_share() -> float:
    return float(Variable.get("urbancart_min_store_share", default="0.8"))


def max_reject_rate() -> float:
    return float(Variable.get("urbancart_max_reject_rate", default="0.05"))


def report_path(day: dt.date):
    """<reports dir>/<business date>.json"""
    from pathlib import Path
    return Path(reports_dir()) / f"{day.isoformat()}.json"


def warehouse_connection():
    """A context manager that gives a database connection and always closes it."""
    from contextlib import closing

    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return closing(PostgresHook(postgres_conn_id=CONN_ID).get_conn())


def _sales_have_arrived(logical_date, **_) -> bool:
    """The sensor's question. False = ask again after poke_interval."""
    from urbancart import files
    return files.sales_ready(landing_dir(), business_date_for(logical_date), min_store_share())


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz="Asia/Tashkent"),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz="Asia/Tashkent"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_sales_have_arrived,
        mode="reschedule",                         # frees the worker slot between two checks
        poke_interval=dt.timedelta(minutes=10),
        timeout=dt.timedelta(hours=3),
    )

    @task
    def create_tables() -> None:
        from urbancart import warehouse
        with warehouse_connection() as conn:
            warehouse.create_tables(conn)

    @task
    def load_sales(logical_date=None) -> dict:
        from urbancart import files, transform, warehouse
        day, landing = business_date_for(logical_date), landing_dir()
        expected = files.expected_stores(landing, day)
        catalog = transform.load_catalog(landing)
        batches = {store: transform.read_sales_file(path, day, catalog)
                   for store, path in files.list_sales_files(landing, day).items()
                   if store in expected}           # files of unexpected stores are only reported
        with warehouse_connection() as conn:
            warehouse.load_sales(conn, day, batches)
        return {"business_date": day.isoformat(), "stores": len(batches),
                "rows_loaded": sum(len(b.rows) for b in batches.values())}

    @task
    def check_quality(logical_date=None) -> None:
        from airflow.exceptions import AirflowFailException
        from urbancart import warehouse
        day = business_date_for(logical_date)
        with warehouse_connection() as conn:
            problems = warehouse.check_quality(conn, day, max_reject_rate())
            if problems:                           # an earlier good run may have published this day
                warehouse.unpublish_day(conn, day)
                report_path(day).unlink(missing_ok=True)
        if problems:                               # fails at once: a retry can't fix bad data
            raise AirflowFailException(f"Quality check failed for {day}: {', '.join(problems)}")

    @task
    def build_daily_summary(logical_date=None) -> None:
        from urbancart import warehouse
        with warehouse_connection() as conn:
            warehouse.build_daily_summary(conn, business_date_for(logical_date))

    @task
    def write_report(logical_date=None) -> str:
        import json

        from urbancart import files, report
        day, landing = business_date_for(logical_date), landing_dir()
        with warehouse_connection() as conn:
            content = report.build_report(conn, day, files.expected_stores(landing, day),
                                          files.list_sales_files(landing, day))
        path = report_path(day)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(content, indent=2, ensure_ascii=False), encoding="utf-8")
        return str(path)

    [wait_for_sales, create_tables()] >> load_sales() >> check_quality() >> build_daily_summary() >> write_report()